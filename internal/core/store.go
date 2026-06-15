package core

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"
	"unicode"
)

const (
	configDirectoryName    = "configs"
	metadataFileName       = ".stellnula-snapshot.json"
	legacySnapshotFileName = "config-snapshot.json"
)

var unsafeFileChars = regexp.MustCompile(`[<>:"|?*]`)

// SnapshotStore persists local snapshots.
type SnapshotStore interface {
	Load(ctx context.Context) (Snapshot, bool, error)
	Save(ctx context.Context, snapshot Snapshot) error
}

// DirectorySnapshotStore stores metadata and config files using the Java SDK compatible layout.
type DirectorySnapshotStore struct {
	dir string
}

// NewDirectorySnapshotStore creates a directory snapshot store.
func NewDirectorySnapshotStore(dir string) *DirectorySnapshotStore {
	return &DirectorySnapshotStore{dir: dir}
}

// Load reads a local snapshot if one exists and is valid.
func (s *DirectorySnapshotStore) Load(ctx context.Context) (Snapshot, bool, error) {
	if err := ctx.Err(); err != nil {
		return EmptySnapshot(), false, err
	}
	if s == nil || s.dir == "" {
		return EmptySnapshot(), false, nil
	}
	metadataPath := s.metadataPath()
	if fileExists(metadataPath) {
		return s.loadDirectorySnapshot(metadataPath)
	}
	legacyPath := filepath.Join(s.dir, legacySnapshotFileName)
	if fileExists(legacyPath) {
		return s.loadLegacySnapshot(legacyPath)
	}
	return EmptySnapshot(), false, nil
}

// Save writes a snapshot using temp-file-then-rename replacement.
func (s *DirectorySnapshotStore) Save(ctx context.Context, snapshot Snapshot) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s == nil || s.dir == "" {
		return nil
	}
	if err := os.MkdirAll(s.dir, 0o755); err != nil {
		return err
	}
	stagingDir, err := os.MkdirTemp(s.dir, ".stellnula-configs-")
	if err != nil {
		return err
	}
	defer func() {
		_ = os.RemoveAll(stagingDir)
	}()
	currentFiles := map[string]struct{}{}
	entries := make([]entryMetadata, 0, len(snapshot.Entries))
	for _, entry := range snapshot.Entries {
		relativePath := s.relativeConfigPath(entry, currentFiles)
		target, err := configFileInRoot(stagingDir, relativePath)
		if err != nil {
			return err
		}
		if err := writeFileReplacing(target, []byte(entry.ConfigValue())); err != nil {
			return err
		}
		entries = append(entries, entryMetadataFrom(entry, relativePath))
	}
	file := directorySnapshotFile{
		SchemaVersion: 2,
		SavedAt:       time.Now().Format(time.RFC3339Nano),
		Revision:      snapshot.Revision,
		Checksum:      snapshot.Checksum,
		Entries:       entries,
	}
	payload, err := json.MarshalIndent(file, "", "  ")
	if err != nil {
		return err
	}
	configRollback, configCommit, err := s.replaceConfigDirectory(stagingDir)
	if err != nil {
		return err
	}
	_, metadataCommit, err := replaceFileWithBackup(s.metadataPath(), payload)
	if err != nil {
		configRollback()
		return err
	}
	configCommit()
	metadataCommit()
	return nil
}

func (s *DirectorySnapshotStore) loadDirectorySnapshot(metadataPath string) (Snapshot, bool, error) {
	payload, err := os.ReadFile(metadataPath)
	if err != nil {
		return EmptySnapshot(), false, err
	}
	var file directorySnapshotFile
	if err := json.Unmarshal(payload, &file); err != nil {
		_ = quarantine(metadataPath, "invalid")
		return EmptySnapshot(), false, nil
	}
	entries := make([]ConfigEntry, 0, len(file.Entries))
	for _, metadata := range file.Entries {
		target, err := s.configFile(metadata.Path)
		if err != nil {
			_ = quarantine(metadataPath, "invalid")
			return EmptySnapshot(), false, nil
		}
		content, err := os.ReadFile(target)
		if err != nil {
			_ = quarantine(metadataPath, "invalid")
			return EmptySnapshot(), false, nil
		}
		entries = append(entries, metadata.toEntry(string(content)))
	}
	snapshot := Snapshot{Revision: file.Revision, Checksum: file.Checksum, Entries: entries}
	if !snapshot.ChecksumMatches() {
		_ = quarantine(metadataPath, "checksum")
		return EmptySnapshot(), false, nil
	}
	return snapshot, true, nil
}

func (s *DirectorySnapshotStore) loadLegacySnapshot(path string) (Snapshot, bool, error) {
	payload, err := os.ReadFile(path)
	if err != nil {
		return EmptySnapshot(), false, err
	}
	var wrapped legacySnapshotFile
	if hasJSONField(payload, "snapshot") {
		if err := json.Unmarshal(payload, &wrapped); err != nil {
			_ = quarantine(path, "invalid")
			return EmptySnapshot(), false, nil
		}
		snapshot := wrapped.Snapshot.Clone()
		if !snapshot.ChecksumMatches() {
			_ = quarantine(path, "checksum")
			return EmptySnapshot(), false, nil
		}
		return snapshot, true, nil
	}
	var snapshot Snapshot
	if err := json.Unmarshal(payload, &snapshot); err != nil {
		_ = quarantine(path, "invalid")
		return EmptySnapshot(), false, nil
	}
	if !snapshot.ChecksumMatches() {
		_ = quarantine(path, "checksum")
		return EmptySnapshot(), false, nil
	}
	return snapshot, true, nil
}

func (s *DirectorySnapshotStore) loadManagedConfigFiles() map[string]struct{} {
	payload, err := os.ReadFile(s.metadataPath())
	if err != nil {
		return map[string]struct{}{}
	}
	var file directorySnapshotFile
	if err := json.Unmarshal(payload, &file); err != nil {
		return map[string]struct{}{}
	}
	paths := make(map[string]struct{}, len(file.Entries))
	for _, entry := range file.Entries {
		if entry.Path != "" {
			paths[entry.Path] = struct{}{}
		}
	}
	return paths
}

func (s *DirectorySnapshotStore) relativeConfigPath(entry ConfigEntry, used map[string]struct{}) string {
	readable := readablePath(entry.ConfigKey)
	relative := readable
	if relative == "" {
		relative = "by-id/" + encodePathSegment(entry.identity())
	}
	if relative == "by-id/" {
		relative = "by-id/unknown"
	}
	candidate := relative
	for i := 1; ; i++ {
		if _, ok := used[candidate]; !ok {
			used[candidate] = struct{}{}
			return candidate
		}
		candidate = fmt.Sprintf("%s-%d", relative, i)
	}
}

func readablePath(configKey string) string {
	normalized := strings.TrimSpace(strings.ReplaceAll(configKey, "\\", "/"))
	if normalized == "" || strings.HasPrefix(normalized, "/") || looksLikeWindowsAbsolutePath(normalized) {
		return ""
	}
	segments := strings.Split(normalized, "/")
	safeSegments := make([]string, 0, len(segments))
	for _, segment := range segments {
		if segment == "" || segment == "." || segment == ".." {
			return ""
		}
		safe := sanitizePathSegment(segment)
		if safe == "" {
			return ""
		}
		safeSegments = append(safeSegments, safe)
	}
	return strings.Join(safeSegments, "/")
}

func sanitizePathSegment(segment string) string {
	segment = unsafeFileChars.ReplaceAllString(strings.TrimSpace(segment), "_")
	var builder strings.Builder
	for _, current := range segment {
		if unicode.IsControl(current) {
			builder.WriteByte('_')
			continue
		}
		builder.WriteRune(current)
	}
	return builder.String()
}

func looksLikeWindowsAbsolutePath(value string) bool {
	return len(value) >= 2 && ((value[0] >= 'A' && value[0] <= 'Z') || (value[0] >= 'a' && value[0] <= 'z')) && value[1] == ':'
}

func encodePathSegment(value string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(value))
}

func (s *DirectorySnapshotStore) configFile(relativePath string) (string, error) {
	return configFileInRoot(s.configDir(), relativePath)
}

func configFileInRoot(rootPath string, relativePath string) (string, error) {
	root, err := filepath.Abs(rootPath)
	if err != nil {
		return "", err
	}
	target, err := filepath.Abs(filepath.Join(root, filepath.FromSlash(relativePath)))
	if err != nil {
		return "", err
	}
	if target != root && !strings.HasPrefix(target, root+string(os.PathSeparator)) {
		return "", fmt.Errorf("stellnula: config snapshot path escapes snapshot directory: %s", relativePath)
	}
	return target, nil
}

func (s *DirectorySnapshotStore) replaceConfigDirectory(stagingDir string) (func(), func(), error) {
	target := s.configDir()
	backup := backupPath(target)
	hadExisting := fileExists(target)
	if hadExisting {
		if err := os.Rename(target, backup); err != nil {
			return nil, nil, err
		}
	}
	if err := os.Rename(stagingDir, target); err != nil {
		if hadExisting {
			_ = os.Rename(backup, target)
		}
		return nil, nil, err
	}
	rollback := func() {
		_ = os.RemoveAll(target)
		if hadExisting {
			_ = os.Rename(backup, target)
		}
	}
	commit := func() {
		if hadExisting {
			_ = os.RemoveAll(backup)
		}
	}
	return rollback, commit, nil
}

func replaceFileWithBackup(target string, payload []byte) (func(), func(), error) {
	parent := filepath.Dir(target)
	if err := os.MkdirAll(parent, 0o755); err != nil {
		return nil, nil, err
	}
	tmp, err := os.CreateTemp(parent, filepath.Base(target)+".*.tmp")
	if err != nil {
		return nil, nil, err
	}
	tmpName := tmp.Name()
	defer func() {
		_ = os.Remove(tmpName)
	}()
	if _, err := tmp.Write(payload); err != nil {
		_ = tmp.Close()
		return nil, nil, err
	}
	if err := tmp.Close(); err != nil {
		return nil, nil, err
	}
	backup := backupPath(target)
	hadExisting := fileExists(target)
	if hadExisting {
		if err := os.Rename(target, backup); err != nil {
			return nil, nil, err
		}
	}
	if err := os.Rename(tmpName, target); err != nil {
		if hadExisting {
			_ = os.Rename(backup, target)
		}
		return nil, nil, err
	}
	rollback := func() {
		_ = os.Remove(target)
		if hadExisting {
			_ = os.Rename(backup, target)
		}
	}
	commit := func() {
		if hadExisting {
			_ = os.Remove(backup)
		}
	}
	return rollback, commit, nil
}

func (s *DirectorySnapshotStore) metadataPath() string {
	return filepath.Join(s.dir, metadataFileName)
}

func (s *DirectorySnapshotStore) configDir() string {
	return filepath.Join(s.dir, configDirectoryName)
}

func writeFileReplacing(target string, payload []byte) error {
	_, commit, err := replaceFileWithBackup(target, payload)
	if err != nil {
		return err
	}
	commit()
	return nil
}

func hasJSONField(payload []byte, name string) bool {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(payload, &fields); err != nil {
		return false
	}
	_, ok := fields[name]
	return ok
}

func backupPath(target string) string {
	base := target + ".old." + time.Now().Format("20060102150405000")
	candidate := base
	for i := 1; fileExists(candidate); i++ {
		candidate = fmt.Sprintf("%s.%d", base, i)
	}
	return candidate
}

func quarantine(path, reason string) error {
	if !fileExists(path) {
		return nil
	}
	target := fmt.Sprintf("%s.%s.%s.corrupt", path, reason, time.Now().Format("20060102150405000"))
	return os.Rename(path, target)
}

func fileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

type directorySnapshotFile struct {
	SchemaVersion int             `json:"schemaVersion"`
	SavedAt       string          `json:"savedAt"`
	Revision      int64           `json:"revision"`
	Checksum      string          `json:"checksum"`
	Entries       []entryMetadata `json:"entries"`
}

type entryMetadata struct {
	Path            string      `json:"path"`
	ConfigID        string      `json:"configId,omitempty"`
	ConfigKey       string      `json:"configKey,omitempty"`
	ContentType     string      `json:"contentType,omitempty"`
	Version         int64       `json:"version,omitempty"`
	Revision        int64       `json:"revision,omitempty"`
	Encrypted       bool        `json:"encrypted,omitempty"`
	Deleted         bool        `json:"deleted,omitempty"`
	MatchedType     string      `json:"matchedType,omitempty"`
	MatchedGrayID   *int64      `json:"matchedGrayId,omitempty"`
	MatchedGrayName string      `json:"matchedGrayName,omitempty"`
	GrayVersion     *int64      `json:"grayVersion,omitempty"`
	ValueEncoding   string      `json:"valueEncoding,omitempty"`
	DeliveryMode    string      `json:"deliveryMode,omitempty"`
	ValueSizeBytes  int         `json:"valueSizeBytes,omitempty"`
	ValueRef        string      `json:"valueRef,omitempty"`
	Scope           ConfigScope `json:"scope,omitempty"`
}

func entryMetadataFrom(entry ConfigEntry, path string) entryMetadata {
	return entryMetadata{
		Path:            path,
		ConfigID:        entry.ConfigID,
		ConfigKey:       entry.ConfigKey,
		ContentType:     entry.ContentType,
		Version:         entry.Version,
		Revision:        entry.Revision,
		Encrypted:       entry.Encrypted,
		Deleted:         entry.Deleted,
		MatchedType:     entry.MatchedType,
		MatchedGrayID:   entry.MatchedGrayID,
		MatchedGrayName: entry.MatchedGrayName,
		GrayVersion:     entry.GrayVersion,
		ValueEncoding:   entry.ValueEncoding,
		DeliveryMode:    entry.DeliveryMode,
		ValueSizeBytes:  entry.ValueSizeBytes,
		ValueRef:        entry.ValueRef,
		Scope:           entry.Scope,
	}
}

func (m entryMetadata) toEntry(content string) ConfigEntry {
	return ConfigEntry{
		ConfigID:        m.ConfigID,
		ConfigKey:       m.ConfigKey,
		ContentType:     m.ContentType,
		Value:           content,
		Version:         m.Version,
		Revision:        m.Revision,
		Encrypted:       m.Encrypted,
		Deleted:         m.Deleted,
		MatchedType:     m.MatchedType,
		MatchedGrayID:   m.MatchedGrayID,
		MatchedGrayName: m.MatchedGrayName,
		GrayVersion:     m.GrayVersion,
		ValueEncoding:   m.ValueEncoding,
		DeliveryMode:    m.DeliveryMode,
		ValueSizeBytes:  m.ValueSizeBytes,
		ValueRef:        m.ValueRef,
		Scope:           m.Scope,
	}
}

type legacySnapshotFile struct {
	SchemaVersion int      `json:"schemaVersion"`
	SavedAt       string   `json:"savedAt"`
	Snapshot      Snapshot `json:"snapshot"`
}
