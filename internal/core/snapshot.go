package core

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
)

// ConfigScope describes the effective service-side scope that produced a config entry.
type ConfigScope struct {
	Env     string `json:"env,omitempty"`
	Region  string `json:"region,omitempty"`
	Zone    string `json:"zone,omitempty"`
	Cluster string `json:"cluster,omitempty"`
}

// ConfigEntry is one config item returned by stellnula-service.
type ConfigEntry struct {
	ConfigID        string      `json:"configId,omitempty"`
	ConfigKey       string      `json:"configKey,omitempty"`
	ContentType     string      `json:"contentType,omitempty"`
	Value           string      `json:"value,omitempty"`
	Content         string      `json:"content,omitempty"`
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

// ConfigValue returns the decoded config value. Content is kept for legacy response compatibility.
func (e ConfigEntry) ConfigValue() string {
	if e.Value != "" {
		return e.Value
	}
	return e.Content
}

func (e ConfigEntry) identity() string {
	if e.ConfigID != "" {
		return e.ConfigID
	}
	return e.ConfigKey
}

// Snapshot is an immutable-ish view of the current local config state.
type Snapshot struct {
	Revision int64         `json:"revision"`
	Checksum string        `json:"checksum"`
	Entries  []ConfigEntry `json:"entries"`
}

// NewSnapshot creates a defensive snapshot copy and fills checksum when it is empty.
func NewSnapshot(revision int64, checksum string, entries []ConfigEntry) Snapshot {
	snapshot := Snapshot{
		Revision: revision,
		Checksum: checksum,
		Entries:  copyEntries(entries),
	}
	if snapshot.Checksum == "" {
		snapshot.Checksum = CalculateChecksum(snapshot.Entries)
	}
	return snapshot
}

// EmptySnapshot returns the zero local snapshot.
func EmptySnapshot() Snapshot {
	return Snapshot{Entries: []ConfigEntry{}}
}

// Clone returns a defensive copy.
func (s Snapshot) Clone() Snapshot {
	return Snapshot{
		Revision: s.Revision,
		Checksum: s.Checksum,
		Entries:  copyEntries(s.Entries),
	}
}

// AsMap returns the latest visible value by config key.
func (s Snapshot) AsMap() map[string]string {
	values := make(map[string]string, len(s.Entries))
	for _, entry := range orderedEntries(s.Entries) {
		if entry.Deleted || entry.ConfigKey == "" {
			continue
		}
		values[entry.ConfigKey] = entry.ConfigValue()
	}
	return values
}

// GetValue returns a value by config key or config id.
func (s Snapshot) GetValue(key string) (string, bool) {
	for _, entry := range orderedEntries(s.Entries) {
		if entry.Deleted {
			continue
		}
		if entry.ConfigID == key {
			return entry.ConfigValue(), true
		}
	}
	values := s.AsMap()
	value, ok := values[key]
	return value, ok
}

// RequireValue returns a value by config key or config id.
func (s Snapshot) RequireValue(key string) (string, error) {
	if value, ok := s.GetValue(key); ok {
		return value, nil
	}
	return "", fmt.Errorf("%w: %s", ErrMissingConfig, key)
}

// ToConfigIDMap returns entries keyed by config id, falling back to config key for legacy entries.
func (s Snapshot) ToConfigIDMap() map[string]ConfigEntry {
	values := make(map[string]ConfigEntry, len(s.Entries))
	for _, entry := range s.Entries {
		if key := entry.identity(); key != "" {
			values[key] = entry
		}
	}
	return values
}

// ChecksumMatches verifies the snapshot checksum using the service-compatible algorithm.
func (s Snapshot) ChecksumMatches() bool {
	return MatchesChecksum(s.Checksum, s.Entries)
}

// ApplyChanges returns a snapshot with changes merged by config id.
func (s Snapshot) ApplyChanges(toRevision int64, checksum string, changes []ConfigChange) Snapshot {
	current := s.ToConfigIDMap()
	for _, change := range changes {
		entry := change.Entry
		key := entry.identity()
		if key == "" {
			continue
		}
		switch change.Type {
		case ChangeTypeDelete:
			delete(current, key)
		default:
			if entry.Deleted {
				delete(current, key)
			} else {
				current[key] = entry
			}
		}
	}
	entries := make([]ConfigEntry, 0, len(current))
	for _, entry := range current {
		entries = append(entries, entry)
	}
	sortEntries(entries)
	return NewSnapshot(toRevision, checksum, entries)
}

// CalculateChecksum mirrors stellnula-java-sdk's SHA-256 snapshot checksum algorithm.
func CalculateChecksum(entries []ConfigEntry) string {
	copied := orderedEntries(entries)
	digest := sha256.New()
	for _, entry := range copied {
		updateDigest(digest, entry.ConfigID)
		updateDigest(digest, entry.ConfigKey)
		updateDigest(digest, entry.ConfigValue())
		updateDigest(digest, fmt.Sprintf("%d", entry.Version))
		updateDigest(digest, fmt.Sprintf("%d", entry.Revision))
		updateDigest(digest, entry.MatchedType)
		updateDigest(digest, entry.MatchedGrayName)
	}
	return "sha256:" + hex.EncodeToString(digest.Sum(nil))
}

// MatchesChecksum returns true when expected is empty or matches the calculated checksum.
func MatchesChecksum(expected string, entries []ConfigEntry) bool {
	return expected == "" || expected == CalculateChecksum(entries)
}

func updateDigest(digest interface {
	Write([]byte) (int, error)
}, value string) {
	_, _ = digest.Write([]byte(value))
	_, _ = digest.Write([]byte{0})
}

func copyEntries(entries []ConfigEntry) []ConfigEntry {
	if len(entries) == 0 {
		return []ConfigEntry{}
	}
	return append([]ConfigEntry(nil), entries...)
}

func orderedEntries(entries []ConfigEntry) []ConfigEntry {
	copied := copyEntries(entries)
	sortEntries(copied)
	return copied
}

func sortEntries(entries []ConfigEntry) {
	sort.SliceStable(entries, func(i, j int) bool {
		if entries[i].ConfigKey != entries[j].ConfigKey {
			return entries[i].ConfigKey < entries[j].ConfigKey
		}
		if entries[i].ConfigID != entries[j].ConfigID {
			return entries[i].ConfigID < entries[j].ConfigID
		}
		return entries[i].Revision < entries[j].Revision
	})
}
