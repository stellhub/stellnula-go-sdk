package stellnula

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestDirectorySnapshotStoreSaveLoadAndSanitize(t *testing.T) {
	dir := t.TempDir()
	store := NewDirectorySnapshotStore(dir)
	snapshot := NewSnapshot(3, "", []ConfigEntry{
		{ConfigID: "cfg-1", ConfigKey: "application/dev.yaml", Value: "server:\n  port: 8080\n", Version: 1, Revision: 3},
		{ConfigID: "cfg-2", ConfigKey: "../escape", Value: "safe", Version: 1, Revision: 3},
	})
	if err := store.Save(context.Background(), snapshot); err != nil {
		t.Fatalf("save: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "configs", "application", "dev.yaml")); err != nil {
		t.Fatalf("expected readable config path: %v", err)
	}
	loaded, ok, err := store.Load(context.Background())
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if !ok {
		t.Fatalf("expected snapshot loaded")
	}
	if value, ok := loaded.GetValue("application/dev.yaml"); !ok || value == "" {
		t.Fatalf("expected loaded application config, got %q %v", value, ok)
	}
	if value, ok := loaded.GetValue("../escape"); !ok || value != "safe" {
		t.Fatalf("expected unsafe key loaded by metadata, got %q %v", value, ok)
	}
}

func TestDirectorySnapshotStoreQuarantinesInvalidMetadata(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, ".stellnula-snapshot.json"), []byte("{invalid"), 0o644); err != nil {
		t.Fatalf("write metadata: %v", err)
	}
	store := NewDirectorySnapshotStore(dir)
	_, ok, err := store.Load(context.Background())
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if ok {
		t.Fatalf("expected invalid snapshot ignored")
	}
	matches, err := filepath.Glob(filepath.Join(dir, ".stellnula-snapshot.json.invalid.*.corrupt"))
	if err != nil {
		t.Fatalf("glob: %v", err)
	}
	if len(matches) != 1 {
		t.Fatalf("expected corrupt metadata file, got %v", matches)
	}
}

func TestDirectorySnapshotStoreLoadsEmptyLegacyWrappedSnapshot(t *testing.T) {
	dir := t.TempDir()
	payload := []byte(`{"schemaVersion":1,"savedAt":"2026-06-15T00:00:00Z","snapshot":{"revision":9,"checksum":"","entries":[]}}`)
	if err := os.WriteFile(filepath.Join(dir, "config-snapshot.json"), payload, 0o644); err != nil {
		t.Fatalf("write legacy snapshot: %v", err)
	}
	store := NewDirectorySnapshotStore(dir)
	snapshot, ok, err := store.Load(context.Background())
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if !ok {
		t.Fatalf("expected legacy snapshot loaded")
	}
	if snapshot.Revision != 9 || len(snapshot.Entries) != 0 {
		t.Fatalf("unexpected legacy snapshot: %#v", snapshot)
	}
}
