package core

import (
	"os"
	"path/filepath"
	"testing"
)

func TestReplaceFileWithBackupRollbackRestoresOriginal(t *testing.T) {
	target := filepath.Join(t.TempDir(), ".stellnula-snapshot.json")
	if err := os.WriteFile(target, []byte("old"), 0o644); err != nil {
		t.Fatalf("write original: %v", err)
	}
	rollback, commit, err := replaceFileWithBackup(target, []byte("new"))
	if err != nil {
		t.Fatalf("replace: %v", err)
	}
	if got, err := os.ReadFile(target); err != nil || string(got) != "new" {
		t.Fatalf("expected new content before rollback, got %q %v", got, err)
	}
	rollback()
	if got, err := os.ReadFile(target); err != nil || string(got) != "old" {
		t.Fatalf("expected old content after rollback, got %q %v", got, err)
	}
	commit()
}

func TestReplaceFileWithBackupCommitKeepsReplacement(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, ".stellnula-snapshot.json")
	if err := os.WriteFile(target, []byte("old"), 0o644); err != nil {
		t.Fatalf("write original: %v", err)
	}
	_, commit, err := replaceFileWithBackup(target, []byte("new"))
	if err != nil {
		t.Fatalf("replace: %v", err)
	}
	commit()
	if got, err := os.ReadFile(target); err != nil || string(got) != "new" {
		t.Fatalf("expected new content after commit, got %q %v", got, err)
	}
	matches, err := filepath.Glob(filepath.Join(dir, ".stellnula-snapshot.json.old.*"))
	if err != nil {
		t.Fatalf("glob backup: %v", err)
	}
	if len(matches) != 0 {
		t.Fatalf("expected backup removed after commit, got %v", matches)
	}
}
