package stellnula

import "testing"

func TestChecksumMatchesJavaAlgorithmShape(t *testing.T) {
	entries := []ConfigEntry{{
		ConfigID:        "cfg-1",
		ConfigKey:       "server.port",
		Value:           "8080",
		Version:         1,
		Revision:        2,
		MatchedType:     "BASE",
		MatchedGrayName: "",
	}}
	checksum := CalculateChecksum(entries)
	if checksum == "" || checksum[:7] != "sha256:" {
		t.Fatalf("unexpected checksum %q", checksum)
	}
	if !MatchesChecksum(checksum, entries) {
		t.Fatalf("expected checksum to match")
	}
}

func TestSnapshotApplyChangesByConfigID(t *testing.T) {
	original := NewSnapshot(1, "", []ConfigEntry{{
		ConfigID:  "cfg-1",
		ConfigKey: "server.port",
		Value:     "8080",
	}})
	updated := original.ApplyChanges(2, "", []ConfigChange{{
		Type: ChangeTypeUpsert,
		Entry: ConfigEntry{
			ConfigID:  "cfg-1",
			ConfigKey: "server.port",
			Value:     "9090",
		},
	}})
	value, ok := updated.GetValue("server.port")
	if !ok || value != "9090" {
		t.Fatalf("expected updated value, got %q %v", value, ok)
	}
}

func TestSnapshotDuplicateConfigKeyUsesConsistentDeterministicValue(t *testing.T) {
	snapshot := NewSnapshot(1, "", []ConfigEntry{
		{ConfigID: "cfg-b", ConfigKey: "feature.enabled", Value: "false"},
		{ConfigID: "cfg-a", ConfigKey: "feature.enabled", Value: "true"},
	})
	fromMap := snapshot.AsMap()["feature.enabled"]
	value, ok := snapshot.GetValue("feature.enabled")
	if !ok {
		t.Fatalf("expected value by config key")
	}
	if value != fromMap {
		t.Fatalf("GetValue and AsMap disagree: %q != %q", value, fromMap)
	}
	if byID, ok := snapshot.GetValue("cfg-a"); !ok || byID != "true" {
		t.Fatalf("expected config id lookup to stay available, got %q %v", byID, ok)
	}
}
