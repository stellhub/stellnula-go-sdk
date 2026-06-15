package stellnula

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestSyncNow(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != bootstrapPath {
			t.Fatalf("expected path %s, got %s", bootstrapPath, r.URL.Path)
		}
		if r.Method != http.MethodPost {
			t.Fatalf("expected method POST, got %s", r.Method)
		}
		if r.Header.Get(apiKeyHeader) != "test-key" {
			t.Fatalf("expected api key header")
		}

		var request BootstrapRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Fatalf("decode request: %v", err)
		}
		if request.AppID != "demo" {
			t.Fatalf("expected app id demo, got %s", request.AppID)
		}

		w.Header().Set(contentTypeHeader, applicationJSON)
		_, _ = w.Write([]byte(`{"revision":7,"checksum":"abc","entries":[{"configKey":"feature.enabled","content":"true"}]}`))
	}))
	defer server.Close()

	client, err := NewClient(Options{
		Endpoint: server.URL,
		AppID:    "demo",
		APIKey:   "test-key",
	})
	if err != nil {
		t.Fatalf("new client: %v", err)
	}

	snapshot, err := client.SyncNow(context.Background())
	if err != nil {
		t.Fatalf("sync now: %v", err)
	}
	if snapshot.Revision != 7 {
		t.Fatalf("expected revision 7, got %d", snapshot.Revision)
	}
	if value, ok := snapshot.GetValue("feature.enabled"); !ok || value != "true" {
		t.Fatalf("expected feature.enabled=true, got %q %v", value, ok)
	}
}

func TestNewClientRequiresAppID(t *testing.T) {
	_, err := NewClient(Options{Endpoint: "http://localhost:8060"})
	if err != ErrAppIDRequired {
		t.Fatalf("expected ErrAppIDRequired, got %v", err)
	}
}
