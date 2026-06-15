package stellnula

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

func TestSyncNowBootstrapAndPersist(t *testing.T) {
	entries := []ConfigEntry{{
		ConfigID:    "cfg-1",
		ConfigKey:   "feature.enabled",
		ContentType: "KV",
		Value:       "true",
		Version:     1,
		Revision:    7,
	}}
	checksum := CalculateChecksum(entries)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/client/bootstrap":
			if r.Method != http.MethodPost {
				t.Fatalf("expected method POST, got %s", r.Method)
			}
			if got := r.Header.Get("Authorization"); got != "Bearer test-token" {
				t.Fatalf("expected bearer token, got %q", got)
			}
			var request struct {
				AppID    string `json:"appId"`
				ClientID string `json:"clientId"`
			}
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
				t.Fatalf("decode request: %v", err)
			}
			if request.AppID != "demo" || request.ClientID != "client-1" {
				t.Fatalf("unexpected identity: %#v", request)
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"revision":         int64(7),
				"snapshotChecksum": checksum,
				"configs":          entries,
			})
		case "/api/v1/client/heartbeat":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"accepted":true,"serverRevision":7}`))
		default:
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
	}))
	defer server.Close()

	dir := t.TempDir()
	client, err := NewClient(Options{
		Endpoint:          server.URL,
		AppID:             "demo",
		ClientID:          "client-1",
		APIToken:          "test-token",
		SnapshotDirectory: dir,
	}, WithWatchEnabled(false))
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
	if value, ok := client.GetValue("feature.enabled"); !ok || value != "true" {
		t.Fatalf("expected feature.enabled=true, got %q %v", value, ok)
	}
	if _, err := os.Stat(filepath.Join(dir, ".stellnula-snapshot.json")); err != nil {
		t.Fatalf("expected metadata file")
	}
	if _, err := os.Stat(filepath.Join(dir, "configs", "feature.enabled")); err != nil {
		t.Fatalf("expected config file")
	}
}

func TestNewClientDefaults(t *testing.T) {
	var captured struct {
		AppID      string `json:"appId"`
		ClientID   string `json:"clientId"`
		Env        string `json:"env"`
		Region     string `json:"region"`
		Zone       string `json:"zone"`
		Cluster    string `json:"cluster"`
		Namespace  string `json:"namespace"`
		Group      string `json:"group"`
		PageSize   int    `json:"pageSize"`
		APIVersion string `json:"apiVersion"`
		SDKVersion string `json:"sdkVersion"`
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/client/bootstrap":
			if err := json.NewDecoder(r.Body).Decode(&captured); err != nil {
				t.Fatalf("decode request: %v", err)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"revision": int64(1), "configs": []ConfigEntry{}})
		case "/api/v1/client/heartbeat":
			_, _ = w.Write([]byte(`{"accepted":true}`))
		default:
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
	}))
	defer server.Close()
	client, err := NewClient(Options{Endpoint: server.URL}, WithWatchEnabled(false))
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	if _, err := client.SyncNow(context.Background()); err != nil {
		t.Fatalf("sync now: %v", err)
	}
	if captured.AppID != "default-app" || captured.ClientID != "default-client" {
		t.Fatalf("unexpected default identity: %#v", captured)
	}
	if captured.Env != "dev" || captured.Region != "default" || captured.Zone != "default" ||
		captured.Cluster != "default" || captured.Namespace != "default" || captured.Group != "default" {
		t.Fatalf("unexpected default scope: %#v", captured)
	}
	if captured.PageSize != 500 || captured.APIVersion != "v1" || captured.SDKVersion == "" {
		t.Fatalf("unexpected protocol defaults: %#v", captured)
	}
}

func TestOptionsCanDisableWatchThroughStruct(t *testing.T) {
	var deltaCalls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/client/bootstrap":
			_ = json.NewEncoder(w).Encode(map[string]any{"revision": int64(1), "configs": []ConfigEntry{}})
		case "/api/v1/client/heartbeat":
			_, _ = w.Write([]byte(`{"accepted":true}`))
		case "/api/v1/client/configs/delta":
			deltaCalls.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{"fromRevision": int64(1), "toRevision": int64(1), "changes": []any{}})
		default:
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
	}))
	defer server.Close()
	client, err := NewClient(Options{
		Endpoint:     server.URL,
		WatchEnabled: Bool(false),
		WatchTimeout: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	if err := client.Start(context.Background()); err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(func() {
		_ = client.Close()
	})
	time.Sleep(30 * time.Millisecond)
	if got := deltaCalls.Load(); got != 0 {
		t.Fatalf("expected no background delta calls, got %d", got)
	}
}

func TestClosedClientRejectsRemoteOperationsAndDoesNotRecreateWatchClient(t *testing.T) {
	var factoryCalls atomic.Int64
	var watchCloseCalls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/client/bootstrap":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"revision": int64(1),
				"configs":  []ConfigEntry{},
				"servers": []ServerEndpoint{{
					ServerID:    "server-1",
					GRPCAddress: "127.0.0.1:19090",
					Healthy:     true,
				}},
			})
		case "/api/v1/client/heartbeat":
			_, _ = w.Write([]byte(`{"accepted":true}`))
		default:
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
	}))
	defer server.Close()
	client, err := NewClient(
		Options{Endpoint: server.URL},
		WithWatchEnabled(false),
		WithWatchClientFactory(func(ctx context.Context, options Options, endpoint string) (WatchClient, error) {
			factoryCalls.Add(1)
			return &testWatchClient{endpoint: endpoint, closeCalls: &watchCloseCalls}, nil
		}),
	)
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	if _, err := client.SyncNow(context.Background()); err != nil {
		t.Fatalf("sync now: %v", err)
	}
	if got := factoryCalls.Load(); got != 1 {
		t.Fatalf("expected one watch client creation during heartbeat, got %d", got)
	}
	if err := client.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if got := watchCloseCalls.Load(); got != 1 {
		t.Fatalf("expected watch client closed once, got %d", got)
	}
	if _, err := client.SyncNow(context.Background()); !errors.Is(err, ErrClientClosed) {
		t.Fatalf("expected ErrClientClosed from SyncNow after Close, got %v", err)
	}
	if _, err := client.FetchFull(context.Background()); !errors.Is(err, ErrClientClosed) {
		t.Fatalf("expected ErrClientClosed from FetchFull after Close, got %v", err)
	}
	if got := factoryCalls.Load(); got != 1 {
		t.Fatalf("expected no new watch client after Close, got %d creations", got)
	}
}

func TestRequestTimeoutAppliesToTokenProvider(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Fatalf("request should not reach server when token provider times out")
	}))
	defer server.Close()
	client, err := NewClient(Options{
		Endpoint:       server.URL,
		RequestTimeout: 20 * time.Millisecond,
		TokenProvider: TokenProviderFunc(func(ctx context.Context) (string, error) {
			<-ctx.Done()
			return "", ctx.Err()
		}),
	}, WithWatchEnabled(false))
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := client.SyncNow(context.Background())
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected token provider deadline, got %v", err)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatalf("token provider did not observe request timeout")
	}
}

func TestNewClientRequiresEndpoint(t *testing.T) {
	_, err := NewClient(Options{})
	if err != ErrEndpointRequired {
		t.Fatalf("expected ErrEndpointRequired, got %v", err)
	}
}

type testWatchClient struct {
	endpoint   string
	closeCalls *atomic.Int64
}

func (c *testWatchClient) Endpoint() string {
	return c.endpoint
}

func (c *testWatchClient) Watch(ctx context.Context, snapshot Snapshot) (WatchResult, error) {
	return WatchResult{Status: WatchStatusNoChange}, nil
}

func (c *testWatchClient) FetchFull(ctx context.Context) (Snapshot, error) {
	return EmptySnapshot(), nil
}

func (c *testWatchClient) FetchDelta(ctx context.Context, fromRevision int64) (DeltaResult, error) {
	return DeltaResult{FromRevision: fromRevision, ToRevision: fromRevision}, nil
}

func (c *testWatchClient) ReportClientState(ctx context.Context, snapshot Snapshot, localFileLoaded bool) error {
	return nil
}

func (c *testWatchClient) Close() error {
	c.closeCalls.Add(1)
	return nil
}
