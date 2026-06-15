package core

import "context"

// WatchStatus mirrors the service watch status values.
type WatchStatus string

const (
	WatchStatusChanged      WatchStatus = "CHANGED"
	WatchStatusNoChange     WatchStatus = "NO_CHANGE"
	WatchStatusClientTooOld WatchStatus = "CLIENT_TOO_OLD"
	WatchStatusUnauthorized WatchStatus = "UNAUTHORIZED"
)

// WatchResult is one gRPC watch response.
type WatchResult struct {
	Status           WatchStatus
	LatestRevision   int64
	LatestChecksum   string
	FullSyncRequired bool
	FullSyncReason   string
	Changes          []ConfigChange
}

// WatchClient is implemented by gRPC adapters.
type WatchClient interface {
	Endpoint() string
	Watch(ctx context.Context, snapshot Snapshot) (WatchResult, error)
	FetchFull(ctx context.Context) (Snapshot, error)
	FetchDelta(ctx context.Context, fromRevision int64) (DeltaResult, error)
	ReportClientState(ctx context.Context, snapshot Snapshot, localFileLoaded bool) error
	Close() error
}

// WatchClientFactory creates watch clients for selected gRPC endpoints.
type WatchClientFactory func(ctx context.Context, options Options, endpoint string) (WatchClient, error)
