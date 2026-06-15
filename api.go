package stellnula

import (
	"net/http"

	"github.com/stellhub/stellnula-go-sdk/internal/core"
	"google.golang.org/grpc"
)

var (
	ErrEndpointRequired = core.ErrEndpointRequired
	ErrMissingConfig    = core.ErrMissingConfig
	ErrClientClosed     = core.ErrClientClosed
)

type (
	ChangeEvent                = core.ChangeEvent
	ChangePredicate            = core.ChangePredicate
	ChangeSource               = core.ChangeSource
	ChangeType                 = core.ChangeType
	Client                     = core.Client
	ClientError                = core.ClientError
	ClientOption               = core.ClientOption
	ClientState                = core.ClientState
	ConfigChange               = core.ConfigChange
	ConfigEntry                = core.ConfigEntry
	ConfigScope                = core.ConfigScope
	DeltaResult                = core.DeltaResult
	DirectorySnapshotStore     = core.DirectorySnapshotStore
	EventListener              = core.EventListener
	Listener                   = core.Listener
	Logger                     = core.Logger
	Observability              = core.Observability
	Options                    = core.Options
	Registration               = core.Registration
	RetryBackoffHint           = core.RetryBackoffHint
	ServerEndpoint             = core.ServerEndpoint
	ServerSelector             = core.ServerSelector
	Snapshot                   = core.Snapshot
	SnapshotStore              = core.SnapshotStore
	Subscription               = core.Subscription
	TelemetryRecorder          = core.TelemetryRecorder
	TokenProvider              = core.TokenProvider
	TokenProviderFunc          = core.TokenProviderFunc
	WatchClient                = core.WatchClient
	WatchClientFactory         = core.WatchClientFactory
	WatchResult                = core.WatchResult
	WatchStatus                = core.WatchStatus
	WeightedRendezvousSelector = core.WeightedRendezvousSelector
)

const (
	ChangeSourceInitial   = core.ChangeSourceInitial
	ChangeSourceBootstrap = core.ChangeSourceBootstrap
	ChangeSourceFullSync  = core.ChangeSourceFullSync
	ChangeSourceWatch     = core.ChangeSourceWatch
	ChangeSourceRecovery  = core.ChangeSourceRecovery

	ChangeTypeUpsert      = core.ChangeTypeUpsert
	ChangeTypeDelete      = core.ChangeTypeDelete
	ChangeTypeGrayChanged = core.ChangeTypeGrayChanged

	ClientStateNew      = core.ClientStateNew
	ClientStateStarting = core.ClientStateStarting
	ClientStateRunning  = core.ClientStateRunning
	ClientStateDegraded = core.ClientStateDegraded
	ClientStateClosed   = core.ClientStateClosed

	WatchStatusChanged      = core.WatchStatusChanged
	WatchStatusNoChange     = core.WatchStatusNoChange
	WatchStatusClientTooOld = core.WatchStatusClientTooOld
	WatchStatusUnauthorized = core.WatchStatusUnauthorized
)

func NewClient(options Options, clientOptions ...ClientOption) (*Client, error) {
	return core.NewClient(options, clientOptions...)
}

func NewDirectorySnapshotStore(dir string) *DirectorySnapshotStore {
	return core.NewDirectorySnapshotStore(dir)
}

func NewSnapshot(revision int64, checksum string, entries []ConfigEntry) Snapshot {
	return core.NewSnapshot(revision, checksum, entries)
}

func EmptySnapshot() Snapshot {
	return core.EmptySnapshot()
}

func CalculateChecksum(entries []ConfigEntry) string {
	return core.CalculateChecksum(entries)
}

func MatchesChecksum(expected string, entries []ConfigEntry) bool {
	return core.MatchesChecksum(expected, entries)
}

func Bool(value bool) *bool {
	return core.Bool(value)
}

func WithHTTPClient(client *http.Client) ClientOption {
	return core.WithHTTPClient(client)
}

func WithTokenProvider(provider TokenProvider) ClientOption {
	return core.WithTokenProvider(provider)
}

func WithObservability(observability Observability) ClientOption {
	return core.WithObservability(observability)
}

func WithLogger(logger Logger) ClientOption {
	return core.WithLogger(logger)
}

func WithSnapshotStore(store SnapshotStore) ClientOption {
	return core.WithSnapshotStore(store)
}

func WithWatchClientFactory(factory WatchClientFactory) ClientOption {
	return core.WithWatchClientFactory(factory)
}

func WithGRPCDialOptions(dialOptions ...grpc.DialOption) ClientOption {
	return core.WithGRPCDialOptions(dialOptions...)
}

func WithWatchEnabled(enabled bool) ClientOption {
	return core.WithWatchEnabled(enabled)
}

func WithGRPCPlaintext(enabled bool) ClientOption {
	return core.WithGRPCPlaintext(enabled)
}
