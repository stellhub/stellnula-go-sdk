package core

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
)

const (
	defaultAPIVersion            = "v1"
	defaultSDKVersion            = "stellnula-go-sdk/0.1.0-SNAPSHOT"
	defaultAppID                 = "default-app"
	defaultClientID              = "default-client"
	defaultEnv                   = "dev"
	defaultScopeValue            = "default"
	defaultRequestTimeout        = 10 * time.Second
	defaultWatchTimeout          = 30 * time.Second
	defaultRetryDelay            = 3 * time.Second
	defaultServerRefreshInterval = time.Minute
	defaultServerFailureCooldown = 30 * time.Second
	defaultGRPCShutdownTimeout   = 3 * time.Second
	defaultPageSize              = 500
	defaultSnapshotDirectoryRoot = ".stellnula"
	bootstrapPath                = "/api/v1/client/bootstrap"
	fullConfigPath               = "/api/v1/client/configs/full"
	deltaConfigPath              = "/api/v1/client/configs/delta"
	contentPath                  = "/api/v1/client/configs/content"
	heartbeatPath                = "/api/v1/client/heartbeat"
	authorizationHeader          = "Authorization"
	apiVersionHeader             = "X-API-Version"
	sdkVersionHeader             = "X-SDK-Version"
	legacyAPIKeyHeader           = "X-Stellnula-Api-Key"
	contentTypeHeader            = "Content-Type"
	acceptHeader                 = "Accept"
	acceptEncodingHeader         = "Accept-Encoding"
	contentEncodingHeader        = "Content-Encoding"
	applicationJSON              = "application/json"
	applicationJSONWithCharset   = "application/json; charset=utf-8"
	gzipEncoding                 = "gzip"
)

var (
	ErrEndpointRequired = errors.New("stellnula: endpoint is required")
	ErrMissingConfig    = errors.New("stellnula: config value is missing")
	ErrClientClosed     = errors.New("stellnula: client is closed")
)

// TokenProvider returns the current API token for HTTP and gRPC requests.
type TokenProvider interface {
	Token(ctx context.Context) (string, error)
}

// TokenProviderFunc adapts a function into TokenProvider.
type TokenProviderFunc func(ctx context.Context) (string, error)

// Token returns the current token.
func (f TokenProviderFunc) Token(ctx context.Context) (string, error) {
	return f(ctx)
}

type fixedTokenProvider string

func (p fixedTokenProvider) Token(context.Context) (string, error) {
	return string(p), nil
}

// Subscription describes a config subscription filter.
type Subscription struct {
	Group            string `json:"group,omitempty"`
	SubscriptionType string `json:"subscriptionType,omitempty"`
	SubscriptionKey  string `json:"subscriptionKey,omitempty"`
}

// Logger is intentionally tiny so framework loggers can be adapted without extra dependencies.
type Logger interface {
	Printf(format string, args ...any)
}

// Observability carries externally managed OpenTelemetry providers and optional SDK recorder hooks.
// The SDK never creates exporters or OpenTelemetry SDK instances by itself.
type Observability struct {
	TracerProvider trace.TracerProvider
	MeterProvider  metric.MeterProvider
	Recorder       TelemetryRecorder
	Logger         Logger
}

// Options configures a Stellnula client.
type Options struct {
	Endpoint                 string
	GRPCEndpoint             string
	GRPCPlaintext            *bool
	APIToken                 string
	TokenProvider            TokenProvider
	APIVersion               string
	SDKVersion               string
	AppID                    string
	ClientID                 string
	Env                      string
	Region                   string
	Zone                     string
	Cluster                  string
	Namespace                string
	Group                    string
	ClientIP                 string
	HostName                 string
	Labels                   map[string]string
	Subscriptions            []Subscription
	SnapshotDirectory        string
	RequestTimeout           time.Duration
	WatchTimeout             time.Duration
	RetryDelay               time.Duration
	ServerRefreshInterval    time.Duration
	ServerFailureCooldown    time.Duration
	GRPCShutdownTimeout      time.Duration
	WatchEnabled             *bool
	FailFastOnBootstrap      bool
	PageSize                 int
	MaxPayloadBytes          int
	AcceptLargeFileReference bool
	ServerSelector           ServerSelector
	HTTPClient               *http.Client
	Observability            Observability
	Logger                   Logger
	SnapshotStore            SnapshotStore
	WatchClientFactory       WatchClientFactory
	GRPCDialOptions          []grpc.DialOption
}

// ClientOption customizes client resources without forcing callers to mutate Options directly.
type ClientOption func(*Options)

// WithHTTPClient uses an externally managed HTTP client.
func WithHTTPClient(client *http.Client) ClientOption {
	return func(options *Options) {
		options.HTTPClient = client
	}
}

// WithTokenProvider uses an externally managed token provider.
func WithTokenProvider(provider TokenProvider) ClientOption {
	return func(options *Options) {
		options.TokenProvider = provider
	}
}

// WithObservability injects externally managed OpenTelemetry providers and recorder hooks.
func WithObservability(observability Observability) ClientOption {
	return func(options *Options) {
		options.Observability = observability
	}
}

// WithLogger injects a framework logger.
func WithLogger(logger Logger) ClientOption {
	return func(options *Options) {
		options.Logger = logger
		options.Observability.Logger = logger
	}
}

// WithSnapshotStore replaces the default directory snapshot store.
func WithSnapshotStore(store SnapshotStore) ClientOption {
	return func(options *Options) {
		options.SnapshotStore = store
	}
}

// WithWatchClientFactory injects a gRPC watch implementation.
func WithWatchClientFactory(factory WatchClientFactory) ClientOption {
	return func(options *Options) {
		options.WatchClientFactory = factory
	}
}

// WithGRPCDialOptions stores framework-managed gRPC dial options for adapter implementations.
func WithGRPCDialOptions(dialOptions ...grpc.DialOption) ClientOption {
	return func(options *Options) {
		options.GRPCDialOptions = append([]grpc.DialOption(nil), dialOptions...)
	}
}

// WithWatchEnabled enables or disables the background watch/recovery loop.
func WithWatchEnabled(enabled bool) ClientOption {
	return func(options *Options) {
		options.WatchEnabled = Bool(enabled)
	}
}

// WithGRPCPlaintext configures plaintext gRPC for adapter implementations.
func WithGRPCPlaintext(enabled bool) ClientOption {
	return func(options *Options) {
		options.GRPCPlaintext = Bool(enabled)
	}
}

// Bool returns a bool pointer for Options fields that need to distinguish
// an omitted value from an explicit false value.
func Bool(value bool) *bool {
	return &value
}

func (o Options) normalize() (Options, error) {
	if strings.TrimSpace(o.Endpoint) == "" {
		return Options{}, ErrEndpointRequired
	}
	if _, err := url.ParseRequestURI(o.Endpoint); err != nil {
		return Options{}, fmt.Errorf("stellnula: invalid endpoint: %w", err)
	}
	o.Endpoint = strings.TrimRight(o.Endpoint, "/")
	o.GRPCEndpoint = strings.TrimSpace(o.GRPCEndpoint)
	o.APIVersion = defaultText(o.APIVersion, defaultAPIVersion)
	o.SDKVersion = defaultText(o.SDKVersion, defaultSDKVersion)
	o.AppID = defaultText(o.AppID, defaultAppID)
	o.ClientID = defaultText(o.ClientID, defaultClientID)
	o.Env = defaultText(o.Env, defaultEnv)
	o.Region = defaultText(o.Region, defaultScopeValue)
	o.Zone = defaultText(o.Zone, defaultScopeValue)
	o.Cluster = defaultText(o.Cluster, defaultScopeValue)
	o.Namespace = defaultText(o.Namespace, defaultScopeValue)
	o.Group = defaultText(o.Group, defaultScopeValue)
	o.Labels = copyStringMap(o.Labels)
	o.Subscriptions = copySubscriptions(o.Subscriptions)
	if o.SnapshotDirectory == "" {
		o.SnapshotDirectory = defaultSnapshotDirectory(o.AppID, o.Env, o.Cluster)
	}
	o.RequestTimeout = positiveDuration(o.RequestTimeout, defaultRequestTimeout, "requestTimeout")
	o.WatchTimeout = positiveDuration(o.WatchTimeout, defaultWatchTimeout, "watchTimeout")
	o.RetryDelay = positiveDuration(o.RetryDelay, defaultRetryDelay, "retryDelay")
	o.ServerRefreshInterval = positiveDuration(o.ServerRefreshInterval, defaultServerRefreshInterval, "serverRefreshInterval")
	o.ServerFailureCooldown = positiveDuration(o.ServerFailureCooldown, defaultServerFailureCooldown, "serverFailureCooldown")
	o.GRPCShutdownTimeout = positiveDuration(o.GRPCShutdownTimeout, defaultGRPCShutdownTimeout, "grpcShutdownTimeout")
	if o.PageSize < 0 {
		return Options{}, errors.New("stellnula: pageSize must not be negative")
	}
	if o.MaxPayloadBytes < 0 {
		return Options{}, errors.New("stellnula: maxPayloadBytes must not be negative")
	}
	if o.PageSize == 0 {
		o.PageSize = defaultPageSize
	}
	if o.TokenProvider == nil {
		o.TokenProvider = fixedTokenProvider(o.APIToken)
	}
	if o.ServerSelector == nil {
		o.ServerSelector = WeightedRendezvousSelector{}
	}
	if o.HTTPClient == nil {
		o.HTTPClient = &http.Client{Timeout: o.RequestTimeout}
	}
	if o.Logger != nil && o.Observability.Logger == nil {
		o.Observability.Logger = o.Logger
	}
	return o, nil
}

func applyDefaultsBeforeNormalize(o Options) Options {
	if o.GRPCPlaintext == nil {
		o.GRPCPlaintext = Bool(true)
	}
	if o.WatchEnabled == nil {
		o.WatchEnabled = Bool(true)
	}
	return o
}

func boolValue(value *bool) bool {
	return value != nil && *value
}

func defaultSnapshotDirectory(appID, env, cluster string) string {
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		home = "."
	}
	return filepath.Join(home, defaultSnapshotDirectoryRoot, appID, env, cluster)
}

func positiveDuration(value, fallback time.Duration, fieldName string) time.Duration {
	if value == 0 {
		return fallback
	}
	if value < 0 {
		return fallback
	}
	return value
}

func defaultText(value, fallback string) string {
	if strings.TrimSpace(value) == "" {
		return fallback
	}
	return strings.TrimSpace(value)
}

func copyStringMap(values map[string]string) map[string]string {
	if len(values) == 0 {
		return map[string]string{}
	}
	copied := make(map[string]string, len(values))
	for key, value := range values {
		copied[key] = value
	}
	return copied
}

func copySubscriptions(values []Subscription) []Subscription {
	if len(values) == 0 {
		return nil
	}
	return append([]Subscription(nil), values...)
}
