package core

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// ClientState describes the lifecycle state of a client.
type ClientState string

const (
	ClientStateNew      ClientState = "NEW"
	ClientStateStarting ClientState = "STARTING"
	ClientStateRunning  ClientState = "RUNNING"
	ClientStateDegraded ClientState = "DEGRADED"
	ClientStateClosed   ClientState = "CLOSED"
)

// Client is the Stellnula SDK client.
type Client struct {
	options       Options
	httpTransport *httpTransport
	store         SnapshotStore
	telemetry     *telemetry

	mu              sync.RWMutex
	snapshot        Snapshot
	state           ClientState
	localFileLoaded atomic.Bool
	grpcEndpoint    string
	watchClient     WatchClient

	listenersMu    sync.RWMutex
	listeners      map[*listenerRegistration]Listener
	eventListeners map[*listenerRegistration]filteredListener

	lifecycleMu sync.Mutex
	cancel      context.CancelFunc
	watchDone   chan struct{}
}

type filteredListener struct {
	predicate ChangePredicate
	listener  EventListener
}

// NewClient creates a Stellnula client.
func NewClient(options Options, clientOptions ...ClientOption) (*Client, error) {
	options = applyDefaultsBeforeNormalize(options)
	for _, option := range clientOptions {
		if option != nil {
			option(&options)
		}
	}
	normalized, err := options.normalize()
	if err != nil {
		return nil, err
	}
	store := normalized.SnapshotStore
	if store == nil {
		store = NewDirectorySnapshotStore(normalized.SnapshotDirectory)
	}
	client := &Client{
		options:        normalized,
		httpTransport:  newHTTPTransport(normalized),
		store:          store,
		telemetry:      newTelemetry(normalized),
		snapshot:       EmptySnapshot(),
		state:          ClientStateNew,
		listeners:      map[*listenerRegistration]Listener{},
		eventListeners: map[*listenerRegistration]filteredListener{},
	}
	return client, nil
}

// Start loads the local snapshot, synchronizes remote config, and starts watch/recovery loop.
func (c *Client) Start(ctx context.Context) error {
	c.lifecycleMu.Lock()
	defer c.lifecycleMu.Unlock()
	if c.isClosed() {
		return ErrClientClosed
	}
	c.setState(ClientStateStarting)
	if err := c.loadLocalSnapshot(ctx); err != nil {
		return err
	}
	if _, err := c.SyncNow(ctx); err != nil {
		if c.options.FailFastOnBootstrap || !c.hasSnapshot() {
			c.setState(ClientStateClosed)
			return err
		}
		c.setState(ClientStateDegraded)
	}
	if boolValue(c.options.WatchEnabled) && c.cancel == nil {
		watchCtx, cancel := context.WithCancel(context.Background())
		c.cancel = cancel
		c.watchDone = make(chan struct{})
		go c.watchLoop(watchCtx)
	}
	if c.State() == ClientStateStarting {
		c.setState(ClientStateRunning)
	}
	return nil
}

// SyncNow performs HTTP bootstrap and replaces the local snapshot.
func (c *Client) SyncNow(ctx context.Context) (Snapshot, error) {
	if err := c.ensureOpen(); err != nil {
		return EmptySnapshot(), err
	}
	current := c.Snapshot()
	started := time.Now()
	result, err := c.httpTransport.bootstrap(ctx, current.Revision)
	if err != nil {
		c.telemetry.operation(ctx, "bootstrap", "http", "failure", started)
		c.telemetry.err(ctx, "bootstrap", "http", err)
		return EmptySnapshot(), err
	}
	c.telemetry.operation(ctx, "bootstrap", "http", "success", started)
	previous := c.Snapshot()
	snapshot := result.snapshot.Clone()
	if err := c.persist(ctx, snapshot); err != nil {
		return EmptySnapshot(), err
	}
	if err := c.ensureOpen(); err != nil {
		return EmptySnapshot(), err
	}
	c.replaceSnapshot(snapshot)
	c.telemetry.snapshot(ctx, snapshot)
	if result.grpcEndpoint != "" {
		c.replaceGRPCEndpoint(ctx, result.grpcEndpoint)
	}
	c.heartbeatQuietly(ctx, snapshot)
	c.notifyListeners(ctx, ChangeSourceBootstrap, previous, snapshot, diffSnapshots(previous, snapshot))
	c.setState(ClientStateRunning)
	return snapshot.Clone(), nil
}

// FetchFull performs a full sync through the current data-plane path.
func (c *Client) FetchFull(ctx context.Context) (Snapshot, error) {
	if err := c.ensureOpen(); err != nil {
		return EmptySnapshot(), err
	}
	previous := c.Snapshot()
	snapshot, err := c.fetchFullFromDataPlane(ctx)
	if err != nil {
		return EmptySnapshot(), err
	}
	if err := c.persist(ctx, snapshot); err != nil {
		return EmptySnapshot(), err
	}
	if err := c.ensureOpen(); err != nil {
		return EmptySnapshot(), err
	}
	c.replaceSnapshot(snapshot)
	c.telemetry.snapshot(ctx, snapshot)
	c.heartbeatQuietly(ctx, snapshot)
	c.notifyListeners(ctx, ChangeSourceFullSync, previous, snapshot, diffSnapshots(previous, snapshot))
	c.setState(ClientStateRunning)
	return snapshot.Clone(), nil
}

// State returns the lifecycle state.
func (c *Client) State() ClientState {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.state
}

// Snapshot returns the current in-memory snapshot.
func (c *Client) Snapshot() Snapshot {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.snapshot.Clone()
}

// AsMap returns current config values keyed by config key.
func (c *Client) AsMap() map[string]string {
	return c.Snapshot().AsMap()
}

// GetValue returns a config value by config key or config id.
func (c *Client) GetValue(key string) (string, bool) {
	return c.Snapshot().GetValue(key)
}

// GetRequiredValue returns a required config value by config key or config id.
func (c *Client) GetRequiredValue(key string) (string, error) {
	return c.Snapshot().RequireValue(key)
}

// Listen registers a raw listener for all changes.
func (c *Client) Listen(listener Listener) Registration {
	if listener == nil {
		return &listenerRegistration{}
	}
	if c.isClosed() {
		return &listenerRegistration{}
	}
	registration := &listenerRegistration{}
	registration.closeFn = func() {
		c.listenersMu.Lock()
		defer c.listenersMu.Unlock()
		delete(c.listeners, registration)
	}
	c.listenersMu.Lock()
	c.listeners[registration] = listener
	c.listenersMu.Unlock()
	return registration
}

// ListenKey registers a listener for one config key or config id.
func (c *Client) ListenKey(key string, listener EventListener) Registration {
	return c.listenFiltered(keyPredicate(key), listener, false)
}

// ListenPrefix registers a listener for a config key prefix.
func (c *Client) ListenPrefix(prefix string, listener EventListener) Registration {
	return c.listenFiltered(prefixPredicate(prefix), listener, false)
}

// ListenEvent registers a custom filtered listener.
func (c *Client) ListenEvent(predicate ChangePredicate, listener EventListener, notifyCurrent bool) Registration {
	return c.listenFiltered(predicate, listener, notifyCurrent)
}

// Close stops background work and closes owned watch resources.
func (c *Client) Close() error {
	defer c.telemetry.close()
	c.lifecycleMu.Lock()
	cancel := c.cancel
	done := c.watchDone
	c.cancel = nil
	c.watchDone = nil
	c.mu.Lock()
	watchClient := c.watchClient
	c.watchClient = nil
	c.state = ClientStateClosed
	c.mu.Unlock()
	c.lifecycleMu.Unlock()
	if cancel != nil {
		cancel()
	}
	var closeErr error
	if watchClient != nil {
		closeErr = watchClient.Close()
	}
	if done != nil {
		select {
		case <-done:
		case <-time.After(c.options.GRPCShutdownTimeout):
			if closeErr != nil {
				return closeErr
			}
			return fmt.Errorf("stellnula: timed out waiting for watch loop shutdown")
		}
	}
	return closeErr
}

func (c *Client) listenFiltered(predicate ChangePredicate, listener EventListener, notifyCurrent bool) Registration {
	if listener == nil {
		return &listenerRegistration{}
	}
	if c.isClosed() {
		return &listenerRegistration{}
	}
	if predicate == nil {
		predicate = allChanges
	}
	registration := &listenerRegistration{}
	registration.closeFn = func() {
		c.listenersMu.Lock()
		defer c.listenersMu.Unlock()
		delete(c.eventListeners, registration)
	}
	c.listenersMu.Lock()
	c.eventListeners[registration] = filteredListener{predicate: predicate, listener: listener}
	c.listenersMu.Unlock()
	if notifyCurrent {
		event := initialEvent(c.Snapshot())
		c.notifyEventListener(context.Background(), filteredListener{predicate: predicate, listener: listener}, event)
	}
	return registration
}

func (c *Client) loadLocalSnapshot(ctx context.Context) error {
	started := time.Now()
	snapshot, ok, err := c.store.Load(ctx)
	if err != nil {
		c.telemetry.snapshotOperation(ctx, "load", "failure", started)
		c.telemetry.err(ctx, "snapshot_load", "local", err)
		return err
	}
	if ok {
		c.replaceSnapshot(snapshot)
		c.localFileLoaded.Store(true)
		c.telemetry.snapshot(ctx, snapshot)
	}
	c.telemetry.snapshotOperation(ctx, "load", "success", started)
	return nil
}

func (c *Client) persist(ctx context.Context, snapshot Snapshot) error {
	started := time.Now()
	if err := c.store.Save(ctx, snapshot); err != nil {
		c.telemetry.snapshotOperation(ctx, "save", "failure", started)
		c.telemetry.err(ctx, "snapshot_save", "local", err)
		return err
	}
	c.localFileLoaded.Store(true)
	c.telemetry.snapshotOperation(ctx, "save", "success", started)
	return nil
}

func (c *Client) watchLoop(ctx context.Context) {
	defer close(c.watchDone)
	attempt := 0
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}
		if err := c.watchOnce(ctx); err != nil {
			if errors.Is(err, context.Canceled) {
				return
			}
			c.telemetry.err(ctx, "watch", "grpc", err)
			c.setState(ClientStateDegraded)
			delay := c.retryDelay(err, attempt)
			attempt++
			if !sleepContext(ctx, delay) {
				return
			}
			continue
		}
		attempt = 0
	}
}

func (c *Client) watchOnce(ctx context.Context) error {
	watchClient := c.currentWatchClient(ctx)
	if watchClient == nil {
		if !sleepContext(ctx, c.options.WatchTimeout) {
			return context.Canceled
		}
		return c.tryHTTPDeltaRecovery(ctx, ChangeSourceRecovery)
	}
	snapshot := c.Snapshot()
	started := time.Now()
	result, err := watchClient.Watch(ctx, snapshot)
	if err != nil {
		c.telemetry.operation(ctx, "watch", "grpc", "failure", started)
		c.markCurrentWatchClientFailure()
		c.invalidateWatchClient()
		_ = c.tryHTTPDeltaRecovery(ctx, ChangeSourceRecovery)
		return err
	}
	c.telemetry.operation(ctx, "watch", "grpc", "success", started)
	return c.handleWatchResult(ctx, result)
}

func (c *Client) handleWatchResult(ctx context.Context, result WatchResult) error {
	if result.FullSyncRequired || result.Status == WatchStatusClientTooOld {
		_, err := c.FetchFull(ctx)
		return err
	}
	if result.Status == WatchStatusNoChange {
		snapshot := c.Snapshot()
		if result.LatestRevision > 0 {
			snapshot.Revision = result.LatestRevision
		}
		if result.LatestChecksum != "" {
			snapshot.Checksum = result.LatestChecksum
		}
		if err := c.persist(ctx, snapshot); err != nil {
			return err
		}
		c.replaceSnapshot(snapshot)
		c.heartbeatQuietly(ctx, snapshot)
		return nil
	}
	if result.Status == WatchStatusChanged {
		return c.applyChanges(ctx, ChangeSourceWatch, result.LatestRevision, result.LatestChecksum, result.Changes)
	}
	return nil
}

func (c *Client) tryHTTPDeltaRecovery(ctx context.Context, source ChangeSource) error {
	current := c.Snapshot()
	delta, err := c.httpTransport.fetchDelta(ctx, current.Revision)
	if err != nil {
		return err
	}
	if delta.FullSyncRequired {
		_, err := c.FetchFull(ctx)
		return err
	}
	if len(delta.Changes) == 0 {
		return nil
	}
	return c.applyChanges(ctx, source, delta.ToRevision, delta.Checksum, delta.Changes)
}

func (c *Client) applyChanges(ctx context.Context, source ChangeSource, revision int64, checksum string, changes []ConfigChange) error {
	previous := c.Snapshot()
	enriched := withPreviousEntries(changes, previous)
	snapshot := previous.ApplyChanges(revision, checksum, enriched)
	if !snapshot.ChecksumMatches() {
		_, err := c.FetchFull(ctx)
		return err
	}
	if err := c.persist(ctx, snapshot); err != nil {
		return err
	}
	c.replaceSnapshot(snapshot)
	c.telemetry.snapshot(ctx, snapshot)
	c.heartbeatQuietly(ctx, snapshot)
	c.notifyListeners(ctx, source, previous, snapshot, enriched)
	c.setState(ClientStateRunning)
	return nil
}

func (c *Client) fetchFullFromDataPlane(ctx context.Context) (Snapshot, error) {
	if watchClient := c.currentWatchClient(ctx); watchClient != nil {
		started := time.Now()
		snapshot, err := watchClient.FetchFull(ctx)
		if err == nil {
			c.telemetry.operation(ctx, "fetch_full", "grpc", "success", started)
			return snapshot, nil
		}
		c.telemetry.operation(ctx, "fetch_full", "grpc", "failure", started)
		c.telemetry.err(ctx, "fetch_full", "grpc", err)
	}
	started := time.Now()
	snapshot, err := c.httpTransport.fetchFull(ctx)
	if err != nil {
		c.telemetry.operation(ctx, "fetch_full", "http", "failure", started)
		c.telemetry.err(ctx, "fetch_full", "http", err)
		return EmptySnapshot(), err
	}
	c.telemetry.operation(ctx, "fetch_full", "http", "success", started)
	return snapshot, nil
}

func (c *Client) heartbeatQuietly(ctx context.Context, snapshot Snapshot) {
	started := time.Now()
	transport := "http"
	localFileLoaded := c.localFileLoaded.Load()
	if watchClient := c.currentWatchClient(ctx); watchClient != nil {
		transport = "grpc"
		if err := watchClient.ReportClientState(ctx, snapshot, localFileLoaded); err == nil {
			c.telemetry.operation(ctx, "heartbeat", transport, "success", started)
			return
		}
	}
	if err := c.httpTransport.heartbeat(ctx, snapshot, localFileLoaded); err != nil {
		c.telemetry.operation(ctx, "heartbeat", "http", "failure", started)
		c.telemetry.err(ctx, "heartbeat", "http", err)
		return
	}
	c.telemetry.operation(ctx, "heartbeat", "http", "success", started)
}

func (c *Client) currentWatchClient(ctx context.Context) WatchClient {
	c.mu.RLock()
	current := c.watchClient
	endpoint := c.grpcEndpoint
	closed := c.state == ClientStateClosed
	c.mu.RUnlock()
	if closed {
		return nil
	}
	if current != nil || endpoint == "" || c.options.WatchClientFactory == nil {
		return current
	}
	client, err := c.options.WatchClientFactory(ctx, c.options, endpoint)
	if err != nil {
		c.telemetry.err(ctx, "watch_client_create", "grpc", err)
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.state == ClientStateClosed {
		_ = client.Close()
		return nil
	}
	if c.watchClient != nil {
		_ = client.Close()
		return c.watchClient
	}
	if c.grpcEndpoint != endpoint || c.grpcEndpoint == "" || c.options.WatchClientFactory == nil {
		_ = client.Close()
		return nil
	}
	c.watchClient = client
	return client
}

func (c *Client) replaceGRPCEndpoint(ctx context.Context, endpoint string) {
	c.mu.Lock()
	if c.state == ClientStateClosed {
		c.mu.Unlock()
		return
	}
	if c.grpcEndpoint == endpoint {
		c.mu.Unlock()
		return
	}
	current := c.watchClient
	c.grpcEndpoint = endpoint
	c.watchClient = nil
	c.mu.Unlock()
	if current != nil {
		if err := current.Close(); err != nil {
			c.telemetry.err(ctx, "watch_client_close", "grpc", err)
		}
	}
}

func (c *Client) markCurrentWatchClientFailure() {
	c.mu.RLock()
	endpoint := c.grpcEndpoint
	c.mu.RUnlock()
	if endpoint != "" {
		c.httpTransport.markGRPCEndpointFailure(endpoint)
	}
}

func (c *Client) invalidateWatchClient() {
	c.mu.Lock()
	current := c.watchClient
	c.watchClient = nil
	c.mu.Unlock()
	if current != nil {
		_ = current.Close()
	}
}

func (c *Client) notifyListeners(ctx context.Context, source ChangeSource, previous Snapshot, current Snapshot, changes []ConfigChange) {
	if len(changes) == 0 {
		return
	}
	c.listenersMu.RLock()
	rawListeners := make([]Listener, 0, len(c.listeners))
	for _, listener := range c.listeners {
		rawListeners = append(rawListeners, listener)
	}
	filteredListeners := make([]filteredListener, 0, len(c.eventListeners))
	for _, listener := range c.eventListeners {
		filteredListeners = append(filteredListeners, listener)
	}
	c.listenersMu.RUnlock()
	for _, listener := range rawListeners {
		listener := listener
		go func() {
			defer func() {
				if recovered := recover(); recovered != nil {
					c.telemetry.listener(ctx, "legacy", "failure")
				}
			}()
			listener(current.Clone(), append([]ConfigChange(nil), changes...))
			c.telemetry.listener(ctx, "legacy", "success")
		}()
	}
	event := ChangeEvent{
		Source:           source,
		PreviousSnapshot: previous.Clone(),
		CurrentSnapshot:  current.Clone(),
		Changes:          append([]ConfigChange(nil), changes...),
	}
	c.telemetry.changes(ctx, source, changes)
	for _, listener := range filteredListeners {
		c.notifyEventListener(ctx, listener, event)
	}
}

func (c *Client) notifyEventListener(ctx context.Context, listener filteredListener, event ChangeEvent) {
	matched := make([]ConfigChange, 0, len(event.Changes))
	for _, change := range event.Changes {
		if listener.predicate(change) {
			matched = append(matched, change)
		}
	}
	if len(matched) == 0 {
		return
	}
	filtered := event
	filtered.Changes = matched
	go func() {
		defer func() {
			if recovered := recover(); recovered != nil {
				c.telemetry.listener(ctx, "event", "failure")
			}
		}()
		listener.listener(filtered)
		c.telemetry.listener(ctx, "event", "success")
	}()
}

func (c *Client) replaceSnapshot(snapshot Snapshot) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.snapshot = snapshot.Clone()
}

func (c *Client) setState(state ClientState) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.state == ClientStateClosed && state != ClientStateClosed {
		return
	}
	c.state = state
}

func (c *Client) hasSnapshot() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.snapshot.Entries) > 0 || c.snapshot.Revision > 0 || c.snapshot.Checksum != ""
}

func (c *Client) isClosed() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.state == ClientStateClosed
}

func (c *Client) ensureOpen() error {
	if c.isClosed() {
		return ErrClientClosed
	}
	return nil
}

func (c *Client) retryDelay(err error, attempt int) time.Duration {
	var clientErr *ClientError
	if errors.As(err, &clientErr) {
		return clientErr.retryDelay(attempt, c.options.RetryDelay)
	}
	return RetryBackoffHint{}.delay(attempt, c.options.RetryDelay)
}

func diffSnapshots(previous Snapshot, current Snapshot) []ConfigChange {
	previousEntries := previous.ToConfigIDMap()
	changes := make([]ConfigChange, 0)
	for _, entry := range current.Entries {
		key := entry.identity()
		old, ok := previousEntries[key]
		if ok {
			delete(previousEntries, key)
		}
		if !ok || old != entry {
			var previousEntry *ConfigEntry
			if ok {
				previousCopy := old
				previousEntry = &previousCopy
			}
			changes = append(changes, ConfigChange{Type: ChangeTypeUpsert, Entry: entry, PreviousEntry: previousEntry})
		}
	}
	for _, deleted := range previousEntries {
		deletedCopy := deleted
		changes = append(changes, ConfigChange{Type: ChangeTypeDelete, Entry: deleted, PreviousEntry: &deletedCopy})
	}
	return changes
}

func withPreviousEntries(changes []ConfigChange, previous Snapshot) []ConfigChange {
	previousEntries := previous.ToConfigIDMap()
	enriched := make([]ConfigChange, 0, len(changes))
	for _, change := range changes {
		if change.PreviousEntry == nil {
			if old, ok := previousEntries[change.Entry.identity()]; ok {
				oldCopy := old
				change.PreviousEntry = &oldCopy
			}
		}
		enriched = append(enriched, change)
	}
	return enriched
}

func initialEvent(snapshot Snapshot) ChangeEvent {
	changes := make([]ConfigChange, 0, len(snapshot.Entries))
	for _, entry := range snapshot.Entries {
		changes = append(changes, ConfigChange{Type: ChangeTypeUpsert, Entry: entry})
	}
	return ChangeEvent{
		Source:           ChangeSourceInitial,
		PreviousSnapshot: EmptySnapshot(),
		CurrentSnapshot:  snapshot.Clone(),
		Changes:          changes,
	}
}

func sleepContext(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func (c *Client) String() string {
	return fmt.Sprintf("stellnula.Client{%s/%s/%s}", c.options.AppID, c.options.Env, c.options.Cluster)
}
