package core

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

type httpTransport struct {
	options        Options
	client         *http.Client
	failureTracker *serverFailureTracker
	tracer         trace.Tracer
}

func newHTTPTransport(options Options) *httpTransport {
	transport := &httpTransport{
		options:        options,
		client:         options.HTTPClient,
		failureTracker: newServerFailureTracker(options.ServerFailureCooldown),
	}
	if options.Observability.TracerProvider != nil {
		transport.tracer = options.Observability.TracerProvider.Tracer("github.com/stellhub/stellnula-go-sdk")
	}
	return transport
}

type bootstrapResult struct {
	snapshot     Snapshot
	grpcEndpoint string
}

// DeltaResult describes a delta synchronization response.
type DeltaResult struct {
	FromRevision     int64
	ToRevision       int64
	Checksum         string
	Changes          []ConfigChange
	FullSyncRequired bool
	FullSyncReason   string
}

func (t *httpTransport) bootstrap(ctx context.Context, currentRevision int64) (bootstrapResult, error) {
	entries := make([]ConfigEntry, 0)
	pageToken := ""
	var response bootstrapResponse
	for {
		body := t.bootstrapRequest(currentRevision, pageToken)
		if err := t.sendJSON(ctx, http.MethodPost, bootstrapPath, nil, body, &response); err != nil {
			return bootstrapResult{}, err
		}
		entries = append(entries, response.entries()...)
		pageToken = nextPageToken(response.Protocol)
		if pageToken == "" {
			break
		}
	}
	checksum := response.SnapshotChecksum
	if checksum == "" {
		checksum = response.Checksum
	}
	snapshot, err := t.toSnapshot(ctx, response.Revision, checksum, entries)
	if err != nil {
		return bootstrapResult{}, err
	}
	return bootstrapResult{
		snapshot:     snapshot,
		grpcEndpoint: t.selectGRPCEndpoint(response.Servers),
	}, nil
}

func (t *httpTransport) fetchFull(ctx context.Context) (Snapshot, error) {
	entries := make([]ConfigEntry, 0)
	pageToken := ""
	var response snapshotResponse
	for {
		query := t.clientQuery(map[string]string{"pageToken": pageToken})
		if err := t.sendGET(ctx, fullConfigPath, query, &response); err != nil {
			return EmptySnapshot(), err
		}
		entries = append(entries, response.Entries...)
		pageToken = nextPageToken(response.Protocol)
		if pageToken == "" {
			break
		}
	}
	return t.toSnapshot(ctx, response.Revision, response.Checksum, entries)
}

func (t *httpTransport) fetchDelta(ctx context.Context, fromRevision int64) (DeltaResult, error) {
	changes := make([]ConfigChange, 0)
	pageToken := ""
	var response deltaResponse
	fullSyncRequired := false
	fullSyncReason := ""
	for {
		query := t.clientQuery(map[string]string{
			"fromRevision": strconv.FormatInt(fromRevision, 10),
			"pageToken":    pageToken,
		})
		if err := t.sendGET(ctx, deltaConfigPath, query, &response); err != nil {
			return DeltaResult{}, err
		}
		for _, change := range response.Changes {
			entry, err := t.toEntry(ctx, change.Entry, true)
			if err != nil {
				return DeltaResult{}, err
			}
			changes = append(changes, ConfigChange{Type: normalizeChangeType(change.Type), Entry: entry})
		}
		if response.Protocol != nil {
			fullSyncRequired = fullSyncRequired || response.Protocol.FullSyncRequired
			if response.Protocol.FullSyncReason != "" {
				fullSyncReason = response.Protocol.FullSyncReason
			}
		}
		pageToken = nextPageToken(response.Protocol)
		if pageToken == "" {
			break
		}
	}
	return DeltaResult{
		FromRevision:     response.FromRevision,
		ToRevision:       response.ToRevision,
		Checksum:         response.Checksum,
		Changes:          changes,
		FullSyncRequired: fullSyncRequired,
		FullSyncReason:   fullSyncReason,
	}, nil
}

func (t *httpTransport) fetchContent(ctx context.Context, configID string) (ConfigEntry, error) {
	query := t.clientQuery(map[string]string{"configId": configID})
	var response configContentResponse
	if err := t.sendGET(ctx, contentPath, query, &response); err != nil {
		return ConfigEntry{}, err
	}
	return t.toEntry(ctx, response.Content, false)
}

func (t *httpTransport) heartbeat(ctx context.Context, snapshot Snapshot, localFileLoaded bool) error {
	body := clientStateRequest{
		AppID:               t.options.AppID,
		ClientID:            t.options.ClientID,
		Env:                 t.options.Env,
		Region:              t.options.Region,
		Zone:                t.options.Zone,
		Cluster:             t.options.Cluster,
		Namespace:           t.options.Namespace,
		Group:               t.options.Group,
		ClientIP:            t.options.ClientIP,
		HostName:            t.options.HostName,
		SDKVersion:          t.options.SDKVersion,
		Labels:              t.options.Labels,
		LocalRevision:       snapshot.Revision,
		LocalChecksum:       snapshot.Checksum,
		LocalFileLoaded:     localFileLoaded,
		LastSuccessSyncTime: time.Now().Format(time.RFC3339Nano),
		Subscriptions:       t.options.Subscriptions,
		APIVersion:          t.options.APIVersion,
	}
	var response clientStateResponse
	return t.sendJSON(ctx, http.MethodPost, heartbeatPath, nil, body, &response)
}

func (t *httpTransport) markGRPCEndpointFailure(endpoint string) {
	t.failureTracker.markFailure(endpoint)
}

func (t *httpTransport) markGRPCEndpointSuccess(endpoint string) {
	t.failureTracker.markSuccess(endpoint)
}

func (t *httpTransport) sendGET(ctx context.Context, path string, query url.Values, out any) error {
	return t.sendJSON(ctx, http.MethodGet, path, query, nil, out)
}

func (t *httpTransport) sendJSON(ctx context.Context, method, path string, query url.Values, body any, out any) error {
	var reader io.Reader
	if body != nil {
		payload, err := json.Marshal(body)
		if err != nil {
			return fmt.Errorf("stellnula: marshal %s request: %w", path, err)
		}
		reader = bytes.NewReader(payload)
	}
	endpoint := t.resolve(path, query)
	requestCtx := ctx
	if _, ok := ctx.Deadline(); !ok && t.options.RequestTimeout > 0 {
		var cancel context.CancelFunc
		requestCtx, cancel = context.WithTimeout(ctx, t.options.RequestTimeout)
		defer cancel()
	}
	var span trace.Span
	if t.tracer != nil {
		requestCtx, span = t.tracer.Start(
			requestCtx,
			"stellnula.http."+strings.ToLower(method),
			trace.WithAttributes(
				attribute.String("http.request.method", method),
				attribute.String("url.path", path),
				attribute.String("server.address", t.options.Endpoint),
			),
		)
		defer span.End()
	}
	request, err := http.NewRequestWithContext(requestCtx, method, endpoint, reader)
	if err != nil {
		if span != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
		}
		return fmt.Errorf("stellnula: create %s request: %w", path, err)
	}
	request.Header.Set(acceptHeader, applicationJSON)
	request.Header.Set(apiVersionHeader, t.options.APIVersion)
	request.Header.Set(sdkVersionHeader, t.options.SDKVersion)
	request.Header.Set(acceptEncodingHeader, gzipEncoding)
	if body != nil {
		request.Header.Set(contentTypeHeader, applicationJSONWithCharset)
	}
	token, err := t.options.TokenProvider.Token(requestCtx)
	if err != nil {
		if span != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
		}
		return fmt.Errorf("stellnula: get token: %w", err)
	}
	if token != "" {
		request.Header.Set(authorizationHeader, "Bearer "+token)
		request.Header.Set(legacyAPIKeyHeader, token)
	}
	response, err := t.client.Do(request)
	if err != nil {
		if span != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
		}
		return fmt.Errorf("stellnula: call %s: %w", path, err)
	}
	defer response.Body.Close()
	if span != nil {
		span.SetAttributes(attribute.Int("http.response.status_code", response.StatusCode))
	}
	responseBody, err := readResponseBody(response)
	if err != nil {
		if span != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
		}
		return fmt.Errorf("stellnula: read %s response: %w", path, err)
	}
	if response.StatusCode < http.StatusOK || response.StatusCode >= http.StatusMultipleChoices {
		if span != nil {
			span.SetStatus(codes.Error, http.StatusText(response.StatusCode))
		}
		return t.toClientError(response.StatusCode, responseBody)
	}
	if out == nil || len(responseBody) == 0 {
		return nil
	}
	if err := json.Unmarshal(responseBody, out); err != nil {
		if span != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
		}
		return fmt.Errorf("stellnula: decode %s response: %w", path, err)
	}
	if span != nil {
		span.SetStatus(codes.Ok, "")
	}
	return nil
}

func readResponseBody(response *http.Response) ([]byte, error) {
	var reader io.Reader = response.Body
	if strings.EqualFold(response.Header.Get(contentEncodingHeader), gzipEncoding) {
		gzipReader, err := gzip.NewReader(response.Body)
		if err != nil {
			return nil, err
		}
		defer gzipReader.Close()
		reader = gzipReader
	}
	return io.ReadAll(reader)
}

func (t *httpTransport) resolve(path string, query url.Values) string {
	raw := t.options.Endpoint + path
	if len(query) == 0 {
		return raw
	}
	return raw + "?" + query.Encode()
}

func (t *httpTransport) clientQuery(extras map[string]string) url.Values {
	query := url.Values{}
	query.Set("appId", t.options.AppID)
	query.Set("clientId", t.options.ClientID)
	query.Set("env", t.options.Env)
	query.Set("region", t.options.Region)
	query.Set("zone", t.options.Zone)
	query.Set("cluster", t.options.Cluster)
	query.Set("namespace", t.options.Namespace)
	query.Set("group", t.options.Group)
	query.Set("apiVersion", t.options.APIVersion)
	query.Set("sdkVersion", t.options.SDKVersion)
	query.Set("acceptedCompressions", gzipEncoding)
	query.Set("pageSize", strconv.Itoa(t.options.PageSize))
	query.Set("maxPayloadBytes", strconv.Itoa(t.options.MaxPayloadBytes))
	query.Set("acceptLargeFileReference", strconv.FormatBool(t.options.AcceptLargeFileReference))
	for key, value := range extras {
		query.Set(key, value)
	}
	return query
}

func (t *httpTransport) selectGRPCEndpoint(servers []ServerEndpoint) string {
	if t.options.GRPCEndpoint != "" {
		endpoint := normalizeGRPCEndpoint(t.options.GRPCEndpoint)
		if t.failureTracker.available(endpoint) {
			return endpoint
		}
		return ""
	}
	candidates := make([]ServerEndpoint, 0, len(servers))
	for _, server := range servers {
		if strings.TrimSpace(server.GRPCAddress) == "" {
			continue
		}
		if !server.Healthy && server.Status != "" {
			continue
		}
		endpoint := normalizeGRPCEndpoint(server.GRPCAddress)
		if !t.failureTracker.available(endpoint) {
			continue
		}
		candidates = append(candidates, server)
	}
	if len(candidates) == 0 {
		return ""
	}
	hashKey := t.options.AppID + ":" + t.options.ClientID + ":" + t.options.Env + ":" + t.options.Namespace
	selected, ok := t.options.ServerSelector.Select(candidates, hashKey)
	if !ok {
		return ""
	}
	return normalizeGRPCEndpoint(selected.GRPCAddress)
}

func (t *httpTransport) toSnapshot(ctx context.Context, revision int64, checksum string, entries []ConfigEntry) (Snapshot, error) {
	resolved := make([]ConfigEntry, 0, len(entries))
	for _, entry := range entries {
		resolvedEntry, err := t.toEntry(ctx, entry, true)
		if err != nil {
			return EmptySnapshot(), err
		}
		resolved = append(resolved, resolvedEntry)
	}
	if !MatchesChecksum(checksum, resolved) {
		return EmptySnapshot(), &ClientError{
			Code:             "CHECKSUM_MISMATCH",
			Retryable:        true,
			FullSyncRequired: true,
			FullSyncReason:   "LOCAL_CHECKSUM_MISMATCH",
			Message:          "Stellnula snapshot checksum mismatch",
		}
	}
	return NewSnapshot(revision, checksum, resolved), nil
}

func (t *httpTransport) toEntry(ctx context.Context, entry ConfigEntry, resolveReference bool) (ConfigEntry, error) {
	if resolveReference && strings.EqualFold(entry.DeliveryMode, "REFERENCE") && entry.ValueRef != "" {
		return t.fetchContent(ctx, entry.ConfigID)
	}
	value, err := decodeConfigValue(entry.ConfigValue(), entry.ValueEncoding)
	if err != nil {
		return ConfigEntry{}, err
	}
	entry.Value = value
	entry.Content = ""
	return entry, nil
}

func decodeConfigValue(value, encoding string) (string, error) {
	if !strings.EqualFold(encoding, "gzip+base64") {
		return value, nil
	}
	compressed, err := base64.StdEncoding.DecodeString(value)
	if err != nil {
		return "", err
	}
	reader, err := gzip.NewReader(bytes.NewReader(compressed))
	if err != nil {
		return "", err
	}
	defer reader.Close()
	decoded, err := io.ReadAll(reader)
	if err != nil {
		return "", err
	}
	return string(decoded), nil
}

func normalizeChangeType(value string) ChangeType {
	switch strings.ToUpper(strings.TrimSpace(value)) {
	case string(ChangeTypeDelete):
		return ChangeTypeDelete
	case string(ChangeTypeGrayChanged):
		return ChangeTypeGrayChanged
	default:
		return ChangeTypeUpsert
	}
}

func (t *httpTransport) toClientError(statusCode int, body []byte) error {
	var response errorResponse
	if len(body) > 0 && json.Unmarshal(body, &response) == nil && (response.Code != "" || response.Message != "") {
		return &ClientError{
			StatusCode:       statusCode,
			Body:             string(body),
			Code:             response.Code,
			Retryable:        response.Retryable,
			RetryAfterMillis: response.RetryAfterMillis,
			RetryBackoff:     response.RetryBackoff,
			FullSyncRequired: response.FullSyncRequired,
			FullSyncReason:   response.FullSyncReason,
			Message:          response.Message,
		}
	}
	return &ClientError{StatusCode: statusCode, Body: string(body)}
}

func nextPageToken(protocol *protocolMetaResponse) string {
	if protocol == nil || !protocol.HasMore {
		return ""
	}
	return protocol.NextPageToken
}

func (t *httpTransport) bootstrapRequest(currentRevision int64, pageToken string) bootstrapRequest {
	return bootstrapRequest{
		AppID:                    t.options.AppID,
		ClientID:                 t.options.ClientID,
		SDKVersion:               t.options.SDKVersion,
		Env:                      t.options.Env,
		Region:                   t.options.Region,
		Zone:                     t.options.Zone,
		Cluster:                  t.options.Cluster,
		Namespace:                t.options.Namespace,
		Group:                    t.options.Group,
		ClientIP:                 t.options.ClientIP,
		Labels:                   t.options.Labels,
		CurrentRevision:          currentRevision,
		Subscriptions:            t.options.Subscriptions,
		SupportedTransports:      []string{"grpc", "http"},
		APIVersion:               t.options.APIVersion,
		AcceptedCompressions:     gzipEncoding,
		PageSize:                 t.options.PageSize,
		PageToken:                pageToken,
		MaxPayloadBytes:          t.options.MaxPayloadBytes,
		AcceptLargeFileReference: t.options.AcceptLargeFileReference,
	}
}

type bootstrapRequest struct {
	AppID                    string            `json:"appId"`
	ClientID                 string            `json:"clientId"`
	SDKVersion               string            `json:"sdkVersion"`
	Env                      string            `json:"env"`
	Region                   string            `json:"region"`
	Zone                     string            `json:"zone"`
	Cluster                  string            `json:"cluster"`
	Namespace                string            `json:"namespace"`
	Group                    string            `json:"group"`
	ClientIP                 string            `json:"clientIp,omitempty"`
	Labels                   map[string]string `json:"labels,omitempty"`
	CurrentRevision          int64             `json:"currentRevision"`
	Subscriptions            []Subscription    `json:"subscriptions,omitempty"`
	SupportedTransports      []string          `json:"supportedTransports"`
	APIVersion               string            `json:"apiVersion"`
	AcceptedCompressions     string            `json:"acceptedCompressions"`
	PageSize                 int               `json:"pageSize"`
	PageToken                string            `json:"pageToken,omitempty"`
	MaxPayloadBytes          int               `json:"maxPayloadBytes"`
	AcceptLargeFileReference bool              `json:"acceptLargeFileReference"`
}

type bootstrapResponse struct {
	Protocol         *protocolMetaResponse `json:"protocol"`
	Revision         int64                 `json:"revision"`
	SnapshotChecksum string                `json:"snapshotChecksum"`
	Checksum         string                `json:"checksum"`
	Configs          []ConfigEntry         `json:"configs"`
	Entries          []ConfigEntry         `json:"entries"`
	Servers          []ServerEndpoint      `json:"servers"`
}

func (r bootstrapResponse) entries() []ConfigEntry {
	if len(r.Configs) > 0 {
		return r.Configs
	}
	return r.Entries
}

type snapshotResponse struct {
	Protocol *protocolMetaResponse `json:"protocol"`
	Revision int64                 `json:"revision"`
	Checksum string                `json:"checksum"`
	Entries  []ConfigEntry         `json:"entries"`
}

type deltaResponse struct {
	Protocol     *protocolMetaResponse  `json:"protocol"`
	FromRevision int64                  `json:"fromRevision"`
	ToRevision   int64                  `json:"toRevision"`
	Checksum     string                 `json:"checksum"`
	Changes      []configChangeResponse `json:"changes"`
}

type configChangeResponse struct {
	Type  string      `json:"type"`
	Entry ConfigEntry `json:"entry"`
}

type configContentResponse struct {
	Protocol *protocolMetaResponse `json:"protocol"`
	Content  ConfigEntry           `json:"content"`
}

type clientStateRequest struct {
	AppID               string            `json:"appId"`
	ClientID            string            `json:"clientId"`
	Env                 string            `json:"env"`
	Region              string            `json:"region"`
	Zone                string            `json:"zone"`
	Cluster             string            `json:"cluster"`
	Namespace           string            `json:"namespace"`
	Group               string            `json:"group"`
	ClientIP            string            `json:"clientIp,omitempty"`
	HostName            string            `json:"hostName,omitempty"`
	SDKVersion          string            `json:"sdkVersion"`
	Labels              map[string]string `json:"labels,omitempty"`
	LocalRevision       int64             `json:"localRevision"`
	LocalChecksum       string            `json:"localChecksum"`
	LocalFileLoaded     bool              `json:"localFileLoaded"`
	LastSuccessSyncTime string            `json:"lastSuccessSyncTime"`
	Subscriptions       []Subscription    `json:"subscriptions,omitempty"`
	APIVersion          string            `json:"apiVersion"`
}

type clientStateResponse struct {
	Accepted       bool                  `json:"accepted"`
	ServerRevision int64                 `json:"serverRevision"`
	Protocol       *protocolMetaResponse `json:"protocol"`
}

type protocolMetaResponse struct {
	APIVersion             string            `json:"apiVersion"`
	MinSupportedAPIVersion string            `json:"minSupportedApiVersion"`
	ServerVersion          string            `json:"serverVersion"`
	SDKCompatibility       string            `json:"sdkCompatibility"`
	Compression            string            `json:"compression"`
	PageSize               int               `json:"pageSize"`
	NextPageToken          string            `json:"nextPageToken"`
	HasMore                bool              `json:"hasMore"`
	RetryAfterMillis       int64             `json:"retryAfterMillis"`
	RetryBackoff           *RetryBackoffHint `json:"retryBackoff"`
	FullSyncRequired       bool              `json:"fullSyncRequired"`
	FullSyncReason         string            `json:"fullSyncReason"`
}

type errorResponse struct {
	Code             string            `json:"code"`
	Message          string            `json:"message"`
	Retryable        bool              `json:"retryable"`
	RetryAfterMillis int64             `json:"retryAfterMillis"`
	RetryBackoff     *RetryBackoffHint `json:"retryBackoff"`
	FullSyncRequired bool              `json:"fullSyncRequired"`
	FullSyncReason   string            `json:"fullSyncReason"`
}
