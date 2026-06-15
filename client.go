package stellnula

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const (
	defaultTimeout    = 10 * time.Second
	bootstrapPath     = "/api/v1/client/bootstrap"
	apiKeyHeader      = "X-Stellnula-Api-Key"
	defaultScopeValue = "default"
	userAgentHeader   = "User-Agent"
	defaultUserAgent  = "stellnula-go-sdk"
	contentTypeHeader = "Content-Type"
	acceptHeader      = "Accept"
	applicationJSON   = "application/json"
)

var ErrAppIDRequired = errors.New("stellnula: app id is required")

type Client struct {
	options    Options
	httpClient *http.Client
}

func NewClient(options Options) (*Client, error) {
	normalized, err := options.normalize()
	if err != nil {
		return nil, err
	}
	return &Client{
		options:    normalized,
		httpClient: normalized.HTTPClient,
	}, nil
}

func (c *Client) SyncNow(ctx context.Context) (*Snapshot, error) {
	requestBody := BootstrapRequest{
		AppID:     c.options.AppID,
		Env:       c.options.Env,
		Cluster:   c.options.Cluster,
		Namespace: c.options.Namespace,
		Group:     c.options.Group,
		Labels:    c.options.Labels,
	}
	payload, err := json.Marshal(requestBody)
	if err != nil {
		return nil, fmt.Errorf("marshal bootstrap request: %w", err)
	}

	request, err := http.NewRequestWithContext(ctx, http.MethodPost, c.resolve(bootstrapPath), bytes.NewReader(payload))
	if err != nil {
		return nil, fmt.Errorf("create bootstrap request: %w", err)
	}
	request.Header.Set(contentTypeHeader, applicationJSON)
	request.Header.Set(acceptHeader, applicationJSON)
	request.Header.Set(userAgentHeader, defaultUserAgent)
	if c.options.APIKey != "" {
		request.Header.Set(apiKeyHeader, c.options.APIKey)
	}

	response, err := c.httpClient.Do(request)
	if err != nil {
		return nil, fmt.Errorf("call stellnula bootstrap api: %w", err)
	}
	defer response.Body.Close()

	body, err := io.ReadAll(response.Body)
	if err != nil {
		return nil, fmt.Errorf("read bootstrap response: %w", err)
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return nil, &HTTPError{StatusCode: response.StatusCode, Body: string(body)}
	}

	var snapshot Snapshot
	if err := json.Unmarshal(body, &snapshot); err != nil {
		return nil, fmt.Errorf("decode bootstrap response: %w", err)
	}
	return &snapshot, nil
}

func (c *Client) resolve(path string) string {
	base := strings.TrimRight(c.options.Endpoint, "/")
	return base + path
}

type Options struct {
	Endpoint   string
	AppID      string
	Env        string
	Cluster    string
	Namespace  string
	Group      string
	Labels     map[string]string
	APIKey     string
	HTTPClient *http.Client
}

func (o Options) normalize() (Options, error) {
	if o.AppID == "" {
		return Options{}, ErrAppIDRequired
	}
	if o.Endpoint == "" {
		return Options{}, errors.New("stellnula: endpoint is required")
	}
	if _, err := url.ParseRequestURI(o.Endpoint); err != nil {
		return Options{}, fmt.Errorf("stellnula: invalid endpoint: %w", err)
	}
	if o.Env == "" {
		o.Env = "dev"
	}
	if o.Cluster == "" {
		o.Cluster = defaultScopeValue
	}
	if o.Namespace == "" {
		o.Namespace = defaultScopeValue
	}
	if o.Group == "" {
		o.Group = defaultScopeValue
	}
	if o.Labels == nil {
		o.Labels = map[string]string{}
	}
	if o.HTTPClient == nil {
		o.HTTPClient = &http.Client{Timeout: defaultTimeout}
	}
	return o, nil
}

type BootstrapRequest struct {
	AppID     string            `json:"appId"`
	Env       string            `json:"env"`
	Cluster   string            `json:"cluster"`
	Namespace string            `json:"namespace"`
	Group     string            `json:"group"`
	Labels    map[string]string `json:"labels,omitempty"`
}

type HTTPError struct {
	StatusCode int
	Body       string
}

func (e *HTTPError) Error() string {
	return fmt.Sprintf("stellnula: http status %d: %s", e.StatusCode, e.Body)
}
