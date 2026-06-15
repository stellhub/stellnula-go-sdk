package core

import (
	"hash/fnv"
	"math"
	"net/url"
	"strings"
	"sync"
	"time"
)

// ServerEndpoint describes one data-plane server returned by bootstrap.
type ServerEndpoint struct {
	ServerID    string            `json:"serverId,omitempty"`
	HTTPAddress string            `json:"httpAddress,omitempty"`
	GRPCAddress string            `json:"grpcAddress,omitempty"`
	Weight      int               `json:"weight,omitempty"`
	Region      string            `json:"region,omitempty"`
	Zone        string            `json:"zone,omitempty"`
	Healthy     bool              `json:"healthy,omitempty"`
	Status      string            `json:"status,omitempty"`
	Metadata    map[string]string `json:"metadata,omitempty"`
}

// ServerSelector selects a server from healthy candidates.
type ServerSelector interface {
	Select(servers []ServerEndpoint, hashKey string) (ServerEndpoint, bool)
}

// WeightedRendezvousSelector mirrors the Java SDK's default selector.
type WeightedRendezvousSelector struct{}

// Select chooses the highest weighted rendezvous score.
func (WeightedRendezvousSelector) Select(servers []ServerEndpoint, hashKey string) (ServerEndpoint, bool) {
	var selected ServerEndpoint
	var selectedScore float64
	ok := false
	for _, server := range servers {
		score := rendezvousScore(server, hashKey)
		if !ok || score > selectedScore {
			selected = server
			selectedScore = score
			ok = true
		}
	}
	return selected, ok
}

func rendezvousScore(server ServerEndpoint, hashKey string) float64 {
	weight := server.Weight
	if weight <= 0 {
		weight = 1
	}
	hash := fnv.New64a()
	_, _ = hash.Write([]byte(hashKey + "|" + server.ServerID + "|" + server.GRPCAddress))
	value := hash.Sum64()
	normalized := float64((value>>1)+1) / float64(math.MaxInt64+1)
	if normalized <= 0 {
		normalized = math.SmallestNonzeroFloat64
	}
	return -math.Log(normalized) / float64(weight)
}

type serverFailureTracker struct {
	mu       sync.Mutex
	cooldown time.Duration
	failures map[string]time.Time
}

func newServerFailureTracker(cooldown time.Duration) *serverFailureTracker {
	return &serverFailureTracker{
		cooldown: cooldown,
		failures: map[string]time.Time{},
	}
}

func (t *serverFailureTracker) markFailure(endpoint string) {
	if strings.TrimSpace(endpoint) == "" {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.failures[endpointKey(endpoint)] = time.Now()
}

func (t *serverFailureTracker) markSuccess(endpoint string) {
	if strings.TrimSpace(endpoint) == "" {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.failures, endpointKey(endpoint))
}

func (t *serverFailureTracker) available(endpoint string) bool {
	if strings.TrimSpace(endpoint) == "" {
		return false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	failedAt, ok := t.failures[endpointKey(endpoint)]
	if !ok {
		return true
	}
	if time.Since(failedAt) >= t.cooldown {
		delete(t.failures, endpointKey(endpoint))
		return true
	}
	return false
}

func endpointKey(endpoint string) string {
	parsed, err := url.Parse(endpoint)
	if err != nil || parsed.Host == "" {
		return endpoint
	}
	return parsed.Host
}

func normalizeGRPCEndpoint(address string) string {
	address = strings.TrimSpace(address)
	if address == "" {
		return ""
	}
	if strings.Contains(address, "://") {
		return address
	}
	return "dns:///" + address
}
