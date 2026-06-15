package core

import (
	"errors"
	"fmt"
	"time"
)

// ClientError is a structured data-plane error returned by stellnula-service.
type ClientError struct {
	StatusCode       int
	Body             string
	Code             string
	Retryable        bool
	RetryAfterMillis int64
	RetryBackoff     *RetryBackoffHint
	FullSyncRequired bool
	FullSyncReason   string
	Message          string
}

func (e *ClientError) Error() string {
	if e == nil {
		return "stellnula: client error"
	}
	if e.Code != "" || e.Message != "" {
		return fmt.Sprintf("stellnula: %s: %s", e.Code, e.Message)
	}
	return fmt.Sprintf("stellnula: http status %d: %s", e.StatusCode, e.Body)
}

func (e *ClientError) retryDelay(attempt int, fallback time.Duration) time.Duration {
	if e != nil && e.RetryAfterMillis > 0 {
		return time.Duration(e.RetryAfterMillis) * time.Millisecond
	}
	if e != nil && e.RetryBackoff != nil {
		return e.RetryBackoff.delay(attempt, fallback)
	}
	return RetryBackoffHint{}.delay(attempt, fallback)
}

func errorCode(err error) string {
	var clientErr *ClientError
	if errors.As(err, &clientErr) && clientErr.Code != "" {
		return clientErr.Code
	}
	return fmt.Sprintf("%T", err)
}
