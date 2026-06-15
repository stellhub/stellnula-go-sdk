package core

import (
	"strings"
	"sync"
)

// ChangeType describes how one config entry changed.
type ChangeType string

const (
	ChangeTypeUpsert      ChangeType = "UPSERT"
	ChangeTypeDelete      ChangeType = "DELETE"
	ChangeTypeGrayChanged ChangeType = "GRAY_CHANGED"
)

// ChangeSource describes where a change came from.
type ChangeSource string

const (
	ChangeSourceInitial   ChangeSource = "INITIAL"
	ChangeSourceBootstrap ChangeSource = "BOOTSTRAP"
	ChangeSourceFullSync  ChangeSource = "FULL_SYNC"
	ChangeSourceWatch     ChangeSource = "WATCH"
	ChangeSourceRecovery  ChangeSource = "RECOVERY"
)

// ConfigChange is one entry-level change.
type ConfigChange struct {
	Type          ChangeType
	Entry         ConfigEntry
	PreviousEntry *ConfigEntry
}

// ChangeEvent is delivered to filtered listeners.
type ChangeEvent struct {
	Source           ChangeSource
	PreviousSnapshot Snapshot
	CurrentSnapshot  Snapshot
	Changes          []ConfigChange
}

// Listener receives raw snapshot changes.
type Listener func(snapshot Snapshot, changes []ConfigChange)

// EventListener receives a filtered event.
type EventListener func(event ChangeEvent)

// ChangePredicate filters entry changes.
type ChangePredicate func(change ConfigChange) bool

// Registration removes a listener when closed.
type Registration interface {
	Close() error
}

type listenerRegistration struct {
	once    sync.Once
	closeFn func()
}

func (r *listenerRegistration) Close() error {
	r.once.Do(func() {
		if r.closeFn != nil {
			r.closeFn()
		}
	})
	return nil
}

func allChanges(ConfigChange) bool {
	return true
}

func keyPredicate(key string) ChangePredicate {
	return func(change ConfigChange) bool {
		return change.Entry.ConfigKey == key || change.Entry.ConfigID == key
	}
}

func prefixPredicate(prefix string) ChangePredicate {
	normalized := strings.Trim(strings.TrimSpace(prefix), ".")
	return func(change ConfigChange) bool {
		if normalized == "" {
			return true
		}
		key := change.Entry.ConfigKey
		return key == normalized || strings.HasPrefix(key, normalized+".")
	}
}
