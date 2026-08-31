package eviction

import (
	"fmt"
	"sync/atomic"

	"github.com/harsh/fluxkv/internal/logger"
	"github.com/harsh/fluxkv/internal/stats"
)

// Policy represents the chosen memory eviction policy.
type Policy string

const (
	PolicyAllKeysRandom  Policy = "allkeys-random"
	PolicyAllKeysLRU     Policy = "allkeys-lru"
	PolicyAllKeysLFU     Policy = "allkeys-lfu"
	PolicyVolatileRandom Policy = "volatile-random"
	PolicyVolatileLRU    Policy = "volatile-lru"
	PolicyVolatileLFU    Policy = "volatile-lfu"
	PolicyVolatileTTL    Policy = "volatile-ttl"
)

// Sample represents a randomly picked key and its metadata for eviction evaluation.
type Sample struct {
	Key        string
	LastAccess int64
	Frequency  uint32
	ExpiresAt  int64
}

// Store defines the interface the Eviction Manager uses to inspect and modify the database.
// All methods must be safe to call while the database write lock is held.
type Store interface {
	EvictDelete(key string) bool
	SampleKeys(count int, volatileOnly bool) []Sample
}

// Manager tracks database memory usage and manages eviction policies.
type Manager struct {
	usedMemory        atomic.Int64
	maxMemory         atomic.Int64
	evictedKeys       atomic.Int64
	evictionAttempts  atomic.Int64
	evictionFailures  atomic.Int64
	policy            Policy
	maxSamples        int
	logger            *logger.Logger
	stats             *stats.Manager
}

// NewManager creates a new eviction Manager.
func NewManager(maxMemory int64, policy Policy, maxSamples int, l *logger.Logger, statMgr *stats.Manager) *Manager {
	if maxSamples <= 0 {
		maxSamples = 5 // Default Redis sample size
	}
	m := &Manager{
		policy:     policy,
		maxSamples: maxSamples,
		logger:     l,
		stats:      statMgr,
	}
	m.maxMemory.Store(maxMemory)
	return m
}

// CheckAndEvict runs the eviction loop until memory is below the limit.
// It returns an error if memory cannot be freed (OOM).
func (m *Manager) CheckAndEvict(store Store, incomingBytes int64) error {
	maxMem := m.MaxMemory()
	if maxMem == 0 {
		return nil // Unlimited memory
	}

	for (m.UsedMemory() + incomingBytes) > maxMem {
		m.evictionAttempts.Add(1)

		if m.logger != nil {
			m.logger.Warnf("Memory limit reached. used_memory: %d, max_memory: %d. Evicting...", m.UsedMemory(), maxMem)
		}

		victim := m.selectVictim(store)
		if victim == "" {
			m.evictionFailures.Add(1)
			if m.logger != nil {
				m.logger.Errorf("Eviction failed: No suitable key found")
			}
			return fmt.Errorf("OOM command not allowed when used memory > 'maxmemory'")
		}

		if store.EvictDelete(victim) {
			m.IncrementEvicted()
			if m.logger != nil {
				m.logger.Infof("Evicted key: %s", victim)
			}
			if m.stats != nil {
				m.stats.TotalKeys.Add(-1)
			}
		}
	}

	return nil
}

func (m *Manager) selectVictim(store Store) string {
	switch m.policy {
	case PolicyAllKeysRandom:
		samples := store.SampleKeys(1, false)
		if len(samples) > 0 {
			return samples[0].Key
		}
	
	case PolicyVolatileRandom:
		samples := store.SampleKeys(1, true)
		if len(samples) > 0 {
			return samples[0].Key
		}

	case PolicyAllKeysLRU, PolicyVolatileLRU:
		volatileOnly := (m.policy == PolicyVolatileLRU)
		samples := store.SampleKeys(m.maxSamples, volatileOnly)
		
		if len(samples) == 0 {
			return ""
		}

		// Find the oldest sample (smallest LastAccess)
		oldest := samples[0]
		for _, s := range samples[1:] {
			if s.LastAccess < oldest.LastAccess {
				oldest = s
			}
		}
		return oldest.Key

	case PolicyAllKeysLFU, PolicyVolatileLFU:
		volatileOnly := (m.policy == PolicyVolatileLFU)
		samples := store.SampleKeys(m.maxSamples, volatileOnly)
		
		if len(samples) == 0 {
			return ""
		}

		// Find the least frequently used (lowest Frequency)
		// If tied, fallback to LRU (oldest LastAccess)
		lowest := samples[0]
		for _, s := range samples[1:] {
			if s.Frequency < lowest.Frequency {
				lowest = s
			} else if s.Frequency == lowest.Frequency && s.LastAccess < lowest.LastAccess {
				lowest = s
			}
		}
		return lowest.Key
	case PolicyVolatileTTL:
		samples := store.SampleKeys(m.maxSamples, true)
		if len(samples) == 0 {
			return ""
		}

		shortest := samples[0]
		for _, s := range samples[1:] {
			if s.ExpiresAt < shortest.ExpiresAt {
				shortest = s
			}
		}
		return shortest.Key
	}
	// Fallback or unimplemented policy
	return ""
}

// AddMemory increases the tracked used memory.
func (m *Manager) AddMemory(bytes int64) {
	m.usedMemory.Add(bytes)
}

// SubMemory decreases the tracked used memory.
func (m *Manager) SubMemory(bytes int64) {
	m.usedMemory.Add(-bytes)
}

// IncrementEvicted increments the count of evicted keys.
func (m *Manager) IncrementEvicted() {
	m.evictedKeys.Add(1)
}

// UsedMemory returns the current memory usage in bytes.
func (m *Manager) UsedMemory() int64 {
	return m.usedMemory.Load()
}

// MaxMemory returns the configured max memory in bytes.
func (m *Manager) MaxMemory() int64 {
	return m.maxMemory.Load()
}

// EvictedKeys returns the total number of keys evicted due to memory limits.
func (m *Manager) EvictedKeys() int64 {
	return m.evictedKeys.Load()
}

// EvictionAttempts returns the total number of eviction cycles attempted.
func (m *Manager) EvictionAttempts() int64 {
	return m.evictionAttempts.Load()
}

// EvictionFailures returns the number of times eviction failed (e.g., no eligible keys).
func (m *Manager) EvictionFailures() int64 {
	return m.evictionFailures.Load()
}

// Policy returns the currently active eviction policy.
func (m *Manager) Policy() Policy {
	return m.policy
}
