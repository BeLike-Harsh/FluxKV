package stats

import (
	"sync"
	"sync/atomic"
	"time"
)

// Manager holds all the atomic counters for the database statistics.
type Manager struct {
	// Server
	StartedAt         time.Time
	ConnectedClients  atomic.Int64
	TotalConnections  atomic.Int64
	CommandsProcessed atomic.Int64

	// Database Keys
	TotalKeys         atomic.Int64
	StringKeys        atomic.Int64
	HashKeys          atomic.Int64
	ListKeys          atomic.Int64
	SetKeys           atomic.Int64
	SortedSetKeys     atomic.Int64
	GeoKeys           atomic.Int64
	DequeKeys         atomic.Int64
	PriorityQueueKeys atomic.Int64

	// Expiration
	ExpiredKeys atomic.Int64

	// Persistence (AOF Size is checked dynamically, eviction mem is fetched from EvictMgr)
	RDBSaveCount atomic.Int64
	LastRDBSave  atomic.Int64 // Unix timestamp

	// Commands
	// Map of command name (string) -> count (*atomic.Int64)
	CommandStats sync.Map
}

func NewManager() *Manager {
	return &Manager{
		StartedAt: time.Now(),
	}
}

// TrackCommand increments the specific command count and the global command counter.
func (m *Manager) TrackCommand(cmdName string) {
	m.CommandsProcessed.Add(1)

	val, ok := m.CommandStats.Load(cmdName)
	if !ok {
		counter := &atomic.Int64{}
		counter.Add(1)
		val, _ = m.CommandStats.LoadOrStore(cmdName, counter)
		if val != counter {
			// Another goroutine inserted first
			val.(*atomic.Int64).Add(1)
		}
	} else {
		val.(*atomic.Int64).Add(1)
	}
}
