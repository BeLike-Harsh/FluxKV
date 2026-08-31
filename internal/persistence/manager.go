package persistence

import "github.com/harsh/fluxkv/internal/database"

// Manager defines the interface for managing database persistence (both AOF and RDB).
type Manager interface {
	// Load reconstructs the database state from disk on startup.
	Load(db *database.Database) error
	
	// AppendCommand logs a modifying command to the persistent storage (for AOF).
	AppendCommand(command string, args []string) error
	
	// Snapshot takes a full point-in-time snapshot of the database (for RDB).
	Snapshot(db *database.Database) error
	
	// Close gracefully closes any open files or background processes.
	Close() error
}

// NoopManager is a null-object implementation used when persistence is disabled.
type NoopManager struct{}

// Load does nothing when persistence is disabled.
func (n *NoopManager) Load(db *database.Database) error { return nil }

// AppendCommand does nothing when persistence is disabled.
func (n *NoopManager) AppendCommand(command string, args []string) error { return nil }

// Snapshot does nothing when persistence is disabled.
func (n *NoopManager) Snapshot(db *database.Database) error { return nil }

// Close does nothing when persistence is disabled.
func (n *NoopManager) Close() error { return nil }
