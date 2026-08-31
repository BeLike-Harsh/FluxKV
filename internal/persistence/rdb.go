package persistence

import (
	"encoding/json"
	"os"
	"sync"
	"time"

	"github.com/harsh/fluxkv/internal/database"
	"github.com/harsh/fluxkv/internal/logger"
	"github.com/harsh/fluxkv/internal/stats"
)

// RDBManager implements Manager for RDB-style point-in-time snapshots.
type RDBManager struct {
	filename     string
	saveInterval time.Duration
	ticker       *time.Ticker
	quit         chan struct{}
	wg           sync.WaitGroup
	logger       *logger.Logger
	stats        *stats.Manager
}

func NewRDBManager(filename string, saveInterval time.Duration, l *logger.Logger, statMgr *stats.Manager) *RDBManager {
	return &RDBManager{
		filename:     filename,
		saveInterval: saveInterval,
		quit:         make(chan struct{}),
		logger:       l,
		stats:        statMgr,
	}
}

// Start launches a background goroutine to periodically take snapshots.
func (r *RDBManager) Start(db *database.Database) {
	if r.saveInterval <= 0 {
		return
	}
	
	r.ticker = time.NewTicker(r.saveInterval)
	r.wg.Add(1)
	
	go func() {
		defer r.wg.Done()
		for {
			select {
			case <-r.ticker.C:
				if r.logger != nil {
					r.logger.Infof("Starting background RDB save to %s", r.filename)
				}
				start := time.Now()
				err := r.Snapshot(db)
				if err != nil && r.logger != nil {
					r.logger.Errorf("Background RDB save failed: %v", err)
				} else if err == nil {
					if r.logger != nil {
						r.logger.Infof("Background RDB save completed in %v", time.Since(start))
					}
					if r.stats != nil {
						r.stats.RDBSaveCount.Add(1)
						r.stats.LastRDBSave.Store(time.Now().Unix())
					}
				}
			case <-r.quit:
				return
			}
		}
	}()
}

// Load reads the snapshot from disk and restores the database.
func (r *RDBManager) Load(db *database.Database) error {
	file, err := os.Open(r.filename)
	if err != nil {
		if os.IsNotExist(err) {
			return nil // Normal behavior if database is completely new
		}
		return err
	}
	defer file.Close()

	var data map[string]database.Value
	if err := json.NewDecoder(file).Decode(&data); err != nil {
		return err
	}

	db.RestoreMap(data)
	return nil
}

// AppendCommand is a no-op for RDB since RDB takes full snapshots instead of logging operations.
func (r *RDBManager) AppendCommand(command string, args []string) error {
	return nil
}

// Snapshot immediately takes a snapshot of the database state and saves it to disk.
func (r *RDBManager) Snapshot(db *database.Database) error {
	data := db.DumpMap()

	// Use a temporary file to avoid corruption if the program crashes while writing
	tempFile := r.filename + ".tmp"
	file, err := os.Create(tempFile)
	if err != nil {
		return err
	}
	
	if err := json.NewEncoder(file).Encode(data); err != nil {
		file.Close()
		return err
	}
	file.Close()

	// Atomic rename ensures the main file is always valid
	return os.Rename(tempFile, r.filename)
}

// Close stops the periodic snapshotting and waits for it to finish.
func (r *RDBManager) Close() error {
	if r.ticker != nil {
		r.ticker.Stop()
	}
	close(r.quit)
	r.wg.Wait()
	return nil
}
