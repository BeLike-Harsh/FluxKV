package persistence

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/harsh/fluxkv/internal/database"
	"github.com/harsh/fluxkv/internal/logger"
	"github.com/harsh/fluxkv/internal/protocol"
	"github.com/harsh/fluxkv/internal/stats"
)

// AOFManager implements Manager for Append-Only File logging.
type AOFManager struct {
	filename string
	file     *os.File
	mu       sync.Mutex
	logger   *logger.Logger
	stats    *stats.Manager
}

// NewAOFManager creates a new AOFManager, opening or creating the append-only file.
func NewAOFManager(filename string, l *logger.Logger, statMgr *stats.Manager) (*AOFManager, error) {
	file, err := os.OpenFile(filename, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0666)
	if err != nil {
		return nil, err
	}

	return &AOFManager{
		filename: filename,
		file:     file,
		logger:   l,
		stats:    statMgr,
	}, nil
}

// Load replays the append-only file to reconstruct the database state.
func (a *AOFManager) Load(db *database.Database) error {
	a.mu.Lock()
	defer a.mu.Unlock()

	// Seek to beginning of the file
	if _, err := a.file.Seek(0, 0); err != nil {
		return err
	}

	reader := bufio.NewReader(a.file)

	for {
		cmd, err := protocol.ParseCommand(reader)
		if err != nil {
			if err == io.EOF {
				break
			}
			if err.Error() == "empty command" {
				continue
			}
			if a.logger != nil {
				a.logger.Warnf("AOF parse error: %v", err)
			}
			return err
		}

		// Apply the modifying commands directly. 
		// (We do this instead of calling command.Handle to avoid a circular package dependency)
		switch strings.ToUpper(cmd.Name) {
		case "SET":
			if len(cmd.Args) == 2 {
				db.Set(cmd.Args[0], cmd.Args[1])
			}
		case "DEL":
			if len(cmd.Args) == 1 {
				db.Del(cmd.Args[0])
			}
		case "EXPIRE":
			if len(cmd.Args) == 2 {
				if seconds, err := strconv.Atoi(cmd.Args[1]); err == nil {
					db.Expire(cmd.Args[0], seconds)
				}
			}
		}
	}

	// Move cursor back to the end for future appends
	_, err := a.file.Seek(0, 2)
	return err
}

// AppendCommand formats a command into a RESP Array and appends it to the file.
func (a *AOFManager) AppendCommand(cmd string, args []string) error {
	a.mu.Lock()
	defer a.mu.Unlock()

	return writeCmd(a.file, cmd, args...)
}

func writeCmd(file *os.File, cmd string, args ...string) error {
	var sb strings.Builder
	sb.WriteString(fmt.Sprintf("*%d\r\n", 1+len(args)))
	sb.WriteString(fmt.Sprintf("$%d\r\n%s\r\n", len(cmd), cmd))
	for _, arg := range args {
		sb.WriteString(fmt.Sprintf("$%d\r\n%s\r\n", len(arg), arg))
	}

	if _, err := file.WriteString(sb.String()); err != nil {
		return err
	}
	return file.Sync()
}

// Snapshot performs an AOF Rewrite / Compaction.
// It dumps the current database state to a temp file as commands, then atomically swaps it.
func (a *AOFManager) Snapshot(db *database.Database) error {
	a.mu.Lock()
	defer a.mu.Unlock()

	data := db.DumpMap()

	tempFile := a.filename + ".tmp"
	file, err := os.Create(tempFile)
	if err != nil {
		return err
	}

	now := time.Now().UnixMilli()

	for k, v := range data {
		// Skip expired keys
		if v.ExpiresAt > 0 && now >= v.ExpiresAt {
			continue
		}

		// Write SET command
		if err := writeCmd(file, "SET", k, v.Data.(string)); err != nil {
			file.Close()
			return err
		}

		// Write EXPIRE command if it has a TTL
		if v.ExpiresAt > 0 {
			ttlSecs := (v.ExpiresAt - now) / 1000
			if ttlSecs > 0 {
				if err := writeCmd(file, "EXPIRE", k, strconv.FormatInt(ttlSecs, 10)); err != nil {
					file.Close()
					return err
				}
			}
		}
	}
	
	file.Sync()

	// Safely swap files
	if a.file != nil {
		a.file.Close()
	}
	if err := os.Rename(tempFile, a.filename); err != nil {
		return err
	}

	// Reopen the new compacted file for appending
	a.file, err = os.OpenFile(a.filename, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0666)
	return err
}

// Close gracefully flushes and closes the AOF file.
func (a *AOFManager) Close() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.file != nil {
		a.file.Sync()
		return a.file.Close()
	}
	return nil
}
