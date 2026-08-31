package server

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/harsh/fluxkv/internal/command"
	"github.com/harsh/fluxkv/internal/database"
	"github.com/harsh/fluxkv/internal/eviction"
	"github.com/harsh/fluxkv/internal/logger"
	"github.com/harsh/fluxkv/internal/persistence"
	"github.com/harsh/fluxkv/internal/protocol"
	"github.com/harsh/fluxkv/internal/stats"
)

// Config holds the server configuration
type Config struct {
	Host           string
	Port           int
	AppendOnly     bool
	AppendFilename string
	DBFilename     string
	SaveInterval   time.Duration
	AOFCompaction  time.Duration
	MaxMemory      int64 // Configurable max memory limit in bytes
	MaxMemoryPolicy string
	MaxMemorySamples int
	LogLevel       string
	LogFile        string
}

// Server represents the TCP server
type Server struct {
	Config    Config
	db        *database.Database
	persister persistence.Manager
	logger    *logger.Logger
	stats     *stats.Manager

	listener    net.Listener
	quit        chan struct{}
	wg          sync.WaitGroup
	activeConns atomic.Int32
}

// New creates a new Server instance
func New(cfg Config, l *logger.Logger, statMgr *stats.Manager) *Server {
	policy := eviction.Policy(cfg.MaxMemoryPolicy)
	if policy == "" {
		policy = eviction.PolicyAllKeysRandom // Default fallback
	}

	db := database.New(cfg.MaxMemory, policy, cfg.MaxMemorySamples, l, statMgr)
	var persister persistence.Manager = &persistence.NoopManager{}
	
	if cfg.AppendOnly {
		aof, err := persistence.NewAOFManager(cfg.AppendFilename, l, statMgr)
		if err != nil {
			l.Fatalf("Failed to initialize AOF: %v", err)
		}
		
		if err := aof.Load(db); err != nil {
			l.Warnf("Warning: Failed to load AOF log: %v", err)
		} else {
			l.Infof("AOF log replayed successfully")
		}
		
		if cfg.AOFCompaction > 0 {
			go func() {
				ticker := time.NewTicker(cfg.AOFCompaction)
				for range ticker.C {
					l.Infof("Starting AOF compaction...")
					if err := aof.Snapshot(db); err != nil {
						l.Errorf("AOF compaction failed: %v", err)
					} else {
						l.Infof("AOF compaction successful")
					}
				}
			}()
		}
		persister = aof
	} else if cfg.SaveInterval > 0 {
		rdb := persistence.NewRDBManager(cfg.DBFilename, cfg.SaveInterval, l, statMgr)
		if err := rdb.Load(db); err != nil {
			l.Warnf("Warning: Failed to load RDB snapshot: %v", err)
		} else {
			l.Infof("RDB snapshot loaded successfully")
		}
		rdb.Start(db)
		persister = rdb
	}

	return &Server{
		Config:    cfg,
		db:        db,
		persister: persister,
		logger:    l,
		stats:     statMgr,
		quit:      make(chan struct{}),
	}
}

// Start starts the TCP server and blocks until stopped
func (s *Server) Start() error {
	addr := fmt.Sprintf("%s:%d", s.Config.Host, s.Config.Port)
	var err error
	s.listener, err = net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("failed to bind on %s: %w", addr, err)
	}

	s.logger.Infof("Server started on %s", addr)

	// Load RDB
	if err := s.persister.Load(s.db); err != nil {
		s.logger.Warnf("Failed to load persistence: %v", err)
	} else {
		s.logger.Infof("Database loaded from persistence")
	}

	for {
		conn, err := s.listener.Accept()
		if err != nil {
			select {
			case <-s.quit:
				return nil // Graceful shutdown requested
			default:
				s.logger.Errorf("Failed to accept connection: %v", err)
				continue
			}
		}

		s.logger.Infof("Accepted connection from %s", conn.RemoteAddr().String())
		s.wg.Add(1)
		go s.handleConnection(conn)
	}
}

// Stop gracefully shuts down the server, waits for clients, and closes persistence
func (s *Server) Stop() {
	close(s.quit)
	if s.listener != nil {
		s.listener.Close()
	}
	s.logger.Infof("Waiting for active connections to close...")
	s.wg.Wait()
	
	if err := s.persister.Close(); err != nil {
		s.logger.Errorf("Error closing persister: %v", err)
	}
	s.logger.Infof("Server stopped.")
}

func (s *Server) handleConnection(conn net.Conn) {
	defer s.wg.Done()
	defer s.activeConns.Add(-1)
	defer conn.Close()

	s.activeConns.Add(1)
	if s.stats != nil {
		s.stats.ConnectedClients.Add(1)
		s.stats.TotalConnections.Add(1)
	}
	clientAddr := conn.RemoteAddr().String()

	s.logger.Infof("Client connected: %s. Active connections: %d", clientAddr, s.activeConns.Load())

	defer func() {
		if s.stats != nil {
			s.stats.ConnectedClients.Add(-1)
		}
		s.logger.Infof("Client disconnected: %s. Active connections: %d", clientAddr, s.activeConns.Load())
	}()

	reader := bufio.NewReader(conn)
	client := command.NewClient() // Per-connection state
	
	for {
		cmd, err := protocol.ParseCommand(reader)
		if err != nil {
			if err == io.EOF {
				return // Client disconnected
			}
			if err.Error() == "empty command" {
				continue
			}
			s.logger.Errorf("Protocol error from %s: %v", clientAddr, err)
			return // Malformed command, drop connection
		}

		// Command logging (Part 5)
		if len(cmd.Args) > 0 {
			s.logger.Debugf("command=%s key=%s", cmd.Name, cmd.Args[0])
		} else {
			s.logger.Debugf("command=%s", cmd.Name)
		}

		// Process command and get response
		response := command.Handle(client, cmd, s.db, s.persister, s.stats)
		if _, err := conn.Write([]byte(response)); err != nil {
			s.logger.Errorf("Failed to write to client %s: %v", clientAddr, err)
			return
		}
	}
}
