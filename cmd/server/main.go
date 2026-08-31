package main

import (
	"flag"
	"log"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/harsh/fluxkv/internal/logger"
	"github.com/harsh/fluxkv/internal/server"
	"github.com/harsh/fluxkv/internal/stats"
)

func parseMemory(s string) int64 {
	s = strings.ToUpper(strings.TrimSpace(s))
	if s == "0" || s == "" {
		return 0
	}
	
	multiplier := int64(1)
	if strings.HasSuffix(s, "GB") {
		multiplier = 1024 * 1024 * 1024
		s = strings.TrimSuffix(s, "GB")
	} else if strings.HasSuffix(s, "G") {
		multiplier = 1024 * 1024 * 1024
		s = strings.TrimSuffix(s, "G")
	} else if strings.HasSuffix(s, "MB") {
		multiplier = 1024 * 1024
		s = strings.TrimSuffix(s, "MB")
	} else if strings.HasSuffix(s, "M") {
		multiplier = 1024 * 1024
		s = strings.TrimSuffix(s, "M")
	} else if strings.HasSuffix(s, "KB") {
		multiplier = 1024
		s = strings.TrimSuffix(s, "KB")
	} else if strings.HasSuffix(s, "K") {
		multiplier = 1024
		s = strings.TrimSuffix(s, "K")
	}

	val, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		log.Fatalf("Invalid max-memory format: %v", err)
	}
	return val * multiplier
}

func main() {
	host := flag.String("host", "0.0.0.0", "Bind address")
	port := flag.Int("port", 6379, "Port to listen on")
	appendOnly := flag.Bool("appendonly", true, "Enable AOF persistence")
	appendFilename := flag.String("appendfilename", "appendonly.aof", "AOF file name")
	dbFilename := flag.String("dbfilename", "dump.rdb", "RDB file name")
	saveInterval := flag.Duration("save", 60*time.Second, "RDB save interval (0 to disable)")
	aofCompaction := flag.Duration("aof-rewrite", 2*time.Minute, "AOF rewrite interval (0 to disable)")
	maxMemoryStr := flag.String("max-memory", "0", "Max memory limit (e.g. '1GB', '500MB', '0' for unlimited)")
	maxMemoryPolicy := flag.String("maxmemory-policy", "allkeys-random", "Eviction policy")
	maxMemorySamples := flag.Int("max-memory-samples", 5, "Number of samples for approximate LRU/LFU")
	logLevelStr := flag.String("log-level", "info", "Log level (debug, info, warn, error)")
	logFileStr := flag.String("log-file", "", "Log file (leave empty for console)")
	flag.Parse()

	cfg := server.Config{
		Host:           *host,
		Port:           *port,
		AppendOnly:     *appendOnly,
		AppendFilename: *appendFilename,
		DBFilename:     *dbFilename,
		SaveInterval:   *saveInterval,
		AOFCompaction:  *aofCompaction,
		MaxMemory:      parseMemory(*maxMemoryStr),
		MaxMemoryPolicy: *maxMemoryPolicy,
		MaxMemorySamples: *maxMemorySamples,
		LogLevel:       *logLevelStr,
		LogFile:        *logFileStr,
	}

	// Setup Logger
	level := logger.ParseLevel(cfg.LogLevel)
	out := os.Stdout
	if cfg.LogFile != "" {
		f, err := os.OpenFile(cfg.LogFile, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
		if err != nil {
			log.Fatalf("Failed to open log file %s: %v", cfg.LogFile, err)
		}
		out = f
		// Note: f is not closed explicitly here as it's meant to stay open while the server runs.
	}

	l := logger.New(out, level)
	statMgr := stats.NewManager()
	srv := server.New(cfg, l, statMgr)
	l.Infof("Starting FluxKV Server on %s:%d", cfg.Host, cfg.Port)
	
	// Handle graceful shutdown via OS signals
	c := make(chan os.Signal, 1)
	signal.Notify(c, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-c
		l.Infof("Received interrupt signal.")
		srv.Stop()
		os.Exit(0)
	}()

	if err := srv.Start(); err != nil {
		l.Fatalf("Server stopped abruptly: %v", err)
	}
}
