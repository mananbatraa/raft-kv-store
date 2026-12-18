// Command kvnode runs one replica of the raft-kv-store cluster. It serves the
// client API (/v1/...), Raft RPCs (/raft/...) and Prometheus metrics
// (/metrics) on a single HTTP listener.
//
// Configuration comes from KV_* environment variables; flags override them.
// See README.md for the full list.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/mananbatraa/raft-kv-store/internal/config"
	"github.com/mananbatraa/raft-kv-store/internal/metrics"
	"github.com/mananbatraa/raft-kv-store/kv"
	"github.com/mananbatraa/raft-kv-store/raft"
	"github.com/mananbatraa/raft-kv-store/server"
	"github.com/mananbatraa/raft-kv-store/transport/httpraft"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "kvnode:", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.FromEnv(nil)
	if err != nil {
		return err
	}
	var peers string
	flag.StringVar(&cfg.ID, "id", cfg.ID, "node ID (KV_ID)")
	flag.StringVar(&peers, "peers", "", "cluster members as id=url,... (KV_PEERS)")
	flag.StringVar(&cfg.Listen, "listen", cfg.Listen, "HTTP listen address (KV_LISTEN)")
	flag.StringVar(&cfg.DataDir, "data-dir", cfg.DataDir, "directory for Raft state and snapshots (KV_DATA_DIR)")
	flag.BoolVar(&cfg.Join, "join", cfg.Join, "start with no configuration and wait to be added via POST /v1/members (KV_JOIN)")
	flag.StringVar(&cfg.LogLevel, "log-level", cfg.LogLevel, "debug, info, warn or error (KV_LOG_LEVEL)")
	flag.Parse()
	if peers != "" {
		if cfg.Peers, err = config.ParsePeers(peers); err != nil {
			return fmt.Errorf("-peers: %w", err)
		}
	}
	if err := cfg.Validate(); err != nil {
		return err
	}

	logger := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: parseLevel(cfg.LogLevel)}))
	storage, err := raft.NewFileStorage(cfg.DataDir)
	if err != nil {
		return err
	}
	defer storage.Close() // runs after srv.Stop below
	m := metrics.New()
	srv, err := kv.NewServer(kv.Config{
		Raft: raft.Config{
			ID:                cfg.ID,
			Peers:             cfg.PeerIDs(),
			Join:              cfg.Join,
			Transport:         m.Transport(httpraft.NewTransport(cfg.Peers)),
			Storage:           m.Storage(storage),
			ElectionTimeout:   cfg.ElectionTimeout,
			HeartbeatInterval: cfg.HeartbeatInterval,
			RPCTimeout:        cfg.RPCTimeout,
			SnapshotChunkSize: cfg.SnapshotChunkSize,
			Logger:            logger,
		},
		MaxRaftState: cfg.MaxRaftState,
		WatchHistory: cfg.WatchHistory,
		MaxWatchers:  cfg.MaxWatchers,
		Logger:       logger,
	})
	if err != nil {
		return err
	}
	defer srv.Stop()
	m.SetSource(srv)

	api := server.New(srv, srv.Node(), server.Options{
		Peers: cfg.Peers, Membership: srv.Node(), DefaultReadMode: cfg.ReadMode,
		RequestTimeout: cfg.RequestTimeout, Logger: logger,
		Observer: m, Metrics: m.Handler(),
	})
	// Cancelled at shutdown so that open watch streams end (clients resume
	// on another node) instead of holding Shutdown for its full timeout.
	baseCtx, cancelStreams := context.WithCancel(context.Background())
	defer cancelStreams()
	httpSrv := &http.Server{
		Addr:              cfg.Listen,
		Handler:           api,
		ReadHeaderTimeout: 5 * time.Second,
		BaseContext:       func(net.Listener) context.Context { return baseCtx },
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	errCh := make(chan error, 1)
	go func() {
		logger.Info("kvnode listening", "id", cfg.ID, "addr", cfg.Listen, "peers", cfg.PeerIDs(), "data_dir", cfg.DataDir)
		errCh <- httpSrv.ListenAndServe()
	}()
	select {
	case err := <-errCh:
		if !errors.Is(err, http.ErrServerClosed) {
			return err
		}
	case <-ctx.Done():
		logger.Info("shutting down")
		handOffLeadership(srv.Node(), 2*cfg.ElectionTimeout, logger)
	}
	cancelStreams()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return httpSrv.Shutdown(shutdownCtx)
}

// handOffLeadership moves leadership to another voter before a leader
// exits, so clients see one round trip of unavailability instead of an
// election timeout. The HTTP listener is still serving while it runs, which
// the new leader's first heartbeat needs.
func handOffLeadership(node *raft.Node, timeout time.Duration, logger *slog.Logger) {
	if _, isLeader := node.State(); !isLeader {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	if err := node.TransferLeadership(ctx, ""); err != nil {
		logger.Warn("leadership hand-off before shutdown failed", "err", err)
		return
	}
	logger.Info("handed off leadership before shutdown", "leader", node.LeaderID())
}

func parseLevel(s string) slog.Level {
	switch strings.ToLower(s) {
	case "debug":
		return slog.LevelDebug
	case "warn":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}
