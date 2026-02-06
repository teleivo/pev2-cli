// Package watch provides a file watcher that serves PostgreSQL execution plans via pev2.
package watch

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// Config configures a Watcher.
type Config struct {
	PlanFile  string    // Plan file to watch (JSON or text format)
	QueryFile string    // Optional SQL query file
	Port      string    // HTTP server port (use "0" for a random available port)
	Debug     bool      // Enable debug logging
	Stdout    io.Writer // Output for status messages
	Stderr    io.Writer // Output for error logging
}

// Watcher watches plan files for changes and serves them via pev2.
// It provides an SSE endpoint that notifies connected browsers when files change.
type Watcher struct {
	planFile  string
	queryFile string
	// initialMod/Size prevent a change event on first page load
	initialMod  time.Time
	initialSize int64
	stdout      io.Writer
	logger      *slog.Logger
	server      *http.Server
	shutdown    chan struct{}
	clients     sync.WaitGroup
}

// index.html contains the pev2 visualization component.
// pev2 is licensed under the PostgreSQL License. See LICENSE file.
//
//go:embed index.html
var indexHTML []byte

// New creates a Watcher that serves the given plan file via pev2.
func New(cfg Config) (*Watcher, error) {
	stat, err := os.Stat(cfg.PlanFile)
	if err != nil {
		return nil, fmt.Errorf("file error: %v", err)
	}
	addr, err := netip.ParseAddrPort("127.0.0.1:" + cfg.Port)
	if err != nil {
		return nil, fmt.Errorf("invalid port %q, must be in range 1-65535", cfg.Port)
	}

	handler := http.NewServeMux()
	server := http.Server{
		Addr:        addr.String(),
		Handler:     handler,
		ReadTimeout: 3 * time.Second,
		IdleTimeout: 120 * time.Second,
	}
	level := slog.LevelInfo
	if cfg.Debug {
		level = slog.LevelDebug
	}
	logger := slog.New(slog.NewTextHandler(cfg.Stderr, &slog.HandlerOptions{Level: level}))
	wa := &Watcher{
		planFile:    cfg.PlanFile,
		queryFile:   cfg.QueryFile,
		initialMod:  stat.ModTime(),
		initialSize: stat.Size(),
		stdout:      cfg.Stdout,
		logger:      logger,
		server:      &server,
		shutdown:    make(chan struct{}),
	}
	handler.HandleFunc("GET /", wa.handleIndex)
	handler.HandleFunc("GET /events", wa.handleEvents)
	handler.HandleFunc("GET /plan", wa.handlePlan)
	return wa, nil
}

// Watch starts the HTTP server and blocks until the context is cancelled.
func (wa *Watcher) Watch(ctx context.Context) error {
	ln, err := net.Listen("tcp", wa.server.Addr)
	if err != nil {
		return err
	}

	_, _ = fmt.Fprintf(wa.stdout, "watching on http://%s\n", ln.Addr())

	go func() {
		<-ctx.Done()
		close(wa.shutdown)
		wa.logger.Debug("shutting down, notifying clients")
		wa.clients.Wait() // no timeout: localhost flushes complete nearly instantly
		ctxTimeout, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		defer cancel()
		if err := wa.server.Shutdown(ctxTimeout); err != nil && !errors.Is(err, context.Canceled) {
			wa.logger.Error("failed to shutdown", "err", err)
		}
	}()

	if err := wa.server.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func (wa *Watcher) handleIndex(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/html")
	_, err := w.Write(indexHTML)
	if err != nil {
		wa.logger.Error("failed to write index.html", "err", err)
	}
}

func (wa *Watcher) handleEvents(w http.ResponseWriter, r *http.Request) {
	wa.clients.Add(1)
	defer wa.clients.Done()

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}

	wa.logger.Debug("client connected")

	keepAliveTicker := time.NewTicker(15 * time.Second)
	defer keepAliveTicker.Stop()
	pollTicker := time.NewTicker(500 * time.Millisecond)
	defer pollTicker.Stop()

	lastMod := wa.initialMod
	lastSize := wa.initialSize

	for {
		select {
		case <-r.Context().Done():
			wa.logger.Debug("client disconnected")
			return
		case <-wa.shutdown:
			_, _ = fmt.Fprint(w, "event: close\ndata: shutdown\n\n")
			flusher.Flush()
			wa.logger.Debug("closing connection to client")
			return
		case <-keepAliveTicker.C:
			_, _ = w.Write([]byte(": keep-alive\n"))
			wa.logger.Debug("sent keep-alive")
			flusher.Flush()
		case <-pollTicker.C:
			mod, size, changed := wa.checkFileChanged(lastMod, lastSize)
			if changed {
				wa.logger.Debug("change detected", "modtime", mod, "size", size)
				_, _ = fmt.Fprintf(w, "data: %s\nretry: 5000\n\n", mod)
				flusher.Flush()
			}
			lastMod = mod
			lastSize = size
		}
	}
}

func (wa *Watcher) checkFileChanged(lastMod time.Time, lastSize int64) (time.Time, int64, bool) {
	stat, err := os.Stat(wa.planFile)
	if err != nil {
		wa.logger.Error("stat failed", "file", wa.planFile, "err", err)
		return lastMod, lastSize, false
	}
	planChanged := !stat.ModTime().Equal(lastMod) || stat.Size() != lastSize
	newMod := stat.ModTime()
	newSize := stat.Size()

	// Also check query file if specified
	if wa.queryFile != "" {
		queryStat, err := os.Stat(wa.queryFile)
		if err != nil {
			wa.logger.Error("stat failed", "file", wa.queryFile, "err", err)
		} else if !queryStat.ModTime().Equal(lastMod) {
			return queryStat.ModTime(), queryStat.Size(), true
		}
	}

	return newMod, newSize, planChanged
}

type planResponse struct {
	Name  string `json:"name"`
	Plan  string `json:"plan"`
	Query string `json:"query"`
}

func (wa *Watcher) handlePlan(w http.ResponseWriter, _ *http.Request) {
	plan, err := os.ReadFile(wa.planFile)
	if err != nil {
		wa.logger.Error("failed to read plan file", "err", err)
		http.Error(w, "failed to read plan file", http.StatusInternalServerError)
		return
	}

	var query []byte
	if wa.queryFile != "" {
		query, err = os.ReadFile(wa.queryFile)
		if err != nil {
			wa.logger.Error("failed to read query file", "err", err)
			// Continue without query
		}
	}

	resp := planResponse{
		Name:  filepath.Base(wa.planFile),
		Plan:  string(plan),
		Query: string(query),
	}

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(resp); err != nil {
		wa.logger.Error("failed to encode plan response", "err", err)
	}
}
