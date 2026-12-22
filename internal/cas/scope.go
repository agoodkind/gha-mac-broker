package cas

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
)

const maxScopes = 128

var errScopeLimit = errors.New("compilation cache proxy repository limit reached")

// Each local repository uses a separate socket. Concurrent builds can share
// the proxy without changing another build's repository.
type scopePool struct {
	files  *artifactReader
	mu     sync.Mutex
	opts   ProxyOptions
	active map[string]*http.Server
	dir    string
}

func (p *Proxy) scope(writer http.ResponseWriter, request *http.Request) {
	repo := strings.ToLower(request.Header.Get(repoHeader))
	if !repositoryPattern.MatchString(repo) || p.identity.Repository != "" ||
		p.scopes.opts.SocketPath == "" {
		http.Error(writer, "invalid repository scope", http.StatusBadRequest)

		return
	}

	identity := p.identity
	identity.Repository = repo
	socket, err := p.scopes.open(context.WithoutCancel(request.Context()), identity)
	if err != nil {
		slog.WarnContext(request.Context(), "cas repository socket failed", "err", err)
		http.Error(writer, "repository socket unavailable", http.StatusServiceUnavailable)

		return
	}

	_, _ = writer.Write([]byte(socket))
}

func (pool *scopePool) open(ctx context.Context, identity Identity) (string, error) {
	pool.mu.Lock()
	defer pool.mu.Unlock()
	if ctx.Err() != nil {
		return "", fmt.Errorf("open cache socket: %w", ctx.Err())
	}

	if pool.active == nil {
		dir, err := os.MkdirTemp(filepath.Dir(pool.opts.SocketPath), "cas-")
		if err != nil {
			return "", fmt.Errorf("create socket directory: %w", err)
		}

		pool.dir = dir
		pool.active = make(map[string]*http.Server)
	}

	socket := filepath.Join(pool.dir, hex.EncodeToString(HashKey([]byte(identity.Repository))[:8]))
	if pool.active[socket] != nil {
		return socket, nil
	}

	if len(pool.active) >= maxScopes {
		return "", errScopeLimit
	}

	child, err := newClientProxy(pool.opts, identity)
	if err != nil {
		return "", err
	}

	listener, err := listenUnixSocket(ctx, socket)
	if err != nil {
		return "", err
	}

	child.files = pool.files
	srv := newProxyHTTPServer(ctx, child)
	pool.active[socket] = srv
	go func() {
		defer func() {
			if failure := recover(); failure != nil {
				slog.Error("cas listener panic", "err", failure)
			}
		}()
		if err := srv.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("cas repository socket stopped", "err", err)
		}
	}()

	return socket, nil
}

func (pool *scopePool) close() {
	pool.mu.Lock()
	defer pool.mu.Unlock()

	for _, srv := range pool.active {
		if err := srv.Close(); err != nil {
			slog.Warn("cas repository socket close failed", "err", err)
		}
	}

	if pool.dir != "" {
		if err := os.Remove(pool.dir); err != nil {
			slog.Warn("cas socket directory cleanup failed", "err", err)
		}
	}
}
