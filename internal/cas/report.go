package cas

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect/v2"
)

const reportTimeout = 2 * time.Second

var (
	errStatus         = errors.New("unexpected cache report status")
	errMissingHeaders = errors.New("missing compilation cache request headers")
)

func proxyID() Identity {
	var identity Identity
	machine, err := os.Hostname()
	if err != nil {
		slog.Warn("cas hostname unavailable", "err", err)
	}

	identity.Machine = machine
	identity.Repository = strings.ToLower(os.Getenv("GITHUB_REPOSITORY"))
	identity.Runner = os.Getenv("RUNNER_NAME")

	return identity
}

func (identity Identity) set(headers interface{ Set(name, value string) }) {
	headers.Set(repoHeader, identity.Repository)
	headers.Set(machineHeader, identity.Machine)
	headers.Set(runnerHeader, identity.Runner)
}

func identify(identity Identity) connect.ClientInterceptor {
	return func(next connect.ClientFunc) connect.ClientFunc {
		return func(ctx context.Context, spec connect.Spec) (connect.ClientStream, error) {
			info, ok := connect.CallInfoForClientContext(ctx)
			if !ok {
				return nil, errMissingHeaders
			}

			identity.set(info.RequestHeader())

			return next(ctx, spec)
		}
	}
}

type reporter struct {
	observations observation
	mu           sync.Mutex
	sending      sync.Mutex
	pending      Report
	identity     Identity
	target       string
	token        string
	client       *http.Client
}

func newReporter(opts ProxyOptions, client *http.Client, identity Identity) *reporter {
	out := new(reporter)
	out.identity = identity
	out.client = client
	out.target = strings.TrimRight(opts.UpstreamURL, "/") + ReportPath
	out.token = opts.BearerToken

	return out
}

func (p *reporter) read(found bool, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	switch {
	case err != nil:
		p.pending.FallbackErrors++
	case found:
		p.pending.FallbackHits++
	default:
		p.pending.FallbackMisses++
	}
}

func (p *reporter) write(err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err != nil {
		p.pending.FallbackErrors++
	} else {
		p.pending.FallbackWrites++
	}
}

func (p *reporter) submit(writer http.ResponseWriter, request *http.Request) {
	var incoming compilerReport
	decoder := json.NewDecoder(http.MaxBytesReader(writer, request.Body, maxLocalReport))
	if err := decoder.Decode(&incoming); err != nil || incoming.Hits < int64(
		len(incoming.Keys),
	) || incoming.Hits > maxSample || incoming.Misses < 0 ||
		incoming.Misses > maxSample {
		http.Error(writer, "invalid compiler counts", http.StatusBadRequest)

		return
	}

	p.sending.Lock()
	defer p.sending.Unlock()
	p.mu.Lock()
	delta := p.observations.classify(incoming)
	p.pending.LocalHits += delta.LocalHits
	p.pending.RemoteHits += delta.RemoteHits
	p.pending.FallbackReplays += delta.FallbackReplays
	p.pending.UnknownHits += delta.UnknownHits
	p.pending.CompilerHits += delta.CompilerHits
	p.pending.CompilerMisses += delta.CompilerMisses
	sample := p.pending
	p.mu.Unlock()
	if err := p.send(request.Context(), sample); err != nil {
		slog.WarnContext(request.Context(), "cas report failed", "err", err)
		http.Error(writer, "broker unavailable", http.StatusBadGateway)

		return
	}

	p.mu.Lock()
	p.pending.LocalHits -= sample.LocalHits
	p.pending.RemoteHits -= sample.RemoteHits
	p.pending.FallbackReplays -= sample.FallbackReplays
	p.pending.UnknownHits -= sample.UnknownHits
	p.pending.CompilerHits -= sample.CompilerHits
	p.pending.CompilerMisses -= sample.CompilerMisses
	p.pending.FallbackHits -= sample.FallbackHits
	p.pending.FallbackMisses -= sample.FallbackMisses
	p.pending.FallbackErrors -= sample.FallbackErrors
	p.pending.FallbackWrites -= sample.FallbackWrites
	p.mu.Unlock()
	writer.WriteHeader(http.StatusNoContent)
}

func (p *reporter) send(parent context.Context, sample Report) error {
	ctx, cancel := context.WithTimeout(parent, reportTimeout)
	defer cancel()
	data, err := json.Marshal(sample)
	if err != nil {
		return fmt.Errorf("encode compiler totals: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.target, bytes.NewReader(data))
	if err != nil {
		return fmt.Errorf("create compiler report request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")
	if p.token != "" {
		req.Header.Set("Authorization", "Bearer "+p.token)
	}

	p.identity.set(req.Header)
	resp, err := p.client.Do(req)
	if err != nil {
		return fmt.Errorf("send compiler totals: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		slog.WarnContext(ctx, "cas report rejected", "status", resp.StatusCode)

		return fmt.Errorf("%w: %d", errStatus, resp.StatusCode)
	}

	return nil
}
