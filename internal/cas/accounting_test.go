package cas

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"goodkind.io/gha-mac-broker/internal/casproto"
	"goodkind.io/gha-mac-broker/internal/kvproto"
)

func TestQuotaChargesFirstWriterAcrossRestart(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	open := func() *Store {
		t.Helper()
		store, err := NewStore(dir)
		if err != nil {
			t.Fatal(err)
		}

		if err := store.ConfigureStorage(
			100,
			time.Minute,
			map[string]int64{"owner/first": 4},
		); err != nil {
			t.Fatal(err)
		}

		return store
	}
	store := open()
	payload := []byte("data")
	first := &upload{repo: "owner/first"}
	id, err := store.saveBlob(first, payload)
	if err != nil {
		t.Fatal(err)
	}

	store = open()
	other := &upload{repo: "owner/other"}
	if _, err := store.saveBlob(other, payload); err != nil || !other.duplicate {
		t.Fatalf("duplicate: %+v %v", other, err)
	}

	if _, err := store.saveBlob(first, []byte("new")); !errors.Is(err, errQuota) {
		t.Fatalf("expected quota refusal: %v", err)
	}

	if data, found, err := store.LoadBlob(id); err != nil || !found || !bytes.Equal(data, payload) {
		t.Fatalf("read at limit: %q %v", data, err)
	}

	usage := store.Metrics(t.Context()).Storage
	charged := usage.Repositories[first.repo]
	if charged.Bytes != 4 || charged.Remaining == nil || *charged.Remaining != 0 ||
		usage.Repositories[other.repo].Bytes != 0 ||
		usage.Total.Entries != 1 ||
		*usage.Total.Remaining != 96 ||
		usage.ByKind["blobs"].Bytes != 4 ||
		usage.DiskFree == nil {
		t.Fatalf("quota snapshot: %+v", usage)
	}

	if _, err := store.Prune(t.Context(), 3); err != nil {
		t.Fatal(err)
	}

	stats := store.Metrics(t.Context()).Storage
	if stats.Cleanup.EvictedOutputs != 1 || stats.Cleanup.ReclaimedBytes != 4 ||
		stats.Cleanup.LastEviction == nil ||
		stats.Total.Bytes != 0 {
		t.Fatalf("prune snapshot: %+v", stats)
	}

	if _, err := store.saveBlob(first, []byte("new")); err != nil {
		t.Fatal(err)
	}

	if err := os.Remove(store.tmpDir); err != nil {
		t.Fatal(err)
	}

	if _, err := store.Prune(t.Context(), 3); err == nil ||
		store.Metrics(t.Context()).Storage.Cleanup.Failures != 1 {
		t.Fatal("cleanup failure missing")
	}
}

func TestConcurrentRepositoryQuota(t *testing.T) {
	t.Parallel()
	store, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	if err := store.ConfigureStorage(1024, time.Minute, map[string]int64{"a/b": 4}); err != nil {
		t.Fatal(err)
	}

	handler := NewHandler(store)
	ctx := context.WithValue(t.Context(), identityKey{}, Identity{Repository: "a/b"})
	var group sync.WaitGroup

	for index := range 16 {
		group.Go(func() {
			data := []byte{byte(index % 8)}
			req := &casproto.CASSaveRequest{
				Data: &casproto.CASBlob{
					Blob: &casproto.CASBytes{Contents: &casproto.CASBytes_Data{Data: data}},
				},
			}
			if _, err := handler.Save(ctx, req); err != nil {
				t.Error(err)
			}

			_ = store.Metrics(ctx)
		})
	}

	group.Wait()
	stats := store.Metrics(ctx)
	if stats.Storage.Total.Bytes != 4 || stats.Blobs.Duplicates != 4 ||
		stats.Blobs.QuotaRejected != 8 ||
		stats.Blobs.DuplicateBytes != 4 {
		t.Fatalf("unexpected counts: %+v", stats)
	}
}

func TestCompilerAndFallbackReports(t *testing.T) {
	t.Parallel()
	store, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	broker := httptest.NewServer(NewHTTPHandler(store))
	defer broker.Close()
	proxy, err := newClientProxy(
		ProxyOptions{UpstreamURL: broker.URL, FallbackDir: t.TempDir()},
		Identity{Machine: "laptop", Repository: "a/b"},
	)
	if err != nil {
		t.Fatal(err)
	}

	remote := make([]byte, keyLength)
	fallback := bytes.Clone(remote)
	fallback[1] = 1
	local := bytes.Clone(remote)
	local[1] = 2
	value := &kvproto.Value{Entries: map[string][]byte{"object": {1}}}
	if err := store.PutValue(remote, value); err != nil {
		t.Fatal(err)
	}

	if err := proxy.fallback.PutValue(fallback, value); err != nil {
		t.Fatal(err)
	}

	server := newProxyHTTPServer(t.Context(), proxy)
	start := httptest.NewRecorder()
	server.Handler.ServeHTTP(start, httptest.NewRequest(http.MethodPost, "/cas/observe", nil))

	for _, key := range [][]byte{remote, fallback} {
		result, err := proxy.GetValue(t.Context(), &kvproto.GetValueRequest{Key: key})
		if err != nil || result.GetOutcome() != kvproto.GetValueResponse_SUCCESS {
			t.Fatal("lookup failed")
		}
	}

	sample := compilerReport{Hits: 3, Misses: 1, Session: start.Body.String()}

	for _, key := range [][]byte{local, remote, fallback} {
		sample.Keys = append(sample.Keys, "0~"+base64.URLEncoding.EncodeToString(key[1:]))
	}

	data, err := json.Marshal(sample)
	if err != nil {
		t.Fatal(err)
	}

	rec := httptest.NewRecorder()
	server.Handler.ServeHTTP(
		rec,
		httptest.NewRequest(http.MethodPost, ReportPath, bytes.NewReader(data)),
	)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("submit: %s", rec.Body.String())
	}

	clients := store.Metrics(t.Context()).Clients
	if len(clients) != 1 {
		t.Fatalf("clients: %+v", clients)
	}

	got := clients[0]
	if got.LocalHits != 1 || got.RemoteHits != 1 || got.FallbackHits != 1 ||
		got.FallbackReplays != 1 ||
		got.UnknownHits != 0 ||
		got.CompilerHitRate == nil ||
		*got.CompilerHitRate != 0.75 ||
		got.Repository != "a/b" ||
		got.Machine != "laptop" ||
		got.LastActivity.IsZero() {
		t.Fatalf("reported results: %+v", got)
	}

	bad := httptest.NewRecorder()
	server.Handler.ServeHTTP(
		bad,
		httptest.NewRequest(http.MethodPost, ReportPath, strings.NewReader(`{"compiler_hits":-1}`)),
	)
	if bad.Code != http.StatusBadRequest {
		t.Fatal("accepted negative counts")
	}
}
