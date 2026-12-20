package server

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"goodkind.io/gha-mac-broker/internal/cas"
	"goodkind.io/gha-mac-broker/internal/casproto"
	"goodkind.io/gha-mac-broker/internal/casproto/casprotoconnect"
	"goodkind.io/gha-mac-broker/internal/config"
	"goodkind.io/gha-mac-broker/internal/kvproto"
	"goodkind.io/gha-mac-broker/internal/kvproto/kvprotoconnect"
	"google.golang.org/protobuf/proto"
)

const metricsPath = "/cas/metrics"

func TestCASMetrics(t *testing.T) {
	t.Parallel()
	cfg := &config.Config{}
	cfg.CAS.Dir = t.TempDir()
	srv := New(nil, cfg, testCapacityToken, nil, nil, nil, nil)
	lan := srv.cacheAccess()
	cacheRequest(t, srv, kvprotoconnect.KeyValueDBGetValueProcedure, &kvproto.GetValueRequest{})
	if got := readMetrics(t, srv); got.Actions.HitRate != nil || got.Since.IsZero() {
		t.Fatalf("initial metrics: %+v", got)
	}

	lookup := &kvproto.GetValueRequest{Key: []byte("compile")}
	cacheRequest(t, srv, kvprotoconnect.KeyValueDBGetValueProcedure, lookup)
	payload := []byte("object code")
	blob := &casproto.CASBytes{Contents: &casproto.CASBytes_Data{Data: payload}}
	save := &casproto.CASSaveRequest{Data: &casproto.CASBlob{Blob: blob}}
	// Repeating an upload must not count as a lookup.
	cacheRequest(t, lan, casprotoconnect.CASDBServiceSaveProcedure, save)
	cacheRequest(t, lan, casprotoconnect.CASDBServiceSaveProcedure, save)
	id := &casproto.CASDataID{Id: cas.HashBlob(payload)}
	put := &kvproto.PutValueRequest{
		Key:   lookup.GetKey(),
		Value: &kvproto.Value{Entries: map[string][]byte{"output": id.GetId()}},
	}
	cacheRequest(t, lan, kvprotoconnect.KeyValueDBPutValueProcedure, put)
	cacheRequest(t, lan, kvprotoconnect.KeyValueDBGetValueProcedure, lookup)
	// An empty key produces a store error inside a successful RPC response.
	invalid := &kvproto.PutValueRequest{Value: put.GetValue()}
	cacheRequest(t, lan, kvprotoconnect.KeyValueDBPutValueProcedure, invalid)
	cacheRequest(
		t,
		srv,
		casprotoconnect.CASDBServiceLoadProcedure,
		&casproto.CASLoadRequest{CasId: id},
	)
	missing := &casproto.CASDataID{Id: cas.HashBlob([]byte("missing"))}
	cacheRequest(
		t,
		lan,
		casprotoconnect.CASDBServiceGetProcedure,
		&casproto.CASGetRequest{CasId: missing},
	)

	got := readMetrics(t, srv)
	valueSize := int64(proto.Size(put.GetValue()))
	if got.Actions.Hits != 1 || got.Actions.Misses != 1 || got.Actions.Writes != 1 ||
		got.Actions.WriteErrors != 1 || got.Actions.WrittenBytes != valueSize ||
		got.Actions.HitRate == nil || *got.Actions.HitRate != 0.5 {
		t.Fatalf("action metrics: %+v", got.Actions)
	}

	size := int64(len(payload))
	if got.Blobs.Writes != 2 || got.Blobs.WrittenBytes != 2*size || got.Blobs.ReadBytes != size ||
		got.Blobs.Hits != 1 || got.Blobs.HitRate == nil || *got.Blobs.HitRate != 1 {
		t.Fatalf("blob metrics: %+v", got.Blobs)
	}

	if got.Objects.Misses != 1 || got.Objects.HitRate == nil || *got.Objects.HitRate != 0 {
		t.Fatalf("object metrics: %+v", got.Objects)
	}
}

func TestCASMetricsAccess(t *testing.T) {
	t.Parallel()
	cfg := &config.Config{}
	cfg.CAS.Dir = t.TempDir()
	srv := New(nil, cfg, testCapacityToken, nil, nil, nil, nil)
	auth := "Bearer " + string(testCapacityToken)

	for _, tc := range []struct {
		handler       http.Handler
		method        string
		authorization string
		want          int
	}{
		{srv, http.MethodGet, "", http.StatusUnauthorized},
		{srv, http.MethodGet, "Bearer invalid", http.StatusUnauthorized},
		{srv, http.MethodPost, auth, http.StatusMethodNotAllowed},
		{srv.cacheAccess(), http.MethodGet, auth, http.StatusNotFound},
		{
			New(nil, nil, testCapacityToken, nil, nil, nil, nil),
			http.MethodGet,
			auth,
			http.StatusNotFound,
		},
	} {
		req := httptest.NewRequest(tc.method, metricsPath, nil)
		req.Header.Set("Authorization", tc.authorization)
		rec := httptest.NewRecorder()
		tc.handler.ServeHTTP(rec, req)
		if rec.Code != tc.want {
			t.Errorf("%s: got %d, want %d", tc.method, rec.Code, tc.want)
		}
	}
}

func readMetrics(t *testing.T, srv http.Handler) cas.Metrics {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, metricsPath, nil)
	req.Header.Set("Authorization", "Bearer "+string(testCapacityToken))
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("metrics response: %d %v", rec.Code, rec.Header())
	}

	var result cas.Metrics
	if err := json.Unmarshal(rec.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}

	return result
}

func cacheRequest(t *testing.T, handler http.Handler, path string, message proto.Message) {
	t.Helper()
	body, err := proto.Marshal(message)
	if err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/proto")
	req.Header.Set("Connect-Protocol-Version", "1")
	req.Header.Set("Authorization", "Bearer "+string(testCapacityToken))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("%s: %d %s", path, rec.Code, rec.Body.String())
	}
}
