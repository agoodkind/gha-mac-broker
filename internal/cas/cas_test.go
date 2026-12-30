package cas

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"goodkind.io/gha-mac-broker/internal/casproto"
	"goodkind.io/gha-mac-broker/internal/casproto/casprotoconnect"
	"goodkind.io/gha-mac-broker/internal/kvproto"
	"goodkind.io/gha-mac-broker/internal/kvproto/kvprotoconnect"
)

func TestStoreRoundTripAndCrossCompat(t *testing.T) {
	t.Parallel()
	store, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	blobPayload := []byte("compiled swift object bytes")
	blobID, err := store.SaveBlob(blobPayload)
	if err != nil {
		t.Fatalf("SaveBlob: %v", err)
	}

	gotBlob, ok, err := store.LoadBlob(blobID)
	if err != nil || !ok || !bytes.Equal(gotBlob, blobPayload) {
		t.Fatalf("LoadBlob = (%q, %v, %v), want %q", gotBlob, ok, err, blobPayload)
	}

	// Wire-compatible GetObject should also serve a blob saved via SaveBlob.
	asObj, ok, err := store.GetObject(blobID)
	if err != nil || !ok || !bytes.Equal(asObj.GetBlob().GetData(), blobPayload) {
		t.Fatalf("GetObject(blobID) = (%v, %v, %v)", asObj, ok, err)
	}

	objPayload := []byte("cas object payload")
	objID, err := store.PutObject(objPayload, [][]byte{blobID})
	if err != nil {
		t.Fatalf("PutObject: %v", err)
	}

	gotObj, ok, err := store.GetObject(objID)
	if err != nil || !ok {
		t.Fatalf("GetObject = (%v, %v, %v)", gotObj, ok, err)
	}

	if !bytes.Equal(gotObj.GetBlob().GetData(), objPayload) {
		t.Fatalf("GetObject blob = %q, want %q", gotObj.GetBlob().GetData(), objPayload)
	}

	if len(gotObj.GetReferences()) != 1 || !bytes.Equal(gotObj.GetReferences()[0].GetId(), blobID) {
		t.Fatalf("GetObject refs = %v, want [%x]", gotObj.GetReferences(), blobID)
	}

	// Wire-compatible LoadBlob should also serve an object stored via PutObject.
	asBlob, ok, err := store.LoadBlob(objID)
	if err != nil || !ok || !bytes.Equal(asBlob, objPayload) {
		t.Fatalf("LoadBlob(objID) = (%q, %v, %v)", asBlob, ok, err)
	}

	// KV lenient mode keeps first written value.
	key := []byte("action-key-1")
	firstVal := &kvproto.Value{Entries: map[string][]byte{"out": blobID}}
	secondVal := &kvproto.Value{Entries: map[string][]byte{"out": objID}}
	if err := store.PutValue(key, firstVal); err != nil {
		t.Fatalf("PutValue first: %v", err)
	}

	if err := store.PutValue(key, secondVal); err != nil {
		t.Fatalf("PutValue second: %v", err)
	}

	gotVal, ok, err := store.GetValue(key)
	if err != nil || !ok || !bytes.Equal(gotVal.GetEntries()["out"], blobID) {
		t.Fatalf("GetValue = (%v, %v, %v), want first value", gotVal, ok, err)
	}
}

func TestStoreConcurrentAccess(t *testing.T) {
	t.Parallel()
	store, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	const workers = 16
	const iterations = 25
	var wg sync.WaitGroup
	errCh := make(chan error, workers*iterations)

	for worker := range workers {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()

			for i := range iterations {
				payload := []byte(fmt.Sprintf("shared-%d", i%5))
				id, saveErr := store.SaveBlob(payload)
				if saveErr != nil {
					errCh <- saveErr

					return
				}

				loaded, found, loadErr := store.LoadBlob(id)
				if loadErr != nil || !found || !bytes.Equal(loaded, payload) {
					errCh <- fmt.Errorf(
						"worker %d load mismatch: found=%v err=%v",
						w,
						found,
						loadErr,
					)

					return
				}

				key := []byte(fmt.Sprintf("kv-%d", i%5))
				if kvErr := store.PutValue(
					key,
					&kvproto.Value{Entries: map[string][]byte{"o": id}},
				); kvErr != nil {
					errCh <- kvErr

					return
				}

				if _, kvFound, kvErr := store.GetValue(key); kvErr != nil || !kvFound {
					errCh <- fmt.Errorf("worker %d kv miss: err=%v", w, kvErr)

					return
				}
			}
		}(
			worker,
		)
	}

	wg.Wait()
	close(errCh)

	for runErr := range errCh {
		t.Fatal(runErr)
	}
}

func TestStorePruneEvictsByLRUAndCleansStaleTmp(t *testing.T) {
	t.Parallel()
	store, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	oldBlob := bytes.Repeat([]byte("a"), 2048)
	newBlob := bytes.Repeat([]byte("b"), 2048)
	oldID, err := store.SaveBlob(oldBlob)
	if err != nil {
		t.Fatalf("SaveBlob old: %v", err)
	}

	newID, err := store.SaveBlob(newBlob)
	if err != nil {
		t.Fatalf("SaveBlob new: %v", err)
	}

	kvKey := []byte("evict-me-first")
	if err := store.PutValue(
		kvKey,
		&kvproto.Value{Entries: map[string][]byte{"o": oldID}},
	); err != nil {
		t.Fatalf("PutValue: %v", err)
	}

	freshKVKey := []byte("keep-me-fresh")
	if err := store.PutValue(
		freshKVKey,
		&kvproto.Value{Entries: map[string][]byte{"o": newID}},
	); err != nil {
		t.Fatalf("PutValue fresh: %v", err)
	}

	// Age oldBlob and its KV entry so they evict before newBlob and freshKVKey.
	oldPath, _ := store.shardedPath(store.blobsDir, oldID)
	oldKVPath, _ := store.shardedPath(store.kvDir, HashKey(kvKey))
	past := time.Now().Add(-3 * time.Hour)
	if err := os.Chtimes(oldPath, past, past); err != nil {
		t.Fatalf("Chtimes: %v", err)
	}

	if err := os.Chtimes(oldKVPath, past, past); err != nil {
		t.Fatalf("Chtimes kv: %v", err)
	}

	staleTmp := filepath.Join(store.tmpDir, "cas-abandoned")
	if err := os.WriteFile(staleTmp, []byte("partial"), fileMode); err != nil {
		t.Fatalf("WriteFile stale tmp: %v", err)
	}

	if err := os.Chtimes(staleTmp, past, past); err != nil {
		t.Fatalf("Chtimes stale tmp: %v", err)
	}

	// Budget holds newBlob (2048 B) but not both blobs + KV (~4140 B).
	res, err := store.Prune(context.Background(), 2600)
	if err != nil {
		t.Fatalf("Prune: %v", err)
	}

	if res.EvictedKV != 1 {
		t.Fatalf("EvictedKV = %d, want 1", res.EvictedKV)
	}

	if res.EvictedCAS != 1 {
		t.Fatalf("EvictedCAS = %d, want 1", res.EvictedCAS)
	}

	if res.RemovedTemp != 1 {
		t.Fatalf("RemovedTemp = %d, want 1", res.RemovedTemp)
	}

	if _, found, _ := store.LoadBlob(oldID); found {
		t.Fatal("expected oldest blob to be evicted")
	}

	if _, found, _ := store.LoadBlob(newID); !found {
		t.Fatal("expected newest blob to remain")
	}

	if _, found, _ := store.GetValue(freshKVKey); !found {
		t.Fatal("expected fresh KV entry to survive eviction of older blobs")
	}
}

func TestRemoteHandlerRejectsFilePath(t *testing.T) {
	t.Parallel()
	store, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	handler := NewHandler(store)

	_, saveErr := handler.Save(
		context.Background(),
		&casproto.CASSaveRequest{
			Data: &casproto.CASBlob{
				Blob: &casproto.CASBytes{
					Contents: &casproto.CASBytes_FilePath{FilePath: "/etc/passwd"},
				},
			},
		},
	)
	if saveErr == nil || connect.CodeOf(saveErr) != connect.CodeInvalidArgument {
		t.Fatalf("Save(file_path) err = %v, want InvalidArgument", saveErr)
	}
}

func TestProxyEndToEndAndFallback(t *testing.T) {
	t.Parallel()
	const token = "secret-cas-token"

	remoteStore, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore remote: %v", err)
	}

	remoteHandler := NewHTTPHandler(remoteStore)
	authMux := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+token {
			http.Error(w, "unauthorized", http.StatusUnauthorized)

			return
		}

		remoteHandler.ServeHTTP(w, r)
	})
	remoteSrv := httptest.NewServer(authMux)
	defer remoteSrv.Close()

	// Use a short socket dir under /tmp so macOS 104-byte sun_path limit is never exceeded.
	sockDir, err := os.MkdirTemp("", "cas-sock-*")
	if err != nil {
		t.Fatalf("MkdirTemp sock: %v", err)
	}

	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	sockPath := filepath.Join(sockDir, "cas.sock")
	readyFile := filepath.Join(sockDir, "cas.ready")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	proxyDone := make(chan error, 1)
	go func() {
		proxyDone <- ServeProxy(
			ctx,
			ProxyOptions{
				SocketPath:  sockPath,
				UpstreamURL: remoteSrv.URL,
				BearerToken: token,
				ReadyFile:   readyFile,
				FallbackDir: t.TempDir(),
			},
		)
	}()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, statErr := os.Stat(readyFile); statErr == nil {
			break
		}

		time.Sleep(10 * time.Millisecond)
	}

	if _, statErr := os.Stat(readyFile); statErr != nil {
		t.Fatalf("ready file never appeared: %v", statErr)
	}

	// Build a gRPC-over-UDS client matching Apple's libToolchainCASPlugin.dylib.
	udsTransport := &http.Transport{
		DialContext: func(dialCtx context.Context, _, _ string) (net.Conn, error) {
			var dialer net.Dialer

			return dialer.DialContext(dialCtx, "unix", sockPath)
		},
	}
	udsTransport.Protocols = new(http.Protocols)
	udsTransport.Protocols.SetUnencryptedHTTP2(true)
	udsClient := connect.NewClient(
		connecthttp.NewTransport(
			&http.Client{Transport: udsTransport},
			"http://localhost",
			connecthttp.WithGRPC(),
			connecthttp.WithReadMaxBytes(DefaultMaxMessageBytes),
		),
	)
	casClient := casprotoconnect.NewCASDBServiceClient(udsClient)
	kvClient := kvprotoconnect.NewKeyValueDBClient(udsClient)

	// Send a runner-local file_path; proxy must read it locally and upload inline bytes.
	localArtifact := filepath.Join(t.TempDir(), "artifact.o")
	artifactBytes := []byte("mach-o arm64 compiled bytes")
	if err := os.WriteFile(localArtifact, artifactBytes, fileMode); err != nil {
		t.Fatalf("WriteFile artifact: %v", err)
	}

	saveResp, err := casClient.Save(
		ctx,
		&casproto.CASSaveRequest{
			Data: &casproto.CASBlob{
				Blob: &casproto.CASBytes{
					Contents: &casproto.CASBytes_FilePath{FilePath: localArtifact},
				},
			},
		},
	)
	if err != nil {
		t.Fatalf("proxy Save: %v", err)
	}

	savedID := saveResp.GetCasId().GetId()
	if len(savedID) != hashByteLen {
		t.Fatalf("saved ID length = %d, want %d", len(savedID), hashByteLen)
	}

	// Verify it landed on the remote store, not just locally.
	if remoteBytes, found, _ := remoteStore.LoadBlob(savedID); !found ||
		!bytes.Equal(remoteBytes, artifactBytes) {
		t.Fatalf("remote store missing uploaded blob: found=%v", found)
	}

	loadResp, err := casClient.Load(
		ctx,
		&casproto.CASLoadRequest{
			CasId:       &casproto.CASDataID{Id: savedID},
			WriteToDisk: true,
		},
	)
	if err != nil || loadResp.GetOutcome() != casproto.CASLoadResponse_SUCCESS {
		t.Fatalf("proxy Load = (%v, %v)", loadResp, err)
	}

	if !bytes.Equal(loadResp.GetData().GetBlob().GetData(), artifactBytes) {
		t.Fatalf("proxy Load data mismatch")
	}

	kvKey := []byte("compile-action-1")
	if _, err := kvClient.PutValue(
		ctx,
		&kvproto.PutValueRequest{
			Key:   kvKey,
			Value: &kvproto.Value{Entries: map[string][]byte{"obj": savedID}},
		},
	); err != nil {
		t.Fatalf("proxy PutValue: %v", err)
	}

	kvResp, err := kvClient.GetValue(ctx, &kvproto.GetValueRequest{Key: kvKey})
	if err != nil || kvResp.GetOutcome() != kvproto.GetValueResponse_SUCCESS {
		t.Fatalf("proxy GetValue = (%v, %v)", kvResp, err)
	}

	// Stop remote server and verify graceful miss + local fallback without build failure.
	remoteSrv.Close()
	missResp, err := kvClient.GetValue(ctx, &kvproto.GetValueRequest{Key: []byte("uncached")})
	if err != nil || missResp.GetOutcome() != kvproto.GetValueResponse_KEY_NOT_FOUND {
		t.Fatalf("offline GetValue = (%v, %v), want KEY_NOT_FOUND", missResp, err)
	}

	fbSave, err := casClient.Save(
		ctx,
		&casproto.CASSaveRequest{
			Data: &casproto.CASBlob{
				Blob: &casproto.CASBytes{
					Contents: &casproto.CASBytes_Data{Data: []byte("offline fallback")},
				},
			},
		},
	)
	if err != nil || len(fbSave.GetCasId().GetId()) != hashByteLen {
		t.Fatalf("offline fallback Save = (%v, %v)", fbSave, err)
	}

	cancel()
	if err := <-proxyDone; err != nil {
		t.Fatalf("ServeProxy exit: %v", err)
	}
}
