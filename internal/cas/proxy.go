package cas

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"goodkind.io/gha-mac-broker/internal/casproto"
	"goodkind.io/gha-mac-broker/internal/casproto/casprotoconnect"
	"goodkind.io/gha-mac-broker/internal/guesttransport"
	"goodkind.io/gha-mac-broker/internal/kvproto"
	"goodkind.io/gha-mac-broker/internal/kvproto/kvprotoconnect"
)

const (
	proxyRequestTimeout      = 60 * time.Second
	proxyIdleConnTimeout     = 90 * time.Second
	proxyReadHeaderTimeout   = 15 * time.Second
	proxyShutdownTimeout     = 5 * time.Second
	proxyMaxIdleConnsPerHost = 64
	socketFileMode           = 0o600
)

var (
	errUpstreamURLRequired = errors.New("cas proxy: upstream URL is required")
	errSocketPathRequired  = errors.New("cas proxy: socket path is required")
	errProxyPanic          = errors.New("cas proxy panic")
)

// ProxyOptions configures the local Unix-socket gRPC proxy started on a build
// runner.
//
// Example on a Tart pool VM:
//
//	ProxyOptions{
//	    SocketPath:  "/tmp/swift-mk-cas.sock",
//	    UpstreamURL: "http://<gateway-ip>:8081",
//	    BearerToken: token,
//	}
//
// Example on a GitHub-hosted runner:
//
//	ProxyOptions{
//	    SocketPath:  "/tmp/swift-mk-cas.sock",
//	    UpstreamURL: "https://<broker-host>",
//	    BearerToken: token,
//	}
type ProxyOptions struct {
	SocketPath  string
	UpstreamURL string
	BearerToken string
	ReadyFile   string
	FallbackDir string
	HTTPClient  *http.Client
}

// Proxy bridges local gRPC-over-UDS calls from Apple's libToolchainCASPlugin
// to a remote gha-mac-broker CAS HTTP endpoint.
type Proxy struct {
	identity  Identity
	reports   *reporter
	scopes    *scopePool
	casClient casprotoconnect.CASDBServiceClient
	kvClient  kvprotoconnect.KeyValueDBClient
	fallback  *Store
}

var (
	_ casprotoconnect.CASDBServiceHandler = (*Proxy)(nil)
	_ kvprotoconnect.KeyValueDBHandler    = (*Proxy)(nil)
)

// NewProxy constructs a forwarding handler for the given remote upstream URL.
//
// When FallbackDir is set, upstream transport failures fall back to a local
// Store so builds continue without network cache errors.
//
// Example:
//
//	proxy, err := cas.NewProxy(cas.ProxyOptions{
//		UpstreamURL: "https://<broker-host>",
//		BearerToken: token,
//	})
//	if err != nil {
//		return err
//	}
func NewProxy(opts ProxyOptions) (*Proxy, error) {
	return newClientProxy(opts, proxyID())
}

func newClientProxy(opts ProxyOptions, identity Identity) (*Proxy, error) {
	if strings.TrimSpace(opts.UpstreamURL) == "" {
		return nil, errUpstreamURLRequired
	}

	httpClient := opts.HTTPClient
	if httpClient == nil {
		transport := &http.Transport{
			MaxIdleConns:        proxyMaxIdleConnsPerHost,
			MaxIdleConnsPerHost: proxyMaxIdleConnsPerHost,
			IdleConnTimeout:     proxyIdleConnTimeout,
			ForceAttemptHTTP2:   true,
		}
		httpClient = &http.Client{
			Transport: transport,
			Timeout:   proxyRequestTimeout,
		}
	}

	var interceptors []connect.ClientInterceptor
	interceptors = append(interceptors, identify(identity))
	if opts.BearerToken != "" {
		interceptors = append(
			interceptors,
			guesttransport.NewClientAuthInterceptor(opts.BearerToken),
		)
	}

	httpTransport := connecthttp.NewTransport(
		httpClient,
		strings.TrimRight(opts.UpstreamURL, "/"),
		connecthttp.WithReadMaxBytes(DefaultMaxMessageBytes),
	)
	rpcClient := connect.NewClient(httpTransport, interceptors...)

	var fallbackStore *Store
	if opts.FallbackDir != "" {
		store, err := NewStore(opts.FallbackDir)
		if err != nil {
			slog.Error("cas proxy fallback store init failed", "err", err, "dir", opts.FallbackDir)

			return nil, fmt.Errorf("cas proxy fallback store: %w", err)
		}

		fallbackStore = store
	}

	return &Proxy{
		identity:  identity,
		scopes:    new(scopePool),
		reports:   newReporter(opts, httpClient, identity),
		casClient: casprotoconnect.NewCASDBServiceClient(rpcClient),
		kvClient:  kvprotoconnect.NewKeyValueDBClient(rpcClient),
		fallback:  fallbackStore,
	}, nil
}

// ServeProxy binds opts.SocketPath, signals opts.ReadyFile when set, and serves
// gRPC-over-h2c requests until ctx is canceled.
//
// Any stale socket file at opts.SocketPath is removed before listening and
// cleaned up on shutdown.
//
// Example:
//
//	err := cas.ServeProxy(ctx, cas.ProxyOptions{
//		SocketPath:  "/tmp/swift-mk-cas.sock",
//		UpstreamURL: "http://<gateway-ip>:8081",
//		ReadyFile:   "/tmp/swift-mk-cas.ready",
//	})
//	if err != nil {
//		return err
//	}
func ServeProxy(ctx context.Context, opts ProxyOptions) error {
	if strings.TrimSpace(opts.SocketPath) == "" {
		return errSocketPathRequired
	}

	proxy, err := NewProxy(opts)
	if err != nil {
		return err
	}

	listener, err := listenUnixSocket(ctx, opts.SocketPath)
	if err != nil {
		return err
	}

	defer func() {
		_ = listener.Close()
		_ = os.Remove(opts.SocketPath)
	}()

	defer proxy.scopes.close()
	httpSrv := newProxyHTTPServer(ctx, proxy)
	proxy.scopes.opts = opts

	if opts.ReadyFile != "" {
		if err := writeReadyFile(ctx, opts.ReadyFile, opts.SocketPath); err != nil {
			slog.ErrorContext(
				ctx,
				"cas proxy write ready file failed",
				"err",
				err,
				"path",
				opts.ReadyFile,
			)

			return fmt.Errorf("cas proxy: write ready file: %w", err)
		}
	}

	errCh := make(chan error, 1)
	go func() {
		defer func() {
			if rec := recover(); rec != nil {
				panicErr := fmt.Errorf("%w: %v", errProxyPanic, rec)
				slog.ErrorContext(ctx, "cas proxy server panic recovered", "err", panicErr)
				errCh <- panicErr
			}
		}()
		slog.InfoContext(
			ctx,
			"cas proxy listening",
			"socket",
			opts.SocketPath,
			"upstream",
			opts.UpstreamURL,
		)
		serveErr := httpSrv.Serve(listener)
		if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			errCh <- serveErr

			return
		}

		errCh <- nil
	}()

	select {
	case <-ctx.Done():
		shutCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), proxyShutdownTimeout)
		defer cancel()
		_ = httpSrv.Shutdown(shutCtx)

		return <-errCh
	case serveErr := <-errCh:
		return serveErr
	}
}

// Put resolves any runner-local file_path into inline bytes and forwards the
// object to the remote broker.
//
// Upstream errors fall back to the local store when configured, or return an
// inline ResponseError.
//
// Example:
//
//	resp, err := proxy.Put(ctx, &casproto.CASPutRequest{Data: obj})
//	if err == nil {
//		fmt.Println(len(resp.GetCasId().GetId()))
//	}
func (p *Proxy) Put(
	ctx context.Context,
	req *casproto.CASPutRequest,
) (*casproto.CASPutResponse, error) {
	if req.GetData() == nil || req.GetData().GetBlob() == nil {
		err := connect.NewError(connect.CodeInvalidArgument, "missing cas object blob")
		slog.WarnContext(ctx, "cas proxy put invalid request", "err", err)

		return nil, fmt.Errorf("cas proxy put: %w", err)
	}

	blobBytes, err := readLocalCASBytes(ctx, req.GetData().GetBlob())
	if err != nil {
		return nil, err
	}

	forwardReq := &casproto.CASPutRequest{
		Data: &casproto.CASObject{
			Blob: &casproto.CASBytes{
				Contents: &casproto.CASBytes_Data{Data: blobBytes},
			},
			References: req.GetData().GetReferences(),
		},
	}

	resp, rpcErr := p.casClient.Put(ctx, forwardReq)
	if rpcErr == nil {
		return resp, nil
	}

	slog.WarnContext(ctx, "cas proxy upstream put failed", "err", rpcErr)
	if p.fallback != nil {
		refs := make([][]byte, 0, len(req.GetData().GetReferences()))
		for _, ref := range req.GetData().GetReferences() {
			refs = append(refs, ref.GetId())
		}

		casID, fbErr := p.fallback.PutObject(blobBytes, refs)
		p.reports.write(fbErr)
		if fbErr == nil {
			return &casproto.CASPutResponse{
				Contents: &casproto.CASPutResponse_CasId{
					CasId: &casproto.CASDataID{Id: casID},
				},
			}, nil
		}
	}

	return &casproto.CASPutResponse{
		Contents: &casproto.CASPutResponse_Error{
			Error: &casproto.ResponseError{Description: rpcErr.Error()},
		},
	}, nil
}

// Get fetches a CAS object from the remote broker, falling back to the local
// store or a clean cache miss on upstream failure.
//
// Upstream requests always request inline bytes because the broker cannot write
// to runner-local filesystem paths.
//
// Example:
//
//	resp, err := proxy.Get(ctx, &casproto.CASGetRequest{CasId: identity})
//	if err == nil && resp.GetOutcome() == casproto.CASGetResponse_SUCCESS {
//		fmt.Println(len(resp.GetData().GetBlob().GetData()))
//	}
func (p *Proxy) Get(
	ctx context.Context,
	req *casproto.CASGetRequest,
) (*casproto.CASGetResponse, error) {
	if req.GetCasId() == nil {
		err := connect.NewError(connect.CodeInvalidArgument, "missing cas_id")
		slog.WarnContext(ctx, "cas proxy get invalid request", "err", err)

		return nil, fmt.Errorf("cas proxy get: %w", err)
	}

	forwardReq := &casproto.CASGetRequest{
		CasId:       req.GetCasId(),
		WriteToDisk: false,
	}

	resp, rpcErr := p.casClient.Get(ctx, forwardReq)
	if rpcErr == nil && resp.GetOutcome() == casproto.CASGetResponse_SUCCESS {
		return resp, nil
	}

	if rpcErr != nil {
		slog.WarnContext(ctx, "cas proxy upstream get failed", "err", rpcErr)
	}

	if p.fallback != nil {
		obj, found, fbErr := p.fallback.GetObject(req.GetCasId().GetId())
		p.reports.read(found, fbErr)
		if fbErr == nil && found {
			return &casproto.CASGetResponse{
				Outcome:  casproto.CASGetResponse_SUCCESS,
				Contents: &casproto.CASGetResponse_Data{Data: obj},
			}, nil
		}
	}

	return &casproto.CASGetResponse{
		Outcome:  casproto.CASGetResponse_OBJECT_NOT_FOUND,
		Contents: nil,
	}, nil
}

// Save resolves any runner-local file_path into inline bytes and forwards the
// blob to the remote broker.
//
// Upstream errors fall back to the local store when configured, or return an
// inline ResponseError.
//
// Example:
//
//	resp, err := proxy.Save(ctx, &casproto.CASSaveRequest{Data: blob})
//	if err == nil {
//		fmt.Println(len(resp.GetCasId().GetId()))
//	}
func (p *Proxy) Save(
	ctx context.Context,
	req *casproto.CASSaveRequest,
) (*casproto.CASSaveResponse, error) {
	if req.GetData() == nil || req.GetData().GetBlob() == nil {
		err := connect.NewError(connect.CodeInvalidArgument, "missing cas blob")
		slog.WarnContext(ctx, "cas proxy save invalid request", "err", err)

		return nil, fmt.Errorf("cas proxy save: %w", err)
	}

	blobBytes, err := readLocalCASBytes(ctx, req.GetData().GetBlob())
	if err != nil {
		return nil, err
	}

	forwardReq := &casproto.CASSaveRequest{
		Data: &casproto.CASBlob{
			Blob: &casproto.CASBytes{
				Contents: &casproto.CASBytes_Data{Data: blobBytes},
			},
		},
	}

	resp, rpcErr := p.casClient.Save(ctx, forwardReq)
	if rpcErr == nil {
		return resp, nil
	}

	slog.WarnContext(ctx, "cas proxy upstream save failed", "err", rpcErr)
	if p.fallback != nil {
		casID, fbErr := p.fallback.SaveBlob(blobBytes)
		p.reports.write(fbErr)
		if fbErr == nil {
			return &casproto.CASSaveResponse{
				Contents: &casproto.CASSaveResponse_CasId{
					CasId: &casproto.CASDataID{Id: casID},
				},
			}, nil
		}
	}

	return &casproto.CASSaveResponse{
		Contents: &casproto.CASSaveResponse_Error{
			Error: &casproto.ResponseError{Description: rpcErr.Error()},
		},
	}, nil
}

// Load fetches a CAS blob from the remote broker, falling back to the local
// store or a clean cache miss on upstream failure.
//
// Upstream requests disable WriteToDisk so blobs return inline over HTTP.
//
// Example:
//
//	resp, err := proxy.Load(ctx, &casproto.CASLoadRequest{CasId: identity})
//	if err == nil && resp.GetOutcome() == casproto.CASLoadResponse_SUCCESS {
//		fmt.Println(len(resp.GetData().GetBlob().GetData()))
//	}
func (p *Proxy) Load(
	ctx context.Context,
	req *casproto.CASLoadRequest,
) (*casproto.CASLoadResponse, error) {
	if req.GetCasId() == nil {
		err := connect.NewError(connect.CodeInvalidArgument, "missing cas_id")
		slog.WarnContext(ctx, "cas proxy load invalid request", "err", err)

		return nil, fmt.Errorf("cas proxy load: %w", err)
	}

	forwardReq := &casproto.CASLoadRequest{
		CasId:       req.GetCasId(),
		WriteToDisk: false,
	}

	resp, rpcErr := p.casClient.Load(ctx, forwardReq)
	if rpcErr == nil && resp.GetOutcome() == casproto.CASLoadResponse_SUCCESS {
		return resp, nil
	}

	if rpcErr != nil {
		slog.WarnContext(ctx, "cas proxy upstream load failed", "err", rpcErr)
	}

	if p.fallback != nil {
		data, found, fbErr := p.fallback.LoadBlob(req.GetCasId().GetId())
		p.reports.read(found, fbErr)
		if fbErr == nil && found {
			return &casproto.CASLoadResponse{
				Outcome: casproto.CASLoadResponse_SUCCESS,
				Contents: &casproto.CASLoadResponse_Data{
					Data: &casproto.CASBlob{
						Blob: &casproto.CASBytes{
							Contents: &casproto.CASBytes_Data{Data: data},
						},
					},
				},
			}, nil
		}
	}

	return &casproto.CASLoadResponse{
		Outcome:  casproto.CASLoadResponse_OBJECT_NOT_FOUND,
		Contents: nil,
	}, nil
}

// GetValue fetches an action-cache entry from the remote broker, returning a
// clean cache miss on upstream errors so builds continue uninterrupted.
//
// When FallbackDir is configured, local hits serve while upstream is offline.
//
// Example:
//
//	resp, err := proxy.GetValue(ctx, &kvproto.GetValueRequest{Key: key})
//	if err == nil && resp.GetOutcome() == kvproto.GetValueResponse_SUCCESS {
//		fmt.Println(len(resp.GetValue().GetEntries()))
//	}
func (p *Proxy) GetValue(
	ctx context.Context,
	req *kvproto.GetValueRequest,
) (*kvproto.GetValueResponse, error) {
	resp, rpcErr := p.kvClient.GetValue(ctx, req)
	if rpcErr == nil && resp.GetOutcome() == kvproto.GetValueResponse_SUCCESS {
		p.reports.observations.record(req.GetKey(), remoteHit)

		return resp, nil
	}

	if rpcErr != nil {
		slog.WarnContext(ctx, "cas proxy upstream kv get failed", "err", rpcErr)
	}

	if p.fallback != nil {
		val, found, fbErr := p.fallback.GetValue(req.GetKey())
		p.reports.read(found, fbErr)
		if fbErr == nil && found {
			p.reports.observations.record(req.GetKey(), fallbackHit)

			return &kvproto.GetValueResponse{
				Outcome:  kvproto.GetValueResponse_SUCCESS,
				Contents: &kvproto.GetValueResponse_Value{Value: val},
			}, nil
		}
	}

	p.reports.observations.record(req.GetKey(), uncertainHit)

	return &kvproto.GetValueResponse{
		Outcome:  kvproto.GetValueResponse_KEY_NOT_FOUND,
		Contents: nil,
	}, nil
}

// PutValue forwards an action-cache write to the remote broker, falling back to
// the local store if upstream is unavailable.
//
// Transient upstream write errors are logged and swallowed so local compilation
// does not fail on cache write issues.
//
// Example:
//
//	_, err := proxy.PutValue(ctx, &kvproto.PutValueRequest{Key: k, Value: v})
//	if err != nil {
//		return err
//	}
func (p *Proxy) PutValue(
	ctx context.Context,
	req *kvproto.PutValueRequest,
) (*kvproto.PutValueResponse, error) {
	resp, rpcErr := p.kvClient.PutValue(ctx, req)
	if rpcErr == nil {
		return resp, nil
	}

	slog.WarnContext(ctx, "cas proxy upstream kv put failed", "err", rpcErr)
	if p.fallback != nil && req.GetValue() != nil {
		p.reports.write(p.fallback.PutValue(req.GetKey(), req.GetValue()))
	}

	// Swallow transient upstream write failures so the local compilation succeeds.
	return &kvproto.PutValueResponse{Error: nil}, nil
}

func listenUnixSocket(ctx context.Context, socketPath string) (net.Listener, error) {
	if err := os.MkdirAll(filepath.Dir(socketPath), dirMode); err != nil {
		slog.ErrorContext(
			ctx,
			"cas proxy mkdir socket dir failed",
			"err",
			err,
			"socket",
			socketPath,
		)

		return nil, fmt.Errorf("cas proxy: mkdir socket dir: %w", err)
	}

	if err := os.Remove(socketPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		slog.ErrorContext(
			ctx,
			"cas proxy remove stale socket failed",
			"err",
			err,
			"socket",
			socketPath,
		)

		return nil, fmt.Errorf("cas proxy: remove stale socket: %w", err)
	}

	var listenConfig net.ListenConfig
	listener, err := listenConfig.Listen(ctx, "unix", socketPath)
	if err != nil {
		slog.ErrorContext(ctx, "cas proxy listen unix failed", "err", err, "socket", socketPath)

		return nil, fmt.Errorf("cas proxy: listen unix %q: %w", socketPath, err)
	}

	if err := os.Chmod(socketPath, socketFileMode); err != nil {
		_ = listener.Close()
		_ = os.Remove(socketPath)
		slog.ErrorContext(ctx, "cas proxy chmod socket failed", "err", err, "socket", socketPath)

		return nil, fmt.Errorf("cas proxy: chmod socket: %w", err)
	}

	return listener, nil
}

func newProxyHTTPServer(ctx context.Context, proxy *Proxy) *http.Server {
	mux := http.NewServeMux()
	connectSrv := connect.NewServer()
	casprotoconnect.RegisterCASDBServiceHandler(connectSrv, proxy)
	kvprotoconnect.RegisterKeyValueDBHandler(connectSrv, proxy)
	connecthttp.Mount(mux, connectSrv, connecthttp.WithReadMaxBytes(DefaultMaxMessageBytes))

	mux.HandleFunc("POST /cas/observe", proxy.reports.observations.begin)
	mux.HandleFunc("POST "+ReportPath, proxy.reports.submit)
	mux.HandleFunc("POST /cas/scope", proxy.scope)
	httpSrv := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: proxyReadHeaderTimeout,
		ReadTimeout:       proxyRequestTimeout,
		BaseContext: func(net.Listener) context.Context {
			return ctx
		},
	}
	httpSrv.Protocols = new(http.Protocols)
	httpSrv.Protocols.SetHTTP1(true)
	httpSrv.Protocols.SetUnencryptedHTTP2(true)

	return httpSrv
}

func writeReadyFile(ctx context.Context, readyPath, socketPath string) error {
	if err := os.MkdirAll(filepath.Dir(readyPath), dirMode); err != nil {
		slog.ErrorContext(ctx, "cas proxy mkdir ready dir failed", "err", err, "path", readyPath)

		return fmt.Errorf("mkdir ready dir: %w", err)
	}

	tmpPath := readyPath + ".tmp"
	if err := os.WriteFile(tmpPath, []byte(socketPath+"\n"), fileMode); err != nil {
		slog.ErrorContext(ctx, "cas proxy write ready temp failed", "err", err, "path", tmpPath)

		return fmt.Errorf("write ready temp: %w", err)
	}

	if err := os.Rename(tmpPath, readyPath); err != nil {
		slog.ErrorContext(ctx, "cas proxy rename ready file failed", "err", err, "path", readyPath)

		return fmt.Errorf("rename ready file: %w", err)
	}

	slog.DebugContext(ctx, "cas proxy ready file written", "path", readyPath, "socket", socketPath)

	return nil
}

func readLocalCASBytes(ctx context.Context, blob *casproto.CASBytes) ([]byte, error) {
	switch contents := blob.GetContents().(type) {
	case *casproto.CASBytes_Data:
		return contents.Data, nil
	case *casproto.CASBytes_FilePath:
		// #nosec G304 -- cas-proxy reads local compiler artifacts requested by libToolchainCASPlugin.
		data, err := os.ReadFile(contents.FilePath)
		if err != nil {
			rpcErr := connect.NewError(
				connect.CodeInternal,
				fmt.Sprintf("read local cas file %q: %v", contents.FilePath, err),
			)
			slog.WarnContext(
				ctx,
				"cas proxy read local file failed",
				"err",
				err,
				"path",
				contents.FilePath,
			)

			return nil, fmt.Errorf("cas proxy read local file: %w", rpcErr)
		}

		return data, nil
	default:
		rpcErr := connect.NewError(connect.CodeInvalidArgument, "empty cas bytes")
		slog.WarnContext(ctx, "cas proxy empty bytes payload", "err", rpcErr)

		return nil, fmt.Errorf("cas proxy read bytes: %w", rpcErr)
	}
}
