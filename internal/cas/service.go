package cas

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"goodkind.io/gha-mac-broker/internal/casproto"
	"goodkind.io/gha-mac-broker/internal/casproto/casprotoconnect"
	"goodkind.io/gha-mac-broker/internal/kvproto"
	"goodkind.io/gha-mac-broker/internal/kvproto/kvprotoconnect"
	"google.golang.org/protobuf/proto"
)

const (
	// DefaultMaxMessageBytes allows large compiled Swift modules and object
	// files (for example swift-syntax .o and .pcm blobs) over gRPC and Connect.
	DefaultMaxMessageBytes = 64 << 20

	casServicePrefix = "/" + casprotoconnect.CASDBServiceName + "/"
	kvServicePrefix  = "/" + kvprotoconnect.KeyValueDBName + "/"
)

// Handler adapts a Store to both LLVM compilation-cache RPC services.
//
// Remote broker instances must leave allowLocalFilePaths false so network
// clients cannot ask the host daemon to read arbitrary paths on <broker-host>.
type Handler struct {
	store               *Store
	allowLocalFilePaths bool
}

var (
	_ casprotoconnect.CASDBServiceHandler = (*Handler)(nil)
	_ kvprotoconnect.KeyValueDBHandler    = (*Handler)(nil)
)

// NewHandler creates an RPC handler backed by store.
//
// Local file_path uploads are disabled so remote callers send inline bytes.
//
// Example:
//
//	handler := cas.NewHandler(store)
//	resp, err := handler.Get(ctx, req)
//	fmt.Println(resp.GetOutcome(), err)
func NewHandler(store *Store) *Handler {
	return &Handler{
		store:               store,
		allowLocalFilePaths: false,
	}
}

// NewHTTPHandler builds an [http.Handler] serving CASDBService and KeyValueDB
// over Connect, gRPC, and gRPC-Web.
//
// Request body reads are bounded by DefaultMaxMessageBytes.
//
// Example:
//
//	handler := cas.NewHTTPHandler(store)
//	mux.Handle("/compilation_cache_service.cas.v1.CASDBService/", handler)
func NewHTTPHandler(store *Store) http.Handler {
	mux := http.NewServeMux()
	srv := connect.NewServer()
	handler := NewHandler(store)
	casprotoconnect.RegisterCASDBServiceHandler(srv, handler)
	kvprotoconnect.RegisterKeyValueDBHandler(srv, handler)
	connecthttp.Mount(mux, srv, connecthttp.WithReadMaxBytes(DefaultMaxMessageBytes))

	mux.HandleFunc("POST "+ReportPath, store.report)

	return withIdentity(mux)
}

// ServicePrefixes returns the HTTP path prefixes handled by CASDBService and
// KeyValueDB so an outer ServeMux can mount them behind authentication.
//
// Mount each returned prefix on the server mux before serving requests.
//
// Example:
//
//	for _, prefix := range cas.ServicePrefixes() {
//		mux.Handle(prefix, authMiddleware(casHandler))
//	}
func ServicePrefixes() []string {
	return []string{casServicePrefix, kvServicePrefix, ReportPath}
}

// Put stores a CAS object (inline blob plus references) and returns its
// deterministic CASDataID.
//
// Missing blobs return an invalid-argument RPC error; disk write failures
// return an inline ResponseError.
//
// Example:
//
//	resp, err := handler.Put(ctx, &casproto.CASPutRequest{Data: obj})
//	if err == nil {
//		fmt.Println(len(resp.GetCasId().GetId()))
//	}
func (h *Handler) Put(
	ctx context.Context,
	req *casproto.CASPutRequest,
) (*casproto.CASPutResponse, error) {
	if req.GetData() == nil || req.GetData().GetBlob() == nil {
		err := connect.NewError(connect.CodeInvalidArgument, "missing cas object blob")
		slog.WarnContext(ctx, "cas put invalid request", "err", err)

		return nil, fmt.Errorf("cas put: %w", err)
	}

	blobBytes, err := h.extractBytes(ctx, req.GetData().GetBlob())
	if err != nil {
		return nil, err
	}

	refs := make([][]byte, 0, len(req.GetData().GetReferences()))
	for _, ref := range req.GetData().GetReferences() {
		refs = append(refs, ref.GetId())
	}

	client := h.store.client(ctx)
	item := &upload{repo: client.identity.Repository, duplicate: false}
	casID, storeErr := h.store.putObject(item, blobBytes, refs)
	h.store.objects.write(len(blobBytes), item, storeErr)
	client.objects.write(len(blobBytes), item, storeErr)
	if storeErr != nil {
		slog.WarnContext(ctx, "cas put failed", "err", storeErr)

		return &casproto.CASPutResponse{
			Contents: &casproto.CASPutResponse_Error{
				Error: &casproto.ResponseError{Description: storeErr.Error()},
			},
		}, nil
	}

	return &casproto.CASPutResponse{
		Contents: &casproto.CASPutResponse_CasId{
			CasId: &casproto.CASDataID{Id: casID},
		},
	}, nil
}

// Get fetches a CAS object by CASDataID, returning inline bytes.
//
// Absent objects return CASGetResponse_OBJECT_NOT_FOUND rather than an RPC
// error so the compiler treats them as cache misses.
//
// Example:
//
//	resp, err := handler.Get(ctx, &casproto.CASGetRequest{CasId: id})
//	if err == nil && resp.GetOutcome() == casproto.CASGetResponse_SUCCESS {
//		fmt.Println(len(resp.GetData().GetBlob().GetData()))
//	}
func (h *Handler) Get(
	ctx context.Context,
	req *casproto.CASGetRequest,
) (*casproto.CASGetResponse, error) {
	if req.GetCasId() == nil {
		err := connect.NewError(connect.CodeInvalidArgument, "missing cas_id")
		slog.WarnContext(ctx, "cas get invalid request", "err", err)

		return nil, fmt.Errorf("cas get: %w", err)
	}

	obj, found, err := h.store.GetObject(req.GetCasId().GetId())
	size := len(obj.GetBlob().GetData())
	h.store.objects.read(found, size, err)
	h.store.client(ctx).objects.read(found, size, err)
	if err != nil {
		slog.WarnContext(ctx, "cas get failed", "err", err)

		return &casproto.CASGetResponse{
			Outcome: casproto.CASGetResponse_ERROR,
			Contents: &casproto.CASGetResponse_Error{
				Error: &casproto.ResponseError{Description: err.Error()},
			},
		}, nil
	}

	if !found {
		return &casproto.CASGetResponse{
			Outcome:  casproto.CASGetResponse_OBJECT_NOT_FOUND,
			Contents: nil,
		}, nil
	}

	return &casproto.CASGetResponse{
		Outcome: casproto.CASGetResponse_SUCCESS,
		Contents: &casproto.CASGetResponse_Data{
			Data: obj,
		},
	}, nil
}

// Save stores a raw CAS blob and returns its deterministic CASDataID.
//
// Missing blobs return an invalid-argument RPC error; disk write failures
// return an inline ResponseError.
//
// Example:
//
//	resp, err := handler.Save(ctx, &casproto.CASSaveRequest{Data: blob})
//	if err == nil {
//		fmt.Println(len(resp.GetCasId().GetId()))
//	}
func (h *Handler) Save(
	ctx context.Context,
	req *casproto.CASSaveRequest,
) (*casproto.CASSaveResponse, error) {
	if req.GetData() == nil || req.GetData().GetBlob() == nil {
		err := connect.NewError(connect.CodeInvalidArgument, "missing cas blob")
		slog.WarnContext(ctx, "cas save invalid request", "err", err)

		return nil, fmt.Errorf("cas save: %w", err)
	}

	blobBytes, err := h.extractBytes(ctx, req.GetData().GetBlob())
	if err != nil {
		return nil, err
	}

	client := h.store.client(ctx)
	item := &upload{repo: client.identity.Repository, duplicate: false}
	casID, storeErr := h.store.saveBlob(item, blobBytes)
	h.store.blobs.write(len(blobBytes), item, storeErr)
	client.blobs.write(len(blobBytes), item, storeErr)
	if storeErr != nil {
		slog.WarnContext(ctx, "cas save failed", "err", storeErr)

		return &casproto.CASSaveResponse{
			Contents: &casproto.CASSaveResponse_Error{
				Error: &casproto.ResponseError{Description: storeErr.Error()},
			},
		}, nil
	}

	return &casproto.CASSaveResponse{
		Contents: &casproto.CASSaveResponse_CasId{
			CasId: &casproto.CASDataID{Id: casID},
		},
	}, nil
}

// Load fetches a raw CAS blob by CASDataID, returning inline bytes.
//
// Absent blobs return CASLoadResponse_OBJECT_NOT_FOUND rather than an RPC
// error.
//
// Example:
//
//	resp, err := handler.Load(ctx, &casproto.CASLoadRequest{CasId: id})
//	if err == nil && resp.GetOutcome() == casproto.CASLoadResponse_SUCCESS {
//		fmt.Println(len(resp.GetData().GetBlob().GetData()))
//	}
func (h *Handler) Load(
	ctx context.Context,
	req *casproto.CASLoadRequest,
) (*casproto.CASLoadResponse, error) {
	if req.GetCasId() == nil {
		err := connect.NewError(connect.CodeInvalidArgument, "missing cas_id")
		slog.WarnContext(ctx, "cas load invalid request", "err", err)

		return nil, fmt.Errorf("cas load: %w", err)
	}

	data, found, err := h.store.LoadBlob(req.GetCasId().GetId())
	size := len(data)
	h.store.blobs.read(found, size, err)
	h.store.client(ctx).blobs.read(found, size, err)
	if err != nil {
		slog.WarnContext(ctx, "cas load failed", "err", err)

		return &casproto.CASLoadResponse{
			Outcome: casproto.CASLoadResponse_ERROR,
			Contents: &casproto.CASLoadResponse_Error{
				Error: &casproto.ResponseError{Description: err.Error()},
			},
		}, nil
	}

	if !found {
		return &casproto.CASLoadResponse{
			Outcome:  casproto.CASLoadResponse_OBJECT_NOT_FOUND,
			Contents: nil,
		}, nil
	}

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

// GetValue fetches an action-cache entry by key.
//
// Missing keys return GetValueResponse_KEY_NOT_FOUND.
//
// Example:
//
//	resp, err := handler.GetValue(ctx, &kvproto.GetValueRequest{Key: key})
//	if err == nil && resp.GetOutcome() == kvproto.GetValueResponse_SUCCESS {
//		fmt.Println(len(resp.GetValue().GetEntries()))
//	}
func (h *Handler) GetValue(
	ctx context.Context,
	req *kvproto.GetValueRequest,
) (*kvproto.GetValueResponse, error) {
	val, found, err := h.store.GetValue(req.GetKey())
	// GitHub runners probe the endpoint with an empty action key.
	if len(req.GetKey()) > 0 {
		size := proto.Size(val)
		h.store.actions.read(found, size, err)
		h.store.client(ctx).actions.read(found, size, err)
	}

	if err != nil {
		slog.WarnContext(ctx, "kv get failed", "err", err)

		return &kvproto.GetValueResponse{
			Outcome: kvproto.GetValueResponse_ERROR,
			Contents: &kvproto.GetValueResponse_Error{
				Error: &kvproto.ResponseError{Description: err.Error()},
			},
		}, nil
	}

	if !found {
		return &kvproto.GetValueResponse{
			Outcome:  kvproto.GetValueResponse_KEY_NOT_FOUND,
			Contents: nil,
		}, nil
	}

	return &kvproto.GetValueResponse{
		Outcome: kvproto.GetValueResponse_SUCCESS,
		Contents: &kvproto.GetValueResponse_Value{
			Value: val,
		},
	}, nil
}

// PutValue stores an action-cache entry by key.
//
// Missing values return an invalid-argument RPC error; storage errors return
// an inline ResponseError.
//
// Example:
//
//	resp, err := handler.PutValue(ctx, &kvproto.PutValueRequest{Key: k, Value: v})
//	if err == nil && resp.GetError() == nil {
//		fmt.Println("stored")
//	}
func (h *Handler) PutValue(
	ctx context.Context,
	req *kvproto.PutValueRequest,
) (*kvproto.PutValueResponse, error) {
	if req.GetValue() == nil {
		err := connect.NewError(connect.CodeInvalidArgument, "missing value")
		slog.WarnContext(ctx, "kv put invalid request", "err", err)

		return nil, fmt.Errorf("kv put: %w", err)
	}

	client := h.store.client(ctx)
	item := &upload{repo: client.identity.Repository, duplicate: false}
	err := h.store.putValue(item, req.GetKey(), req.GetValue())
	h.store.actions.write(proto.Size(req.GetValue()), item, err)
	client.actions.write(proto.Size(req.GetValue()), item, err)
	if err != nil {
		slog.WarnContext(ctx, "kv put failed", "err", err)

		return &kvproto.PutValueResponse{
			Error: &kvproto.ResponseError{Description: err.Error()},
		}, nil
	}

	return &kvproto.PutValueResponse{Error: nil}, nil
}

func (h *Handler) extractBytes(ctx context.Context, blob *casproto.CASBytes) ([]byte, error) {
	switch contents := blob.GetContents().(type) {
	case *casproto.CASBytes_Data:
		return contents.Data, nil
	case *casproto.CASBytes_FilePath:
		if !h.allowLocalFilePaths {
			err := connect.NewError(
				connect.CodeInvalidArgument,
				"remote cas server does not accept local file_path payloads",
			)
			slog.WarnContext(ctx, "cas rejected local file_path payload", "err", err)

			return nil, fmt.Errorf("cas extract bytes: %w", err)
		}

		err := connect.NewError(
			connect.CodeUnimplemented,
			fmt.Sprintf("unhandled local path %q", contents.FilePath),
		)
		slog.WarnContext(ctx, "cas local file_path unimplemented", "err", err)

		return nil, fmt.Errorf("cas extract bytes: %w", err)
	default:
		err := connect.NewError(connect.CodeInvalidArgument, "empty cas bytes")
		slog.WarnContext(ctx, "cas empty bytes payload", "err", err)

		return nil, fmt.Errorf("cas extract bytes: %w", err)
	}
}
