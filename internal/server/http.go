package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"

	"goodkind.io/gha-mac-broker/internal/logging"
)

type httpPanicError struct {
	message string
}

func (err *httpPanicError) Error() string { return err.message }

// Serve runs an HTTP handler on an existing listener.
//
// Serve calls onReady after starting the server goroutine when onReady differs
// from nil. It uses readTimeout for request reads and shutdownTimeout after
// context cancellation.
//
// The caller supplies the existing listener:
//
//	err := Serve(
//		ctx,
//		listener,
//		handler,
//		onReady,
//		readTimeout,
//		shutdownTimeout,
//	)
//	if err != nil {
//		return err
//	}
func Serve(
	ctx context.Context,
	listener net.Listener,
	handler http.Handler,
	onReady func(),
	readTimeout time.Duration,
	shutdownTimeout time.Duration,
) error {
	casCtx, cancelCAS := context.WithCancel(ctx)
	defer cancelCAS()

	var casLANErrCh <-chan error
	if srv, ok := handler.(*Server); ok {
		if logCloser := logging.SetupDaemon(); logCloser != nil {
			defer func() { _ = logCloser.Close() }()
		}

		var casErr error
		casLANErrCh, casErr = srv.startCAS(casCtx, shutdownTimeout)
		if casErr != nil {
			slog.ErrorContext(ctx, "start cas failed", "err", casErr)

			return fmt.Errorf("start cas: %w", casErr)
		}

		if srv.runs != nil {
			srv.startWebhookCIDRsRefresh(ctx)
			srv.startQueueSweep(ctx)
		}
	}

	httpSrv := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: readTimeout,
		ReadTimeout:       readTimeout,
	}
	httpSrv.Protocols = new(http.Protocols)
	httpSrv.Protocols.SetHTTP1(true)
	httpSrv.Protocols.SetUnencryptedHTTP2(true)

	errCh := make(chan error, 1)
	go func() {
		defer func() {
			if r := recover(); r != nil {
				panicError := &httpPanicError{message: fmt.Sprintf("panic: %v", r)}
				slog.ErrorContext(ctx, "server goroutine panic recovered", "err", panicError)
				errCh <- &httpPanicError{message: fmt.Sprintf("panic: %v", r)}
			}
		}()
		slog.InfoContext(ctx, "server listening", "addr", listener.Addr().String())
		if err := httpSrv.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.ErrorContext(ctx, "server error", "err", err)
			errCh <- fmt.Errorf("listen: %w", err)

			return
		}

		errCh <- nil
	}()

	if onReady != nil {
		onReady()
	}

	var serveErr error
	select {
	case <-ctx.Done():
		slog.InfoContext(ctx, "shutting down", "reason", ctx.Err())
	case err := <-errCh:
		serveErr = err
	}

	cancelCAS()

	if serveErr == nil {
		shutCtx, shutCancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownTimeout)
		defer shutCancel()
		if err := httpSrv.Shutdown(shutCtx); err != nil {
			slog.WarnContext(shutCtx, "http shutdown error", "err", err)
		}
	}

	if casLANErrCh != nil {
		if casErr := <-casLANErrCh; casErr != nil && serveErr == nil {
			serveErr = casErr
		}
	}

	return serveErr
}
