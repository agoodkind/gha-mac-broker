package cas

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"goodkind.io/gha-mac-broker/internal/casproto"
)

func TestProxyFileReadDeadline(t *testing.T) {
	t.Parallel()
	synctest.Test(
		t,
		func(t *testing.T) {
			release := make(chan struct{})
			opened := 0
			proxy := &Proxy{
				files: &artifactReader{
					slots: make(chan struct{}, 1),
					readFile: func(string) ([]byte, error) {
						opened++
						<-release

						return []byte("late result"), nil
					},
				},
			}
			file := &casproto.CASBytes{
				Contents: &casproto.CASBytes_FilePath{FilePath: "artifact.o"},
			}
			start := time.Now()
			_, err := proxy.Save(
				t.Context(),
				&casproto.CASSaveRequest{Data: &casproto.CASBlob{Blob: file}},
			)
			if !errors.Is(
				err,
				context.DeadlineExceeded,
			) || time.Since(start) != proxyRequestTimeout {
				t.Fatalf("Save returned %v after %v", err, time.Since(start))
			}

			_, err = proxy.Put(
				t.Context(),
				&casproto.CASPutRequest{Data: &casproto.CASObject{Blob: file}},
			)
			synctest.Wait()
			if !errors.Is(err, context.DeadlineExceeded) || opened != 1 {
				t.Fatalf("Put returned %v after %d file opens", err, opened)
			}

			close(release)
			synctest.Wait()
			data, err := proxy.readLocalCASBytes(t.Context(), file)
			if err != nil || string(data) != "late result" || opened != 2 {
				t.Fatalf("next read returned %q, %v after %d file opens", data, err, opened)
			}
		},
	)
}

func TestProxyCanceledFileRead(t *testing.T) {
	t.Parallel()
	synctest.Test(
		t,
		func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			release := make(chan struct{})
			defer close(release)

			proxy := &Proxy{files: newArtifactReader()}
			proxy.files.readFile = func(string) ([]byte, error) {
				cancel()
				<-release

				return []byte("discard"), nil
			}
			file := &casproto.CASBytes{
				Contents: &casproto.CASBytes_FilePath{FilePath: "artifact.o"},
			}
			_, err := proxy.Put(ctx, &casproto.CASPutRequest{Data: &casproto.CASObject{Blob: file}})
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("Put returned %v after cancellation", err)
			}
		},
	)
}
