package broker

import (
	"context"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"goodkind.io/gha-mac-broker/internal/config"
	"goodkind.io/gha-mac-broker/internal/guestproto"
)

func TestReservedRunnerServesOneMatchingJob(t *testing.T) {
	synctest.Test(
		t,
		func(t *testing.T) {
			var registrations int
			client := runnerTestClient(
				t,
				func(w http.ResponseWriter, r *http.Request) {
					if r.Method != http.MethodPost ||
						r.URL.Path != "/repos/owner/repo/actions/runners/generate-jitconfig" {
						t.Errorf("unexpected %s %s", r.Method, r.URL.Path)

						return
					}

					registrations++
					_, _ = fmt.Fprintf(
						w,
						`{"encoded_jit_config":"jit-%d","runner":{"id":%d,"name":"reserved"}}`,
						registrations,
						registrations,
					)
				},
			)
			binder := New(&config.Config{RunnerCount: 1}, client, nil)
			guest := &stubGuest{
				runResp: &guestproto.RunJobResponse{
					Outcome: guestproto.RunJobResponse_ACCEPTED,
				},
				statusFactory: []func(uint64) (jobStatusStream, error){
					func(uint64) (jobStatusStream, error) {
						return &stubStream{
							events: []*guestproto.JobStatusEvent{terminalEvent(1, 0)},
						}, nil
					},
				},
			}
			binder.guestFor = func(context.Context, *WarmVM) (guestConn, error) { return guest, nil }
			expires := time.Now().Add(time.Minute)
			binder.PrepareRunner("owner/../repo", 42, expires)
			binder.PrepareRunner("owner/repo", 42, expires)
			binder.PrepareRunner("owner/repo", 42, expires)
			synctest.Wait()
			if registrations != 1 || len(guest.runRequests) != 0 {
				t.Fatalf(
					"before dispatch: %d registrations, %d launches",
					registrations,
					len(guest.runRequests),
				)
			}

			_, prepared, err := binder.registrationForJob(t.Context(), "owner", "repo", "slot", 43)
			if err != nil || prepared {
				t.Fatalf("another run got prepared=%v, err=%v", prepared, err)
			}

			err = binder.RunJob(
				t.Context(),
				&WarmVM{Name: "vm"},
				"owner/repo",
				"slot",
				0,
				1,
				101,
				42,
				time.Now(),
			)
			if err != nil {
				t.Fatal(err)
			}

			if len(guest.runRequests) != 1 || guest.runRequests[0].GetJitConfig() != "jit-1" {
				t.Fatal("guest did not receive the reserved registration")
			}

			_, prepared, err = binder.registrationForJob(t.Context(), "owner", "repo", "slot", 42)
			if err != nil || prepared || registrations != 3 {
				t.Fatalf(
					"next job got prepared=%v, err=%v, registrations=%d",
					prepared,
					err,
					registrations,
				)
			}
		},
	)
}

func TestUnusedRegistrationExpiresAfterRenewal(t *testing.T) {
	synctest.Test(
		t,
		func(t *testing.T) {
			var deleted atomic.Int32
			client := runnerTestClient(
				t,
				func(w http.ResponseWriter, r *http.Request) {
					switch r.Method {
					case http.MethodPost:
						_, _ = w.Write(
							[]byte(
								`{"encoded_jit_config":"unused","runner":{"id":17,"name":"unused"}}`,
							),
						)
					case http.MethodDelete:
						if r.URL.Path != "/repos/owner/repo/actions/runners/17" {
							t.Errorf("unexpected delete %s", r.URL.Path)
						}

						deleted.Add(1)
						w.WriteHeader(http.StatusNoContent)
					default:
						t.Errorf("unexpected method %s", r.Method)
					}
				},
			)
			binder := New(&config.Config{RunnerCount: 1}, client, nil)
			binder.PrepareRunner("owner/repo", 42, time.Now().Add(time.Minute))
			synctest.Wait()
			binder.PrepareRunner("owner/repo", 42, time.Now().Add(2*time.Minute))
			<-time.After(time.Minute)
			synctest.Wait()
			if deleted.Load() != 0 {
				t.Fatal("registration expired before renewal deadline")
			}

			<-time.After(time.Minute)
			synctest.Wait()
			if count := deleted.Load(); count != 1 {
				t.Fatalf("deleted %d runners, want 1", count)
			}

			binder.PrepareRunner("owner/repo", 43, time.Now().Add(time.Minute))
			binder.CloseRegistrations()
			if count := deleted.Load(); count != 2 {
				t.Fatalf("shutdown left a registration, deleted %d", count)
			}
		},
	)
}

func TestInFlightPreparationFailureRegistersOnDemand(t *testing.T) {
	synctest.Test(
		t,
		func(t *testing.T) {
			attempts := 0
			release := make(chan struct{})
			client := runnerTestClient(
				t,
				func(w http.ResponseWriter, _ *http.Request) {
					attempts++
					if attempts == 1 {
						<-release
						http.Error(w, "unavailable", http.StatusServiceUnavailable)

						return
					}

					_, _ = w.Write(
						[]byte(`{"encoded_jit_config":"retry","runner":{"id":8,"name":"slot"}}`),
					)
				},
			)
			binder := New(&config.Config{RunnerCount: 1}, client, nil)
			binder.PrepareRunner("owner/repo", 42, time.Now().Add(time.Minute))
			synctest.Wait()
			go func() {
				synctest.Wait()
				close(release)
			}()
			jit, prepared, err := binder.registrationForJob(
				t.Context(),
				"owner",
				"repo",
				"slot",
				42,
			)
			if err != nil || prepared || jit.EncodedJITConfig != "retry" || attempts != 2 {
				t.Fatalf(
					"expected on-demand retry, got prepared=%v, err=%v, attempts=%d",
					prepared,
					err,
					attempts,
				)
			}
		},
	)
}
