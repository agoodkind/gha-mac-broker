package guestagent

import (
	"context"
	"errors"
	"testing"
	"time"

	"goodkind.io/gha-mac-broker/internal/guestexec"
	"goodkind.io/gha-mac-broker/internal/guestproto"
)

type timedLauncher struct {
	instant time.Time
}

func (launcher *timedLauncher) Run(guestexec.ExecSpec) (guestexec.Outcome, error) {
	launcher.instant = launcher.instant.Add(4 * time.Millisecond)
	return guestexec.OutcomeAccepted, nil
}

func TestWarmupTimingsStayOutOfJobDispatch(t *testing.T) {
	launcher := &timedLauncher{}
	executor, commands := newTestExecutor(t, t.TempDir(), 1)
	executor.lookBrew = func() bool { return true }
	executor.sleep = func(context.Context) {
		launcher.instant = launcher.instant.Add(brewRefreshRetryDelay)
	}
	commands.responder = func(name string, _ []string) (string, error) {
		switch name {
		case "brew":
			launcher.instant = launcher.instant.Add(20 * time.Millisecond)
			if commands.count("brew") == 1 {
				return "already locked", errors.New("brew lock")
			}
		case "cp":
			launcher.instant = launcher.instant.Add(7 * time.Millisecond)
		}
		return "", nil
	}
	handler := New(nil, Options{SpecBuilder: executor, ChildLauncher: launcher})
	handler.now = func() time.Time { return launcher.instant }
	if err := handler.warmup(t.Context()); err != nil {
		t.Fatal(err)
	}
	hello, err := handler.Hello(t.Context(), &guestproto.HelloRequest{})
	if err != nil {
		t.Fatal(err)
	}
	warm := hello.GetWarmupUs()
	if warm["brew_update_failed"] != 20000 || warm["brew_retry_wait"] != brewRefreshRetryDelay.Microseconds() ||
		warm["brew_update"] != 20000 || warm["runner_copy"] != 7000 {
		t.Fatalf("unexpected warmup timings: %v", warm)
	}
	run := func(id string) map[string]int64 {
		t.Helper()
		reply, err := handler.RunJob(t.Context(), &guestproto.RunJobRequest{ExecutionId: id})
		if err != nil {
			t.Fatal(err)
		}
		return reply.GetStartupUs()
	}
	for _, id := range []string{"first", "second"} {
		phases := run(id)
		if len(phases) != 3 || phases["launch"] != 4000 {
			t.Fatalf("%s job expected only admission, spec and launch: %v", id, phases)
		}
	}
	if commands.count("brew") != 2 || commands.count("cp") != 1 {
		t.Fatal("job repeated VM preparation")
	}
}

func TestRunnerCopyFailurePreventsReadiness(t *testing.T) {
	executor, commands := newTestExecutor(t, t.TempDir(), 2)
	copyError := errors.New("copy failed")
	commands.responder = func(name string, _ []string) (string, error) {
		if name == "cp" && commands.count("cp") == 2 {
			return "", copyError
		}
		return "", nil
	}
	handler, err := NewHTTPHandler(t.Context(), nil, Options{SlotCount: 2, SpecBuilder: executor})
	if handler != nil || !errors.Is(err, copyError) {
		t.Fatalf("failed second slot returned handler %v and error %v", handler, err)
	}
}
