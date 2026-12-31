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

func TestRunJobReportsFirstAndReusedSlotTimings(t *testing.T) {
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
	run := func(id string) map[string]int64 {
		t.Helper()
		reply, err := handler.RunJob(t.Context(), &guestproto.RunJobRequest{ExecutionId: id})
		if err != nil {
			t.Fatal(err)
		}
		return reply.GetStartupUs()
	}
	first := run("first")
	if first["brew_update_failed"] != 20000 || first["brew_retry_wait"] != brewRefreshRetryDelay.Microseconds() ||
		first["brew_update"] != 20000 || first["runner_copy"] != 7000 || first["launch"] != 4000 {
		t.Fatalf("unexpected first launch timings: %v", first)
	}
	reused := run("second")
	for _, phase := range []string{
		"brew_update",
		"brew_update_failed",
		"brew_retry_wait",
		"runner_copy",
	} {
		if _, found := reused[phase]; found {
			t.Fatalf("reused slot reported %s: %v", phase, reused)
		}
	}
	if _, cached := reused["brew_cached"]; !cached || reused["launch"] != 4000 {
		t.Fatalf("unexpected second launch timings: %v", reused)
	}
}
