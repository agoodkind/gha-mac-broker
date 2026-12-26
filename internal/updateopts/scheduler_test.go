package updateopts

import (
	"context"
	"testing"

	"goodkind.io/go-makefile/selfupdate"
)

func TestStartSchedulerAppliesUpdatesAndStopsServeContext(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	captured := make(chan selfupdate.SchedulerHooks, 1)
	StartScheduler(
		ctx,
		cancel,
		func(_ context.Context, hooks selfupdate.SchedulerHooks) {
			captured <- hooks
		},
	)

	hooks := <-captured
	if !hooks.Enabled() || hooks.Mode() != selfupdate.ModeApply {
		t.Fatalf("enabled = %t, mode = %q, want apply", hooks.Enabled(), hooks.Mode())
	}

	if match := hooks.Options().Config.ValidateMatch; match != "gha-mac-broker " {
		t.Fatalf("validate match = %q, want gha-mac-broker", match)
	}

	hooks.StopForRelaunch()

	if ctx.Err() == nil {
		t.Fatal("serve context was not canceled")
	}
}
