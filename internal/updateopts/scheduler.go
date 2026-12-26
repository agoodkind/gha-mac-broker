package updateopts

import (
	"context"
	"log/slog"

	"goodkind.io/go-makefile/selfupdate"
)

// StartScheduler runs the automatic update scheduler in the background.
//
// The scheduler installs each verified release and then calls stop. The service
// manager starts the new binary after the broker exits. The run parameter is
// selfupdate.RunScheduler in production.
//
// Example:
//
//	release published: installed, stop called
//	already current:   no change
func StartScheduler(
	ctx context.Context,
	stop func(),
	run func(context.Context, selfupdate.SchedulerHooks),
) {
	go func() {
		defer func() {
			if recovered := recover(); recovered != nil {
				slog.ErrorContext(ctx, "update scheduler panic recovered", "err", recovered)
			}
		}()
		run(ctx, schedulerHooks(stop, slog.Default()))
	}()
}

func schedulerHooks(stop func(), log *slog.Logger) selfupdate.SchedulerHooks {
	return selfupdate.SchedulerHooks{
		Enabled: func() bool { return true },
		Mode:    func() string { return selfupdate.ModeApply },
		Options: func() selfupdate.Options {
			return Options(Overrides{
				Client:      nil,
				InstallPath: "",
				DryRun:      false,
				Log:         log,
			})
		},
		StopForRelaunch: stop,
		Log:             log,
	}
}
