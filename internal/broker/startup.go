package broker

import (
	"context"
	"log/slog"
	"time"

	"goodkind.io/gha-mac-broker/internal/guestproto"
)

// Host dispatch includes guest setup, launch, and RPC round-trip overhead.
// Older guests omit phase timings, so only report their host measurements.
func logRunnerStartup(
	ctx context.Context,
	request *guestproto.RunJobRequest,
	response *guestproto.RunJobResponse,
	jit time.Duration,
	dispatch time.Duration,
	prepared bool,
) {
	logger := slog.With(
		"execution",
		request.GetExecutionId(),
		"job_id",
		request.GetMeta().GetJobId(),
		"slot",
		request.GetSlot(),
		"runner",
		request.GetMeta().GetRunnerName(),
		"outcome",
		response.GetOutcome().String(),
		"jit_prepared",
		prepared,
		"jit_us",
		jit.Microseconds(),
		"dispatch_us",
		dispatch.Microseconds(),
	)
	if phases := response.GetStartupUs(); len(phases) != 0 {
		var total int64

		for _, duration := range phases {
			total += duration
		}

		logger = logger.With("guest_us", total, "phases_us", phases)
	}

	logger.InfoContext(ctx, "runner startup")
}
