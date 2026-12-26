package runnerpool

import (
	"context"
	"log/slog"
	"strings"

	"goodkind.io/gha-mac-broker/internal/ghapp"
)

// StaleRunnerCleaner lists and deletes GitHub runner registrations.
type StaleRunnerCleaner interface {
	ListInstalledRepos(ctx context.Context) ([]string, error)
	ListRunners(ctx context.Context, repo string) ([]ghapp.Runner, error)
	DeleteRunner(ctx context.Context, repo string, runnerID int64) error
}

func deleteStaleRunners(
	ctx context.Context,
	cleaner StaleRunnerCleaner,
	runnerNamePrefix string,
) {
	totalDeleted := 0
	repos, err := cleaner.ListInstalledRepos(ctx)
	if err != nil {
		slog.WarnContext(ctx, "installed repository list failed; continuing startup", "err", err)

		return
	}

	for _, repo := range repos {
		runners, err := cleaner.ListRunners(ctx, repo)
		if err != nil {
			slog.WarnContext(
				ctx,
				"stale runner list failed; continuing startup",
				"err",
				err,
				"repo",
				repo,
			)

			continue
		}

		for _, runner := range runners {
			if !strings.EqualFold(runner.Status, "offline") {
				continue
			}

			if !strings.HasPrefix(runner.Name, runnerNamePrefix) {
				continue
			}

			if err := cleaner.DeleteRunner(ctx, repo, runner.ID); err != nil {
				slog.WarnContext(
					ctx,
					"stale runner delete failed; continuing startup",
					"err",
					err,
					"repo",
					repo,
					"runner",
					runner.Name,
					"runner_id",
					runner.ID,
				)

				continue
			}

			totalDeleted++
		}
	}

	if totalDeleted > 0 {
		slog.InfoContext(ctx, "stale offline runners deleted", "count", totalDeleted)
	}
}
