package ghapp

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"time"
)

// CancelClosedPullRequestRuns cancels active pull request runs that started
// before their pull request closed, across every installed repository, and
// returns how many it cancelled.
//
// The broker normally cancels these runs when GitHub delivers the pull_request
// closed webhook. This scan covers a delivery that never arrived. Runs that
// started after the close stay, because a workflow can run on the closed event
// and a person can rerun a workflow on a closed pull request. Errors on one
// repository or run are logged and skipped.
//
// Example:
//
//	pull request closed at 06:21:30
//	run 1, started 06:18:45: cancelled
//	run 2, started 06:21:31: kept
func (c *Client) CancelClosedPullRequestRuns(ctx context.Context) (int, error) {
	repos, err := c.ListInstalledRepos(ctx)
	if err != nil {
		slog.ErrorContext(ctx, "ghapp closed pull request scan list repos failed", "err", err)

		return 0, fmt.Errorf("ghapp: list installed repos for closed pull request scan: %w", err)
	}

	cancelled := 0

	for _, repo := range repos {
		repoCancelled, err := c.cancelRepoClosedPullRequestRuns(ctx, repo)
		cancelled += repoCancelled

		if err != nil {
			slog.WarnContext(
				ctx,
				"ghapp closed pull request scan repo failed; continuing",
				"err",
				err,
				"repo",
				repo,
			)
		}
	}

	return cancelled, nil
}

func (c *Client) cancelRepoClosedPullRequestRuns(ctx context.Context, repo string) (int, error) {
	owner, repoName, token, err := c.repoToken(ctx, repo)
	if err != nil {
		return 0, err
	}

	runs, err := c.listActiveRuns(ctx, owner, repoName, token)
	if err != nil {
		return 0, err
	}

	closedAtBySHA := make(map[string]time.Time)
	cancelled := 0

	for _, run := range runs {
		if run.Event != "pull_request" || run.HeadSHA == "" {
			continue
		}

		closedAt, known := closedAtBySHA[run.HeadSHA]
		if !known {
			closedAt, err = c.pullRequestClosedAt(ctx, owner, repoName, token, run)
			if err != nil {
				return cancelled, err
			}

			closedAtBySHA[run.HeadSHA] = closedAt
		}

		if closedAt.IsZero() || !run.RunStartedAt.Before(closedAt) {
			continue
		}

		if c.cancelClosedPullRequestRun(ctx, repo, run, closedAt) {
			cancelled++
		}
	}

	return cancelled, nil
}

func (c *Client) cancelClosedPullRequestRun(
	ctx context.Context,
	repo string,
	run workflowRun,
	closedAt time.Time,
) bool {
	logger := slog.With("repo", repo, "run_id", run.ID, "head_sha", run.HeadSHA)
	if err := c.CancelRun(ctx, repo, run.ID); err != nil {
		logger.WarnContext(
			ctx,
			"ghapp closed pull request scan cancel failed; next scan retries",
			"err",
			err,
		)

		return false
	}

	logger.InfoContext(
		ctx,
		"ghapp scan cancelled run for closed pull request",
		"closed_at",
		closedAt,
	)

	return true
}

// pullRequestClosedAt returns when the last pull request with the run's head
// commit closed. It returns the zero time when any of them is open or when
// GitHub does not list one.
//
// The lookup uses the branch because GitHub's lookup by commit omits pull
// requests that closed without merging.
func (c *Client) pullRequestClosedAt(
	ctx context.Context,
	owner string,
	repoName string,
	token string,
	run workflowRun,
) (time.Time, error) {
	headSHA := run.HeadSHA
	head := run.HeadRepository.Owner.Login + ":" + run.HeadBranch
	path := fmt.Sprintf(
		"/repos/%s/%s/pulls?state=all&head=%s&per_page=%d",
		owner,
		repoName,
		url.QueryEscape(head),
		actionsListPageSize,
	)
	body, err := c.do(ctx, http.MethodGet, path, "token "+token, nil)
	if err != nil {
		slog.ErrorContext(
			ctx,
			"ghapp branch pull requests list failed",
			"err",
			err,
			"repo",
			owner+"/"+repoName,
			"head_sha",
			headSHA,
		)

		return time.Time{}, fmt.Errorf(
			"ghapp: list pull requests for %s/%s@%s: %w",
			owner,
			repoName,
			headSHA,
			err,
		)
	}

	var pulls []branchPullRequest
	if err := json.Unmarshal(body, &pulls); err != nil {
		slog.ErrorContext(
			ctx,
			"ghapp decode branch pull requests failed",
			"err",
			err,
			"repo",
			owner+"/"+repoName,
			"head_sha",
			headSHA,
		)

		return time.Time{}, fmt.Errorf(
			"ghapp: decode pull requests for %s/%s@%s: %w",
			owner,
			repoName,
			headSHA,
			err,
		)
	}

	var closedAt time.Time

	for _, pull := range pulls {
		if pull.Head.SHA != headSHA {
			continue
		}

		if pull.ClosedAt == nil {
			return time.Time{}, nil
		}

		if pull.ClosedAt.After(closedAt) {
			closedAt = *pull.ClosedAt
		}
	}

	return closedAt, nil
}
