package ghapp

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
)

// ListQueuedPoolJobs returns workflow jobs currently queued on any label in
// poolLabels across repos.
//
// When repos is empty, ListQueuedPoolJobs queries ListInstalledRepos to
// discover repositories for the GitHub App installation. For each repository,
// it inspects both queued and in-progress workflow runs and collects every
// queued job whose label list matches poolLabels case-insensitively. Errors
// on individual repositories are logged and skipped so one repository failure
// does not block sweeping other repositories.
//
// Example:
//
//	// Run 101 has two queued jobs: ubuntu-latest (ignored) and agk-local-macos-26 (returned).
//	jobs, err := client.ListQueuedPoolJobs(ctx, []string{"agoodkind/lmd"}, []string{"agk-local-macos-26"})
//	if err != nil {
//		return err
//	}
//	// jobs == []QueuedPoolJob{{Repo: "agoodkind/lmd", RunID: 101, JobID: 1002, Labels: ["agk-local-macos-26"]}}
func (c *Client) ListQueuedPoolJobs(
	ctx context.Context,
	repos []string,
	poolLabels []string,
) ([]QueuedPoolJob, error) {
	if len(poolLabels) == 0 {
		return nil, nil
	}

	targetRepos := repos
	if len(targetRepos) == 0 {
		installed, err := c.ListInstalledRepos(ctx)
		if err != nil {
			slog.ErrorContext(ctx, "ghapp queued pool sweep list repos failed", "err", err)

			return nil, fmt.Errorf("ghapp: list installed repos for queued pool sweep: %w", err)
		}

		targetRepos = installed
	}

	var result []QueuedPoolJob

	for _, repo := range targetRepos {
		repoJobs, err := c.listRepoQueuedPoolJobs(ctx, repo, poolLabels)
		if err != nil {
			slog.WarnContext(
				ctx,
				"ghapp queued pool sweep repo failed; continuing",
				"err",
				err,
				"repo",
				repo,
			)

			continue
		}

		result = append(result, repoJobs...)
	}

	return result, nil
}

func (c *Client) listRepoQueuedPoolJobs(
	ctx context.Context,
	repo string,
	poolLabels []string,
) ([]QueuedPoolJob, error) {
	owner, repoName, ok := strings.Cut(repo, "/")
	if !ok || owner == "" || repoName == "" {
		slog.WarnContext(ctx, "ghapp queued pool sweep skipping malformed repo", "repo", repo)

		return nil, nil
	}

	_, _, token, err := c.repoToken(ctx, repo)
	if err != nil {
		return nil, fmt.Errorf("ghapp: repo token for queued pool sweep %s: %w", repo, err)
	}

	runIDs, err := c.listActivePoolCandidateRunIDs(ctx, owner, repoName, token)
	if err != nil {
		return nil, err
	}

	var jobs []QueuedPoolJob

	for _, runID := range runIDs {
		runJobs, err := c.collectQueuedPoolJobsForRun(
			ctx,
			owner,
			repoName,
			token,
			runID,
			poolLabels,
		)
		if err != nil {
			return nil, err
		}

		jobs = append(jobs, runJobs...)
	}

	return jobs, nil
}

func (c *Client) listActivePoolCandidateRunIDs(
	ctx context.Context,
	owner string,
	repoName string,
	token string,
) ([]int64, error) {
	seen := make(map[int64]struct{})
	var runIDs []int64

	for _, status := range []string{"queued", "in_progress"} {
		ids, err := c.listRunsByStatus(ctx, owner, repoName, token, status)
		if err != nil {
			return nil, err
		}

		for _, runID := range ids {
			if _, exists := seen[runID]; exists {
				continue
			}

			seen[runID] = struct{}{}
			runIDs = append(runIDs, runID)
		}
	}

	return runIDs, nil
}

func (c *Client) listRunsByStatus(
	ctx context.Context,
	owner string,
	repoName string,
	token string,
	status string,
) ([]int64, error) {
	var runIDs []int64

	for page := 1; ; page++ {
		path := fmt.Sprintf(
			"/repos/%s/%s/actions/runs?status=%s&per_page=%d&page=%d",
			owner,
			repoName,
			status,
			actionsListPageSize,
			page,
		)
		body, err := c.do(ctx, http.MethodGet, path, "token "+token, nil)
		if err != nil {
			slog.ErrorContext(
				ctx,
				"ghapp runs by status list failed",
				"err",
				err,
				"repo",
				owner+"/"+repoName,
				"status",
				status,
				"page",
				page,
			)

			return nil, fmt.Errorf(
				"ghapp: list %s runs %s/%s page %d: %w",
				status,
				owner,
				repoName,
				page,
				err,
			)
		}

		var out inProgressRunsResponse
		if err := json.Unmarshal(body, &out); err != nil {
			slog.ErrorContext(
				ctx,
				"ghapp decode runs by status failed",
				"err",
				err,
				"repo",
				owner+"/"+repoName,
				"status",
				status,
				"page",
				page,
			)

			return nil, fmt.Errorf(
				"ghapp: decode %s runs %s/%s page %d: %w",
				status,
				owner,
				repoName,
				page,
				err,
			)
		}

		for _, run := range out.WorkflowRuns {
			runIDs = append(runIDs, run.ID)
		}

		if len(out.WorkflowRuns) == 0 || len(runIDs) >= out.TotalCount {
			return runIDs, nil
		}
	}
}

func (c *Client) collectQueuedPoolJobsForRun(
	ctx context.Context,
	owner string,
	repoName string,
	token string,
	runID int64,
	poolLabels []string,
) ([]QueuedPoolJob, error) {
	collected := 0
	repo := owner + "/" + repoName
	var matched []QueuedPoolJob

	for page := 1; ; page++ {
		path := fmt.Sprintf(
			"/repos/%s/%s/actions/runs/%d/jobs?per_page=%d&page=%d",
			owner,
			repoName,
			runID,
			actionsListPageSize,
			page,
		)
		body, err := c.do(ctx, http.MethodGet, path, "token "+token, nil)
		if err != nil {
			slog.ErrorContext(
				ctx,
				"ghapp queued run jobs list failed",
				"err",
				err,
				"repo",
				repo,
				"run_id",
				runID,
				"page",
				page,
			)

			return nil, fmt.Errorf(
				"ghapp: list queued jobs for run %s#%d page %d: %w",
				repo,
				runID,
				page,
				err,
			)
		}

		var out queuedRunJobsResponse
		if err := json.Unmarshal(body, &out); err != nil {
			slog.ErrorContext(
				ctx,
				"ghapp decode queued run jobs failed",
				"err",
				err,
				"repo",
				repo,
				"run_id",
				runID,
				"page",
				page,
			)

			return nil, fmt.Errorf(
				"ghapp: decode queued jobs for run %s#%d page %d: %w",
				repo,
				runID,
				page,
				err,
			)
		}

		for _, job := range out.Jobs {
			if job.Status == "queued" && hasAnyLabel(job.Labels, poolLabels) {
				matched = append(
					matched,
					QueuedPoolJob{
						Repo:      repo,
						RunID:     runID,
						JobID:     job.ID,
						Labels:    append([]string(nil), job.Labels...),
						CreatedAt: job.CreatedAt,
					},
				)
			}
		}

		collected += len(out.Jobs)
		if len(out.Jobs) == 0 || collected >= out.TotalCount {
			return matched, nil
		}
	}
}

func hasAnyLabel(jobLabels []string, poolLabels []string) bool {
	for _, jobLabel := range jobLabels {
		for _, poolLabel := range poolLabels {
			if strings.EqualFold(jobLabel, poolLabel) {
				return true
			}
		}
	}

	return false
}
