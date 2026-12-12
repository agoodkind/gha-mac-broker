package ghapp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
)

var errInvalidJob = errors.New("ghapp: invalid workflow job")

type workflowJobStatus string

const (
	jobQueued     workflowJobStatus = "queued"
	jobInProgress workflowJobStatus = "in_progress"
	jobCompleted  workflowJobStatus = "completed"
)

// WorkflowJobStatus returns the status GitHub reports for one workflow job.
//
// A canceled job has status "completed" and conclusion "cancelled".
// If GitHub omits the status or returns a different job, the lookup fails.
//
// Example:
//
//	status, err := client.WorkflowJobStatus(ctx, "agoodkind/lmd", 123)
//	if err != nil {
//		return err
//	}
//	if status == "queued" {
//		slog.InfoContext(ctx, "job still needs a runner")
//	}
func (c *Client) WorkflowJobStatus(ctx context.Context, repo string, jobID int64) (string, error) {
	if jobID <= 0 {
		return "", fmt.Errorf("%w: expected a positive ID, got %d", errInvalidJob, jobID)
	}

	logger := slog.With("repo", repo, "job_id", jobID)

	owner, repoName, token, err := c.repoToken(ctx, repo)
	if err != nil {
		logger.WarnContext(ctx, "ghapp prepare job lookup failed", "err", err)

		return "", fmt.Errorf("ghapp: prepare job lookup %s#%d: %w", repo, jobID, err)
	}

	path := fmt.Sprintf("/repos/%s/%s/actions/jobs/%d", owner, repoName, jobID)
	body, err := c.do(ctx, http.MethodGet, path, "token "+token, nil)
	if err != nil {
		logger.WarnContext(ctx, "ghapp job lookup failed", "err", err)

		return "", fmt.Errorf("ghapp: get job %s#%d: %w", repo, jobID, err)
	}

	var job struct {
		ID     int64             `json:"id"`
		Status workflowJobStatus `json:"status"`
	}

	if err := json.Unmarshal(body, &job); err != nil {
		logger.WarnContext(ctx, "ghapp decode job failed", "err", err)

		return "", fmt.Errorf("ghapp: decode job %s#%d: %w", repo, jobID, err)
	}

	if job.ID != jobID {
		return "", fmt.Errorf("%w: expected %s#%d, got ID %d", errInvalidJob, repo, jobID, job.ID)
	}

	switch job.Status {
	case jobQueued, jobInProgress, jobCompleted:
		return string(job.Status), nil
	default:
		return "", fmt.Errorf("%w: %s#%d has status %q", errInvalidJob, repo, jobID, job.Status)
	}
}
