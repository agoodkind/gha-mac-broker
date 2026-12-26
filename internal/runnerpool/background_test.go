package runnerpool

import (
	"context"
	"errors"
	"testing"
	"time"

	"goodkind.io/gha-mac-broker/internal/ghapp"
)

type staleRunnerClient struct {
	repos        []string
	listReposErr error
	runners      []ghapp.Runner
	listErr      error
	deleted      []int64
}

func (c *staleRunnerClient) ListInstalledRepos(_ context.Context) ([]string, error) {
	if c.listReposErr != nil {
		return nil, c.listReposErr
	}

	return append([]string(nil), c.repos...), nil
}

func (c *staleRunnerClient) ListRunners(_ context.Context, _ string) ([]ghapp.Runner, error) {
	if c.listErr != nil {
		return nil, c.listErr
	}

	return append([]ghapp.Runner(nil), c.runners...), nil
}

func (c *staleRunnerClient) DeleteRunner(_ context.Context, _ string, runnerID int64) error {
	c.deleted = append(c.deleted, runnerID)

	return nil
}

func TestDeleteStaleRunnersDeletesOfflineRunners(t *testing.T) {
	client := &staleRunnerClient{
		repos: []string{"owner/repo"},
		runners: []ghapp.Runner{
			{ID: 11, Name: "gha-old", Status: "offline", Busy: false},
			{ID: 12, Name: "gha-new", Status: "online", Busy: true},
		},
		listErr: nil,
		deleted: nil,
	}

	deleteStaleRunners(context.Background(), client, "gha")

	if len(client.deleted) != 1 {
		t.Fatalf("deleted runners = %v, want [11]", client.deleted)
	}

	if client.deleted[0] != 11 {
		t.Fatalf("deleted runner = %d, want 11", client.deleted[0])
	}
}

func TestDeleteStaleRunnersOnlyDeletesOfflineRunnersWithConfiguredPrefix(t *testing.T) {
	client := &staleRunnerClient{
		repos: []string{"owner/repo"},
		runners: []ghapp.Runner{
			{ID: 11, Name: "broker-managed-old", Status: "offline", Busy: false},
			{ID: 12, Name: "external-runner", Status: "offline", Busy: false},
			{ID: 13, Name: "broker-managed-new", Status: "online", Busy: true},
		},
		listErr: nil,
		deleted: nil,
	}

	deleteStaleRunners(context.Background(), client, "broker-managed")

	if len(client.deleted) != 1 {
		t.Fatalf("deleted runners = %v, want [11]", client.deleted)
	}

	if client.deleted[0] != 11 {
		t.Fatalf("deleted runner = %d, want 11", client.deleted[0])
	}
}

func TestDeleteStaleRunnersListErrorDoesNotBlockStartup(t *testing.T) {
	client := &staleRunnerClient{
		repos:   []string{"owner/repo"},
		runners: nil,
		listErr: errors.New("github unavailable"),
		deleted: nil,
	}

	deleteStaleRunners(context.Background(), client, "gha")

	if len(client.deleted) != 0 {
		t.Fatalf("deleted runners after list error = %v, want none", client.deleted)
	}
}

func TestDeleteStaleRunnersRepoListErrorDoesNotBlockStartup(t *testing.T) {
	client := &staleRunnerClient{
		repos:        nil,
		listReposErr: errors.New("github unavailable"),
		runners:      nil,
		listErr:      nil,
		deleted:      nil,
	}

	deleteStaleRunners(context.Background(), client, "gha")

	if len(client.deleted) != 0 {
		t.Fatalf("deleted runners after repo list error = %v, want none", client.deleted)
	}
}

// blockingCleaner blocks startup until the test closes release.
type blockingCleaner struct {
	staleRunnerClient

	release chan struct{}
}

func (c *blockingCleaner) ListInstalledRepos(context.Context) ([]string, error) {
	<-c.release

	return nil, nil
}

func TestStartInBackgroundRunsJobQueuedDuringStartup(t *testing.T) {
	runner := newBlockingRunner(1)
	pool := New(
		testOptions(newMutableClock(time.Now()), 1),
		newFakeWarmer(),
		runner,
		newFakeGitHub(),
		nil,
	)
	cleaner := &blockingCleaner{release: make(chan struct{})}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	pool.StartInBackground(ctx, func() { t.Error("startup aborted") }, cleaner, "gha")

	if err := pool.Enqueue(ctx, Job{Repo: "owner/repo", JobID: 7, RunID: 70}); err != nil {
		t.Fatalf("Enqueue() during startup: %v", err)
	}

	if snapshot := pool.Snapshot(); !snapshot.Starting || snapshot.Ready {
		t.Fatalf("snapshot during startup = %+v, want Starting and not Ready", snapshot)
	}

	close(cleaner.release)
	waitStarted(t, runner)

	if pool.Snapshot().Starting {
		t.Fatal("snapshot still reports Starting after the job started")
	}

	runner.Release()
	cancel()
	pool.Shutdown(context.Background())
}
