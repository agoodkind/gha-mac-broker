// Package broker orchestrates just-in-time runner binds against warm Tart VMs.
// The Binder can clone, boot, and ready a VM (Warm), run a single ephemeral
// GitHub Actions job on it through the in-VM guest agent (RunJob), and tear it
// down (Teardown). Job execution goes over the guest agent's authenticated
// HTTP/2 channel, tunneled through the tart guest-agent exec channel so it needs
// no guest IP, and a broker restart no longer kills a running job: the guest
// keeps the runner alive and the host re-adopts it. The tart-exec control
// channel also handles VM readiness and reading the per-boot guest token.
// BindOnce composes the steps into one synchronous call for the bind CLI. The
// pool drives Warm and Teardown directly; the webhook server drives RunJob.
package broker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect/v2"
	"goodkind.io/gha-mac-broker/internal/clock"
	"goodkind.io/gha-mac-broker/internal/config"
	"goodkind.io/gha-mac-broker/internal/fastpull"
	"goodkind.io/gha-mac-broker/internal/ghapp"
	"goodkind.io/gha-mac-broker/internal/golden"
	"goodkind.io/gha-mac-broker/internal/guestproto"
	"goodkind.io/gha-mac-broker/internal/skopeo"
	"goodkind.io/gha-mac-broker/internal/tart"
)

// readinessTimeout bounds how long to wait for the guest vsock channel and the
// guest agent's Hello after boot.
const readinessTimeout = 90 * time.Second

// readinessInterval is the poll interval while waiting for readiness.
const readinessInterval = 2 * time.Second

// checkAliveTimeout bounds a warm VM liveness probe, one Reattach reconcile
// call, and each adoption Reattach, so one wedged guest cannot park the whole
// pass or block startup adoption. It is a var so tests can shorten it.
var checkAliveTimeout = 15 * time.Second

// drainTimeout bounds the best-effort guest Drain before a VM teardown and the
// recycle/cancel teardown drain, so a dead or unreachable VM cannot spin either
// forever. It is a var so tests can shorten it.
var drainTimeout = 30 * time.Second

// drainReconnectBackoff paces reconnect attempts when a status stream drops
// before its terminal event.
const drainReconnectBackoff = time.Second

// drainIdleTimeout bounds silence on an open status stream. The guest emits a
// heartbeat every heartbeatInterval (10s), so no event for this long means the
// connection is dead or the guest execution is stalled with no terminal coming.
// The drain then gives up and the pool recycles the VM. In-flight work is
// disposable and the CI job retries, so killing a stalled drain is correct. It
// is a var so tests can shorten it.
var drainIdleTimeout = 45 * time.Second

// runLogRetentionAge bounds how long per-VM run logs stay in Library/Logs.
const runLogRetentionAge = 7 * 24 * time.Hour

// hostProtocolMajor is the guest-agent protocol version this host speaks. A
// mismatch means the VM runs an incompatible agent and is skipped.
const hostProtocolMajor = uint32(1)

// HasJobMetadata reports whether an adopted binding names a GitHub job and run.
func (binding SlotBinding) HasJobMetadata() bool {
	return binding.JobID > 0 && binding.RunID > 0
}

// New builds a Binder from its collaborators.
func New(cfg *config.Config, gh *ghapp.Client, vm *tart.Tart) *Binder {
	binder := &Binder{
		cfgMu:       sync.RWMutex{},
		cfg:         cfg,
		gh:          gh,
		vm:          vm,
		goldenMu:    sync.Mutex{},
		goldenCalls: make(map[string]*goldenCall),
		registrations: registrationPool{
			mu:      sync.Mutex{},
			pending: make(map[runKey]*registration),
			workers: sync.WaitGroup{},
			closed:  false,
		},
		ensureGolden: nil,
		dialGuest:    nil,
		guestFor:     nil,
	}
	binder.ensureGolden = binder.defaultEnsureGolden
	binder.dialGuest = newGuestClientAdapter
	binder.guestFor = binder.resolveGuest

	return binder
}

// Reconfigure swaps the config used by future broker operations.
func (b *Binder) Reconfigure(cfg *config.Config) {
	b.cfgMu.Lock()
	defer b.cfgMu.Unlock()
	b.cfg = cfg
}

func (b *Binder) configSnapshot() *config.Config {
	b.cfgMu.RLock()
	defer b.cfgMu.RUnlock()

	return b.cfg
}

// Warm clones the golden image, boots the VM, waits for the tart-exec channel,
// confirms the guest agent answers Hello (caching its endpoint), and verifies
// its slot inventory. On any failure it tears the partial VM down; the caller
// owns teardown only on success.
func (b *Binder) Warm(
	ctx context.Context,
	image string,
	id string,
	slotCount int,
) (*WarmVM, error) {
	slotCount = normalizeSlotCount(slotCount)
	cfg := b.configSnapshot()
	vmName := cfg.Tart.VMNamePrefix + "-" + id
	slog.InfoContext(ctx, "warming vm", "vm", vmName, "image", image, "slot_count", slotCount)

	goldenName, err := b.ensureGoldenDedup(ctx, cfg, image, id)
	if err != nil {
		slog.ErrorContext(ctx, "ensure golden failed", "err", err, "image", image)
		return nil, fmt.Errorf("broker: ensure golden for %s: %w", image, err)
	}

	// Idempotent clone: best-effort delete any pre-existing VM of this exact name
	// before cloning, so the clone self-heals even if the startup sweep missed a
	// VM or a same-instant run-token clash leaves a stale name.
	if err := b.vm.Delete(ctx, vmName); err != nil {
		slog.DebugContext(
			ctx,
			"pre-clone delete returned error (ignored)",
			"err",
			err,
			"vm",
			vmName,
		)
	}

	if err := b.vm.Clone(ctx, goldenName, vmName, false); err != nil {
		slog.ErrorContext(ctx, "clone failed", "err", err, "vm", vmName)
		return nil, fmt.Errorf("broker: clone %s: %w", vmName, err)
	}

	bootCmd := b.bootCommand(ctx, cfg, vmName)
	if err := bootCmd.Start(); err != nil {
		slog.ErrorContext(ctx, "vm boot failed", "err", err, "vm", vmName)
		b.teardown(ctx, vmName)

		return nil, fmt.Errorf("broker: boot %s: %w", vmName, err)
	}

	b.reapBootCommand(context.WithoutCancel(ctx), vmName, bootCmd)

	if err := b.waitForReady(ctx, vmName); err != nil {
		_ = bootCmd.Process.Kill()
		b.teardown(ctx, vmName)

		return nil, err
	}

	// Seed the pool's slot count into the guest before it serves. The guest
	// supervisor waits for this file at startup, then spawns its single worker
	// generation at that count and serves it for the VM's whole life. A
	// jobs_per_vm change recycles the VM to a fresh one seeded with the new count.
	if err := b.seedSlotCount(ctx, vmName, slotCount); err != nil {
		_ = bootCmd.Process.Kill()
		b.teardown(ctx, vmName)

		return nil, err
	}

	vm := &WarmVM{Name: vmName, Image: image, boot: bootCmd, guestMu: sync.Mutex{}, guestConn: nil}
	// Confirm the guest agent is up and cache its endpoint before serving. The
	// guest answers Hello only after it reads the seeded slot count, so a
	// successful resolve here means it is serving the configured slots.
	if _, err := b.guestFor(ctx, vm); err != nil {
		_ = bootCmd.Process.Kill()
		b.teardown(ctx, vmName)

		return nil, err
	}

	return vm, nil
}

// seedSlotCount writes the pool's slot count into the guest's slot-count file
// through a one-shot tart exec, so the guest supervisor reads it at startup and
// serves that count for the VM's whole life. It runs after the exec channel is
// ready and before the guest agent is expected to answer Hello.
func (b *Binder) seedSlotCount(ctx context.Context, vmName string, slotCount int) error {
	if _, err := b.vm.Exec(
		ctx,
		vmName,
		golden.BakedBinaryPath,
		guestWriteSlotsSubcommand,
		strconv.Itoa(slotCount),
	); err != nil {
		slog.ErrorContext(
			ctx,
			"seed slot count failed",
			"err",
			err,
			"vm",
			vmName,
			"slot_count",
			slotCount,
		)

		return fmt.Errorf("broker: seed %d slots on %s: %w", slotCount, vmName, err)
	}

	return nil
}

func (b *Binder) reapBootCommand(
	ctx context.Context,
	vmName string,
	bootCmd *exec.Cmd,
) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer func() {
			if r := recover(); r != nil {
				slog.ErrorContext(
					ctx,
					"vm boot reaper panic recovered",
					"err",
					fmt.Errorf("panic: %v", r),
					"vm",
					vmName,
				)
			}
		}()
		if err := bootCmd.Wait(); err != nil {
			slog.DebugContext(ctx, "vm boot process exited", "err", err, "vm", vmName)
		}
	}()

	return done
}

// RunJob mints a JIT config and runs one ephemeral GitHub Actions job on the
// warm VM through the guest agent. It dispatches the execution, then drains its
// status stream to the terminal result. runnerName is the runner registration
// name. It blocks until the job terminates or the context is canceled.
func (b *Binder) RunJob(
	ctx context.Context,
	vm *WarmVM,
	repo string,
	runnerName string,
	slotIndex int,
	slotCount int,
	jobID int64,
	runID int64,
	_ time.Time,
) error {
	owner, repoName, ok := strings.Cut(repo, "/")
	if !ok {
		return fmt.Errorf("broker: repo must be owner/repo, got %q", repo)
	}

	execID := executionID(repo, runID, jobID)

	client, err := b.guestFor(ctx, vm)
	if err != nil {
		return err
	}

	jitStart := clock.System().Now()
	jit, prepared, err := b.registrationForJob(ctx, owner, repoName, runnerName, runID)
	jitDuration := time.Since(jitStart)
	if err != nil {
		return err
	}

	request := &guestproto.RunJobRequest{
		ExecutionId: execID,
		// slotIndex is a small non-negative slot number, so the conversion is safe.
		Slot:      uint32(slotIndex), // #nosec G115 -- slot index is bounded and non-negative.
		JitConfig: jit.EncodedJITConfig,
		Env:       gitCredentialEnv(),
		Meta: &guestproto.JobMeta{
			Repo:       repo,
			JobId:      jobID,
			RunId:      runID,
			RunnerName: jit.Runner.Name,
		},
	}
	slog.InfoContext(
		ctx,
		"dispatching ephemeral job",
		"repo",
		repo,
		"vm",
		vm.Name,
		"runner",
		jit.Runner.Name,
		"slot",
		slotIndex,
		"execution",
		execID,
	)
	dispatchStart := clock.System().Now()
	response, err := client.RunJob(ctx, request)
	dispatchDuration := time.Since(dispatchStart)
	if err != nil {
		slog.ErrorContext(
			ctx,
			"job dispatch failed",
			"err",
			err,
			"vm",
			vm.Name,
			"slot",
			slotIndex,
			"execution",
			execID,
		)

		return fmt.Errorf("broker: dispatch job on %s: %w", vm.Name, err)
	}

	logRunnerStartup(ctx, request, response, jitDuration, dispatchDuration, prepared)
	switch response.GetOutcome() {
	case guestproto.RunJobResponse_ACCEPTED,
		guestproto.RunJobResponse_ALREADY_RUNNING,
		guestproto.RunJobResponse_ALREADY_COMPLETED:
		// Dispatch has no prior cursor, so replay the stream from the start; an
		// already-running or already-completed execution replays to its terminal.
	case guestproto.RunJobResponse_CONFLICT:
		return fmt.Errorf("broker: guest reported execution conflict for %s on %s", execID, vm.Name)
	case guestproto.RunJobResponse_OUTCOME_UNSPECIFIED:
		return fmt.Errorf(
			"broker: guest returned unspecified outcome for %s on %s",
			execID,
			vm.Name,
		)
	default:
		return fmt.Errorf(
			"broker: guest returned unknown outcome %d for %s on %s",
			response.GetOutcome(),
			execID,
			vm.Name,
		)
	}

	return b.drainJob(ctx, client, execID, 0, vm, slotIndex, slotCount)
}

// ResumeJob re-attaches to an adopted execution and drains it from its cursor,
// so a busy slot inherited across a broker restart resolves to its terminal.
func (b *Binder) ResumeJob(
	ctx context.Context,
	vm *WarmVM,
	executionID string,
	fromCursor uint64,
	slotIndex int,
	slotCount int,
) error {
	client, err := b.guestFor(ctx, vm)
	if err != nil {
		return err
	}

	slog.InfoContext(
		ctx,
		"resuming adopted job",
		"vm",
		vm.Name,
		"slot",
		slotIndex,
		"execution",
		executionID,
		"cursor",
		fromCursor,
	)

	return b.drainJob(ctx, client, executionID, fromCursor, vm, slotIndex, slotCount)
}

type cancelAction int

const (
	cancelNone cancelAction = iota
	cancelDetach
	cancelTeardown
)

// classifyCancel reads the drain context's cancellation cause. A plain
// [context.Canceled] or [context.DeadlineExceeded] is a worker shutdown, so the
// job detaches and is re-adopted later; any custom cause is an explicit recycle
// or cancel-run that must cancel the guest job and drain it to its terminal.
func classifyCancel(ctx context.Context) cancelAction {
	if ctx.Err() == nil {
		return cancelNone
	}

	cause := context.Cause(ctx)
	if cause != nil && !errors.Is(cause, context.Canceled) &&
		!errors.Is(cause, context.DeadlineExceeded) {
		return cancelTeardown
	}

	return cancelDetach
}

// drainJob streams execution status from fromSeq, mirroring log chunks to the
// run log and tracking the cursor so a dropped stream reconnects from where it
// left off. A zero terminal exit maps to nil and a nonzero exit to an error,
// preserving the old run.sh semantics. An expired execution (NotFound) is a
// terminal-unknown outcome that frees the slot, not an error loop. A worker
// shutdown cancel detaches; a recycle or cancel-run cause cancels the guest job
// and keeps draining to the terminal.
func (b *Binder) drainJob(
	ctx context.Context,
	client guestConn,
	execID string,
	fromSeq uint64,
	vm *WarmVM,
	slotIndex int,
	slotCount int,
) error {
	runLog, closeLog := b.openDrainLog(ctx, vm, slotIndex, slotCount)
	defer closeLog()

	cursor := fromSeq
	canceled, err := b.drainToTerminal(ctx, client, execID, vm, runLog, &cursor)
	if !canceled {
		if errors.Is(err, ErrDrainStalled) {
			// A stalled drain is not a terminal job failure. The guest went silent
			// with no terminal, so the pool must recycle the VM rather than free the
			// slot for reuse on a dead or wedged guest.
			return err
		}

		if err != nil {
			// The job reached a terminal with a nonzero exit. Mark it so the pool can
			// tell a terminal job failure (free the slot, keep the VM) from a resume
			// attach or drain failure (recycle the VM).
			return errors.Join(err, ErrJobTerminal)
		}

		return nil
	}

	if classifyCancel(ctx) == cancelDetach {
		slog.DebugContext(
			ctx,
			"detaching drain on worker shutdown",
			"vm",
			vm.Name,
			"execution",
			execID,
		)

		return context.Canceled
	}

	// A recycle or cancel-run cause: cancel the guest job, then drain it to its
	// terminal on a detached, time-bounded context. The timeout guarantees a dead
	// or unreachable VM cannot spin the teardown drain forever, which would leave
	// the slot goroutine hung and block recycle and VM teardown.
	teardownCtx, cancelTeardown := context.WithTimeout(context.WithoutCancel(ctx), drainTimeout)
	defer cancelTeardown()
	if err := client.CancelJob(teardownCtx, execID); err != nil {
		slog.WarnContext(
			ctx,
			"guest cancel job failed",
			"err",
			err,
			"vm",
			vm.Name,
			"execution",
			execID,
		)
	}

	timedOut, drainErr := b.drainToTerminal(teardownCtx, client, execID, vm, runLog, &cursor)
	if timedOut {
		slog.WarnContext(
			ctx,
			"teardown drain timed out; proceeding with recycle",
			"vm",
			vm.Name,
			"execution",
			execID,
		)

		return fmt.Errorf("broker: teardown drain timed out for %s on %s", execID, vm.Name)
	}

	return drainErr
}

// openDrainLog opens the per-slot run log, or a no-op sink when it cannot be
// created, and returns a close function for the caller to defer.
func (b *Binder) openDrainLog(
	ctx context.Context,
	vm *WarmVM,
	slotIndex int,
	slotCount int,
) (*os.File, func()) {
	runLog, logPath, logErr := openRunLog(ctx, vm.Name, slotIndex, slotCount)
	if logErr != nil {
		slog.WarnContext(
			ctx,
			"run log open failed; draining without a log sink",
			"err",
			logErr,
			"vm",
			vm.Name,
			"path",
			logPath,
		)

		return nil, func() {}
	}

	return runLog, func() {
		if err := runLog.Close(); err != nil {
			slog.WarnContext(
				ctx,
				"run log close failed",
				"err",
				err,
				"vm",
				vm.Name,
				"path",
				logPath,
			)
		}
	}
}

// drainToTerminal reconnects from the cursor until the execution reaches a
// terminal result or expires, or ctx is canceled. It reports canceled=true when
// ctx is done so the caller can decide detach versus teardown, and otherwise
// returns the terminal outcome (nil for a zero exit or an expired execution).
func (b *Binder) drainToTerminal(
	ctx context.Context,
	client guestConn,
	execID string,
	vm *WarmVM,
	runLog *os.File,
	cursor *uint64,
) (bool, error) {
	for {
		if contextDone(ctx) {
			return true, nil
		}

		// Each attempt runs on its own child context so the idle watchdog can
		// cancel just this stream read without tearing down the parent drain.
		attemptCtx, cancelAttempt := context.WithCancelCause(ctx)
		stream, err := client.JobStatus(attemptCtx, execID, *cursor)
		if isExecutionNotFound(err) {
			cancelAttempt(nil)
			slog.WarnContext(
				ctx,
				"guest execution not found; freeing slot",
				"vm",
				vm.Name,
				"execution",
				execID,
			)

			return false, nil
		}

		if err != nil {
			cancelAttempt(nil)
			slog.WarnContext(
				ctx,
				"guest job status open failed; retrying",
				"err",
				err,
				"vm",
				vm.Name,
				"execution",
				execID,
			)
			sleepWithContext(ctx, drainReconnectBackoff)
			continue
		}

		terminal, streamErr := drainStream(attemptCtx, cancelAttempt, stream, runLog, cursor)
		_ = stream.Close()
		// Read the cancellation cause before cancelAttempt(nil) overwrites it, so
		// an idle-watchdog timeout is distinguishable from a natural stream end.
		stalled := errors.Is(context.Cause(attemptCtx), errDrainIdle)
		cancelAttempt(nil)
		if terminal != nil {
			return false, terminalToError(terminal, execID, vm)
		}

		if stalled {
			slog.WarnContext(
				ctx,
				"guest status stream stalled; recycling vm",
				"vm",
				vm.Name,
				"execution",
				execID,
				"cursor",
				*cursor,
				"idle_timeout",
				drainIdleTimeout,
			)

			return false, ErrDrainStalled
		}

		if isExecutionNotFound(streamErr) {
			slog.WarnContext(
				ctx,
				"guest execution not found mid-stream; freeing slot",
				"vm",
				vm.Name,
				"execution",
				execID,
			)

			return false, nil
		}

		if contextDone(ctx) {
			return true, nil
		}

		slog.WarnContext(
			ctx,
			"guest status stream dropped before terminal; reconnecting",
			"err",
			streamErr,
			"vm",
			vm.Name,
			"execution",
			execID,
			"cursor",
			*cursor,
		)
		sleepWithContext(ctx, drainReconnectBackoff)
	}
}

// contextDone reports whether ctx has been canceled, as a boolean so cancel
// handling stays out of error-return branches.
func contextDone(ctx context.Context) bool {
	select {
	case <-ctx.Done():
		return true
	default:
		return false
	}
}

// drainStream consumes one status stream, mirroring log chunks to runLog and
// advancing cursor on every event. It returns the terminal result if the stream
// reaches one, or the stream error when it ends early. An idle watchdog cancels
// the attempt context through cancelIdle when no event arrives for
// drainIdleTimeout, so a silent stream cannot block the drain forever. The
// watchdog resets on every event, including the guest's periodic heartbeat, so a
// live job with regular heartbeats never trips it.
func drainStream(
	ctx context.Context,
	cancelIdle context.CancelCauseFunc,
	stream jobStatusStream,
	runLog *os.File,
	cursor *uint64,
) (*guestproto.TerminalResult, error) {
	idle := time.AfterFunc(drainIdleTimeout, func() { cancelIdle(errDrainIdle) })
	defer idle.Stop()

	for {
		event, err := stream.Receive()
		if errors.Is(err, io.EOF) {
			return nil, nil
		}

		if err != nil {
			return nil, fmt.Errorf("broker: guest status stream: %w", err)
		}

		idle.Reset(drainIdleTimeout)
		*cursor = event.GetSequence()
		if chunk := event.GetLog(); chunk != nil && runLog != nil {
			// An evicted (nil-data) chunk is tolerated, not an error.
			if data := chunk.GetData(); len(data) > 0 {
				if _, err := runLog.Write(data); err != nil {
					slog.WarnContext(ctx, "run log write failed", "err", err)
				}
			}
		}

		if result := event.GetResult(); result != nil {
			return result, nil
		}
	}
}

// sleepWithContext sleeps for delay unless ctx is done first.
func sleepWithContext(ctx context.Context, delay time.Duration) {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}

// ErrJobTerminal marks an error that reports a guest job which reached its
// terminal result with a nonzero exit. The pool uses it to tell a normal adopted
// job failure (the job ran to a terminal) from a resume attach or drain failure
// (the inherited execution could never be reached), so it frees the slot instead
// of recycling a healthy VM.
var ErrJobTerminal = errors.New("broker: guest job reached terminal")

// ErrDrainStalled marks a drain that gave up because its status stream went
// silent past drainIdleTimeout with no terminal. The pool recycles the VM on
// this error, tearing down the dead or stalled guest and re-warming clean rather
// than hanging the slot forever.
var ErrDrainStalled = errors.New("broker: guest status stream stalled")

// errDrainIdle is the internal cancellation cause the idle watchdog attaches to
// a drain attempt's context, so drainToTerminal can tell an idle-timeout from a
// worker-shutdown or recycle cancel and return ErrDrainStalled.
var errDrainIdle = errors.New("broker: guest status stream idle timeout")

func terminalToError(terminal *guestproto.TerminalResult, execID string, vm *WarmVM) error {
	if terminal.GetExitCode() == 0 {
		return nil
	}

	return fmt.Errorf(
		"broker: guest job %s on %s exited %d: %s",
		execID,
		vm.Name,
		terminal.GetExitCode(),
		terminal.GetMessage(),
	)
}

func isExecutionNotFound(err error) bool {
	return err != nil && connect.CodeOf(err) == connect.CodeNotFound
}

// executionID is the deterministic id for one workflow job, so a host restart
// recomputes the same id and re-attaches to the running guest execution.
func executionID(repo string, runID int64, jobID int64) string {
	return fmt.Sprintf("%s#%d#%d", repo, runID, jobID)
}

// gitCredentialEnv clears the git credential helper for the runner process tree
// so the Git Credential Manager is never invoked, since its store path can
// deadlock in the headless VM, and keeps a 401 failing fast.
func gitCredentialEnv() map[string]string {
	return map[string]string{
		"GIT_CONFIG_COUNT":    "1",
		"GIT_CONFIG_KEY_0":    "credential.helper",
		"GIT_CONFIG_VALUE_0":  "",
		"GIT_TERMINAL_PROMPT": "0",
	}
}

func openRunLog(
	ctx context.Context,
	vmName string,
	slotIndex int,
	slotCount int,
) (*os.File, string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		slog.WarnContext(ctx, "resolve home dir for run log failed", "err", err, "vm", vmName)
		return nil, "", fmt.Errorf("resolve home dir: %w", err)
	}

	logDir := filepath.Join(home, "Library", "Logs", "gha-mac-broker")
	if err := os.MkdirAll(logDir, 0o700); err != nil {
		slog.WarnContext(ctx, "create run log dir failed", "err", err, "vm", vmName, "path", logDir)
		return nil, logDir, fmt.Errorf("create run log dir: %w", err)
	}

	logName := vmName
	if slotCount > 1 {
		logName = fmt.Sprintf("%s-slot-%d", vmName, slotIndex)
	}

	logPath := filepath.Join(logDir, "run-"+safeLogName(logName)+".log")
	// Truncate rather than append: the pool reuses VM names across jobs, so
	// appending would grow run-<vm>.log without bound and interleave unrelated
	// jobs. Each job replaces the prior, leaving the latest job's output for a
	// post-mortem of a wedge on that VM.
	file, err := os.OpenFile(logPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		slog.WarnContext(ctx, "open run log failed", "err", err, "vm", vmName, "path", logPath)
		return nil, logPath, fmt.Errorf("open run log: %w", err)
	}

	pruneOldRunLogs(logDir, time.Now().Add(-runLogRetentionAge))

	return file, logPath, nil
}

func pruneOldRunLogs(logDir string, cutoff time.Time) {
	entries, err := os.ReadDir(logDir)
	if err != nil {
		return
	}

	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}

		name := entry.Name()
		if !strings.HasPrefix(name, "run-") || !strings.HasSuffix(name, ".log") {
			continue
		}

		info, err := entry.Info()
		if err != nil || !info.ModTime().Before(cutoff) {
			continue
		}

		_ = os.Remove(filepath.Join(logDir, name))
	}
}

func safeLogName(name string) string {
	replacer := strings.NewReplacer("/", "_", "\\", "_")
	return replacer.Replace(name)
}

// Teardown best-effort drains the guest agent so in-flight executions get a
// chance to stop, kills the boot process if running, then stops and deletes the
// VM. It is best effort; errors are logged at Warn.
func (b *Binder) Teardown(ctx context.Context, vm *WarmVM) {
	if client, err := b.guestFor(context.WithoutCancel(ctx), vm); err == nil {
		drainCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), drainTimeout)
		if _, err := client.Drain(drainCtx); err != nil {
			slog.DebugContext(ctx, "guest drain before teardown failed", "err", err, "vm", vm.Name)
		}

		cancel()
	}

	if vm.boot != nil && vm.boot.Process != nil {
		_ = vm.boot.Process.Kill()
	}

	b.teardown(ctx, vm.Name)
}

// CheckAlive verifies that a cached warm VM's guest agent still answers Hello. It
// bounds the probe so one wedged guest cannot park the whole reconcile pass.
func (b *Binder) CheckAlive(ctx context.Context, vm *WarmVM) error {
	ctx, cancel := context.WithTimeout(ctx, checkAliveTimeout)
	defer cancel()
	client, err := b.guestFor(ctx, vm)
	if err != nil {
		slog.WarnContext(ctx, "warm vm guest resolve failed", "err", err, "vm", vm.Name)
		return fmt.Errorf("broker: check alive %s: %w", vm.Name, err)
	}

	if _, err := client.Hello(ctx); err != nil {
		slog.WarnContext(ctx, "warm vm hello probe failed", "err", err, "vm", vm.Name)
		return fmt.Errorf("broker: check alive %s: %w", vm.Name, err)
	}

	return nil
}

// RunningSlots reports which slots have a running guest execution, from a single
// Reattach call per VM. The reap and status paths use it in place of the old
// per-slot pgrep and CPU probes.
func (b *Binder) RunningSlots(ctx context.Context, vm *WarmVM) (map[int]bool, error) {
	ctx, cancel := context.WithTimeout(ctx, checkAliveTimeout)
	defer cancel()
	client, err := b.guestFor(ctx, vm)
	if err != nil {
		slog.WarnContext(ctx, "running slots guest resolve failed", "err", err, "vm", vm.Name)
		return nil, fmt.Errorf("broker: running slots resolve %s: %w", vm.Name, err)
	}

	response, err := client.Reattach(ctx)
	if err != nil {
		slog.WarnContext(ctx, "running slots reattach failed", "err", err, "vm", vm.Name)
		return nil, fmt.Errorf("broker: running slots reattach %s: %w", vm.Name, err)
	}

	running := make(map[int]bool)

	for _, state := range response.GetExecutions() {
		if state.GetRunning() {
			running[int(state.GetSlot())] = true
		}
	}

	return running, nil
}

// List returns the Tart VM names visible to the broker host.
func (b *Binder) List(ctx context.Context) ([]string, error) {
	names, err := b.vm.List(ctx)
	if err != nil {
		slog.WarnContext(ctx, "list tart vms failed", "err", err)
		return nil, fmt.Errorf("broker: list tart vms: %w", err)
	}

	return names, nil
}

// Adopt discovers already-running pool VMs and returns the subset this broker
// should manage. It resolves each VM's guest agent (skipping a VM whose agent is
// dead or incompatible), reads its running executions via Reattach, and marks a
// slot busy when a running execution names it. It does not clone, delete, or
// rewrite runner-slot directories.
func (b *Binder) Adopt(
	ctx context.Context,
	image string,
	slotCount int,
	limit int,
) ([]AdoptedVM, error) {
	// Bound the whole adoption pass so a single frozen guest cannot stall worker
	// startup. Adoption resolves each running VM's guest with a Hello whose own
	// readinessTimeout is 90s, but the host supervisor kills a worker that does
	// not serve within 30s. A frozen guest would then crash-loop the worker and
	// take down the pool. This deadline (below the supervisor's) cancels a stuck
	// Hello, the unreachable candidate is skipped, and the worker serves in time.
	// A whole-pass deadline also stops sequential per-VM waits from multiplying.
	ctx, cancel := context.WithTimeout(ctx, checkAliveTimeout)
	defer cancel()
	entries, err := b.vm.ListVMs(ctx)
	if err != nil {
		slog.WarnContext(ctx, "list tart vms failed", "err", err)
		return nil, fmt.Errorf("broker: list tart vms for adoption: %w", err)
	}

	cfg := b.configSnapshot()
	prefix := cfg.Tart.VMNamePrefix + "-"

	names := make([]string, 0, len(entries))
	stoppedOrphans := make([]string, 0)

	for _, entry := range entries {
		if !strings.HasPrefix(entry.Name, prefix) {
			continue
		}

		if !strings.EqualFold(entry.State, "running") {
			if strings.EqualFold(entry.State, "stopped") {
				stoppedOrphans = append(stoppedOrphans, entry.Name)
			}

			continue
		}

		names = append(names, entry.Name)
	}

	b.reapStoppedOrphans(context.WithoutCancel(ctx), stoppedOrphans)

	sort.Strings(names)
	busyCandidates, idleCandidates := b.adoptionCandidates(ctx, image, names, slotCount)

	selected := make([]adoptionCandidate, 0, len(busyCandidates)+len(idleCandidates))

	addCandidate := func(candidate adoptionCandidate) bool {
		if limit >= 0 && len(selected) >= limit {
			return false
		}

		selected = append(selected, candidate)

		return true
	}
	for _, candidate := range busyCandidates {
		addCandidate(candidate)
	}

	for _, candidate := range idleCandidates {
		if addCandidate(candidate) {
			continue
		}

		b.teardown(context.WithoutCancel(ctx), candidate.vm.Name)
	}

	adopted := make([]AdoptedVM, 0, len(selected))
	for _, candidate := range selected {
		adopted = append(
			adopted,
			AdoptedVM{
				VM:    candidate.vm,
				Slots: candidate.slots,
			},
		)
	}

	return adopted, nil
}

type adoptionCandidate struct {
	vm    *WarmVM
	slots []SlotBinding
}

func (b *Binder) adoptionCandidates(
	ctx context.Context,
	image string,
	names []string,
	slotCount int,
) ([]adoptionCandidate, []adoptionCandidate) {
	busyCandidates := make([]adoptionCandidate, 0, len(names))
	idleCandidates := make([]adoptionCandidate, 0, len(names))
	normalizedSlotCount := normalizeSlotCount(slotCount)

	for _, name := range names {
		vm := &WarmVM{Name: name, Image: image, boot: nil, guestMu: sync.Mutex{}, guestConn: nil}
		client, err := b.guestFor(ctx, vm)
		if err != nil {
			slog.WarnContext(
				ctx,
				"skip running vm adoption after guest resolve failure",
				"err",
				err,
				"vm",
				name,
			)
			continue
		}

		// Bound each adoption Reattach so one unresponsive VM cannot block startup
		// adoption and every following candidate indefinitely.
		reattachCtx, cancelReattach := context.WithTimeout(ctx, checkAliveTimeout)
		response, err := client.Reattach(reattachCtx)
		cancelReattach()
		if err != nil {
			slog.WarnContext(
				ctx,
				"skip running vm adoption after reattach failure",
				"err",
				err,
				"vm",
				name,
			)
			continue
		}

		candidate := adoptionCandidate{
			vm:    vm,
			slots: reattachSlots(response, normalizedSlotCount),
		}
		if len(candidate.slots) > 0 {
			busyCandidates = append(busyCandidates, candidate)
			continue
		}

		idleCandidates = append(idleCandidates, candidate)
	}

	return busyCandidates, idleCandidates
}

// reattachSlots turns a Reattach response into the busy slot bindings for a VM.
// Only running executions occupy a slot; retained terminals do not.
func reattachSlots(response *guestproto.ReattachResponse, slotCount int) []SlotBinding {
	bindings := make([]SlotBinding, 0, slotCount)

	for _, state := range response.GetExecutions() {
		if !state.GetRunning() {
			continue
		}

		slotIndex := int(state.GetSlot())
		if slotIndex < 0 || slotIndex >= slotCount {
			continue
		}

		meta := state.GetMeta()
		bindings = append(
			bindings,
			SlotBinding{
				SlotIndex:      slotIndex,
				Repo:           meta.GetRepo(),
				JobID:          meta.GetJobId(),
				RunID:          meta.GetRunId(),
				ExecutionID:    state.GetExecutionId(),
				ResumeCursor:   state.GetLastSequence(),
				BoundAt:        time.Time{},
				ObservedActive: true,
			},
		)
	}

	return bindings
}

func (b *Binder) ensureGoldenDedup(
	ctx context.Context,
	cfg *config.Config,
	image string,
	id string,
) (string, error) {
	b.goldenMu.Lock()
	if b.goldenCalls == nil {
		b.goldenCalls = make(map[string]*goldenCall)
	}

	if call, ok := b.goldenCalls[image]; ok {
		b.goldenMu.Unlock()
		select {
		case <-call.done:
			return call.goldenName, call.err
		case <-ctx.Done():
			slog.WarnContext(
				ctx,
				"canceled waiting for shared golden ensure",
				"err",
				ctx.Err(),
				"image",
				image,
			)

			return "", fmt.Errorf("wait for golden ensure %s: %w", image, ctx.Err())
		}
	}

	call := &goldenCall{
		done:       make(chan struct{}),
		goldenName: "",
		err:        nil,
	}
	b.goldenCalls[image] = call
	b.goldenMu.Unlock()

	ensureFn := b.ensureGolden
	if ensureFn == nil {
		ensureFn = b.defaultEnsureGolden
	}

	goldenName, err := ensureFn(ctx, cfg, image, id)
	call.goldenName = goldenName
	call.err = err
	close(call.done)

	b.goldenMu.Lock()
	delete(b.goldenCalls, image)
	b.goldenMu.Unlock()

	return goldenName, err
}

func (b *Binder) defaultEnsureGolden(
	ctx context.Context,
	cfg *config.Config,
	image string,
	id string,
) (string, error) {
	opts := []golden.Option{golden.WithGoldenBudget(cfg.Tart.GoldenBudget)}
	if stager := binderFastPullStager(cfg); stager != nil {
		opts = append(opts, golden.WithBaseStager(stager))
	}

	goldenName, err := golden.New(b.vm, opts...).EnsureGolden(
		ctx,
		golden.EnsureOptions{
			Image:         image,
			BuildVM:       golden.NameForImage(image) + "-build-" + id,
			RunnerVersion: "",
		},
	)
	if err != nil {
		slog.ErrorContext(ctx, "default ensure golden failed", "err", err, "image", image)
		return "", fmt.Errorf("ensure golden %s: %w", image, err)
	}

	return goldenName, nil
}

func binderFastPullStager(cfg *config.Config) *fastpull.Stager {
	if cfg == nil || (cfg.Tart.FastPull != nil && !*cfg.Tart.FastPull) {
		return nil
	}

	return fastpull.New(fastpull.Options{
		Copier: skopeo.New("skopeo", cfg.Tart.FastPullParallel),
		Dir:    cfg.Tart.FastPullDir,
	})
}

func (b *Binder) reapStoppedOrphans(ctx context.Context, names []string) {
	reaped := make([]string, 0, len(names))
	for _, name := range names {
		if err := b.vm.Delete(ctx, name); err != nil {
			slog.WarnContext(ctx, "delete stopped orphan vm failed", "err", err, "vm", name)
			continue
		}

		reaped = append(reaped, name)
	}

	if len(reaped) > 0 {
		slog.InfoContext(
			ctx,
			"adoption reaped stopped orphan vms",
			"count",
			len(reaped),
			"vms",
			reaped,
		)
	}
}

// DeleteGolden removes the derived golden for image from disk.
func (b *Binder) DeleteGolden(ctx context.Context, image string) error {
	goldenName := golden.NameForImage(image)
	if err := b.vm.Delete(ctx, goldenName); err != nil {
		slog.WarnContext(
			ctx,
			"delete golden failed",
			"err",
			err,
			"golden",
			goldenName,
			"image",
			image,
		)

		return fmt.Errorf("broker: delete golden %s: %w", goldenName, err)
	}

	return nil
}

// SweepOrphans stops and deletes leftover pool VMs. Startup no longer calls it:
// the pool adopts live VMs instead so broker restarts do not kill jobs. This is
// retained as a manual cleanup primitive for callers that explicitly want VM
// teardown.
func (b *Binder) SweepOrphans(ctx context.Context) {
	names, err := b.vm.List(ctx)
	if err != nil {
		return
	}

	cfg := b.configSnapshot()
	prefix := cfg.Tart.VMNamePrefix + "-"
	swept := 0

	for _, name := range names {
		if !strings.HasPrefix(name, prefix) {
			continue
		}

		slog.DebugContext(ctx, "orphan sweep: tearing down stale vm", "vm", name)
		b.teardown(ctx, name)
		swept++
	}

	if swept > 0 {
		slog.InfoContext(ctx, "orphan sweep complete", "count", swept)
	}
}

// BindOnce clones a warm VM, registers it as an ephemeral runner for repo, runs
// one job, and tears the VM down. id makes the VM and runner names unique.
func (b *Binder) BindOnce(ctx context.Context, repo, id string) error {
	if _, _, ok := strings.Cut(repo, "/"); !ok {
		return fmt.Errorf("broker: repo must be owner/repo, got %q", repo)
	}

	cfg := b.configSnapshot()
	jobsPerVM := normalizedJobsPerVM(cfg)
	vm, err := b.Warm(ctx, cfg.Tart.BaseImage, id, jobsPerVM)
	if err != nil {
		return err
	}
	defer b.Teardown(ctx, vm)

	return b.RunJob(ctx, vm, repo, vm.Name, 0, jobsPerVM, 0, 0, time.Time{})
}
