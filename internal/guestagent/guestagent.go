// Package guestagent adapts the guest execution registry to the generated
// ConnectRPC guest-agent service.
package guestagent

import (
	"context"
	"net/http"
	"sync"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"goodkind.io/gha-mac-broker/internal/clock"
	"goodkind.io/gha-mac-broker/internal/guestexec"
	"goodkind.io/gha-mac-broker/internal/guestproto"
	"goodkind.io/gha-mac-broker/internal/guestproto/guestprotoconnect"
	"goodkind.io/gha-mac-broker/internal/version"
)

const (
	protocolMajor       = uint32(1)
	defaultAgentBuild   = "dev"
	defaultSlotCount    = uint32(1)
	capabilityRunJob    = "run-job"
	capabilityReattach  = "reattach"
	capabilityDrain     = "drain"
	capabilityCancelJob = "cancel-job"
)

var processBootID = generateBootID()

// ChildLauncher launches a runner and records it in the registry, returning the
// admission outcome. It is a test seam: production leaves it nil so RunJob forks
// the runner in-process through Registry.Start, and a test injects a launcher to
// occupy a slot without forking a real process.
type ChildLauncher interface {
	Run(spec guestexec.ExecSpec) (guestexec.Outcome, error)
}

// Options configures the guest-agent service.
type Options struct {
	SlotCount         uint32
	BootID            string
	AgentBuild        string
	GoldenFingerprint string
	ChildLauncher     ChildLauncher
	// SpecBuilder assembles the runner ExecSpec and runs per-slot setup for each
	// RunJob. When nil the handler uses the production runner executor, which
	// clones the runner and applies the configured slot-count isolation.
	SpecBuilder SpecBuilder
}

// Handler implements GuestAgentService over a guest execution registry.
type Handler struct {
	now               func() time.Time
	registry          *guestexec.Registry
	slotCount         uint32
	bootID            string
	agentBuild        string
	goldenFingerprint string
	childLauncher     ChildLauncher
	specBuilder       SpecBuilder
	// slotLocksMu guards slotLocks; each slot lock serializes admission, per-slot
	// prep, and start for one slot, so two concurrent RunJobs for the same slot
	// cannot both run destructive prepareSlot before either records the execution.
	slotLocksMu sync.Mutex
	slotLocks   map[uint32]*sync.Mutex
}

var _ guestprotoconnect.GuestAgentServiceHandler = (*Handler)(nil)

// New returns a registry-backed guest-agent service handler.
func New(registry *guestexec.Registry, options Options) *Handler {
	if registry == nil {
		registry = guestexec.New(guestexec.Options{
			Retention:         0,
			HeartbeatInterval: 0,
		})
	}
	slotCount := options.SlotCount
	if slotCount == 0 {
		slotCount = defaultSlotCount
	}
	bootID := options.BootID
	if bootID == "" {
		bootID = processBootID
	}
	agentBuild := options.AgentBuild
	if agentBuild == "" {
		agentBuild = version.Version
	}
	if agentBuild == "" {
		agentBuild = defaultAgentBuild
	}
	specBuilder := options.SpecBuilder
	if specBuilder == nil {
		specBuilder = newRunnerExecutor(slotCount)
	}
	return &Handler{
		now:               clock.System().Now,
		registry:          registry,
		slotCount:         slotCount,
		bootID:            bootID,
		agentBuild:        agentBuild,
		goldenFingerprint: options.GoldenFingerprint,
		childLauncher:     options.ChildLauncher,
		specBuilder:       specBuilder,
		slotLocksMu:       sync.Mutex{},
		slotLocks:         make(map[uint32]*sync.Mutex),
	}
}

// slotLock returns the lock that serializes admission, prep, and start for slot,
// creating it on first use. The returned lock is stable for the slot's lifetime,
// so every RunJob for that slot contends on the same lock.
func (handler *Handler) slotLock(slot uint32) *sync.Mutex {
	handler.slotLocksMu.Lock()
	defer handler.slotLocksMu.Unlock()
	lock, found := handler.slotLocks[slot]
	if !found {
		lock = &sync.Mutex{}
		handler.slotLocks[slot] = lock
	}
	return lock
}

// NewHTTPHandler mounts a guest-agent service on the generated ConnectRPC path.
func NewHTTPHandler(registry *guestexec.Registry, options Options) http.Handler {
	mux := http.NewServeMux()
	server := connect.NewServer()
	guestprotoconnect.RegisterGuestAgentServiceHandler(server, New(registry, options))
	connecthttp.Mount(mux, server, connecthttp.WithReadMaxBytes(0))
	return mux
}

// Hello returns agent metadata and the current configured slot snapshot.
func (handler *Handler) Hello(
	_ context.Context,
	_ *guestproto.HelloRequest,
) (*guestproto.HelloResponse, error) {
	response := &guestproto.HelloResponse{
		BootId:        handler.bootID,
		AgentBuild:    handler.agentBuild,
		ProtocolMajor: protocolMajor,
		Capabilities: []string{
			capabilityRunJob,
			capabilityReattach,
			capabilityDrain,
			capabilityCancelJob,
		},
		Slots:             handler.slots(),
		GoldenFingerprint: handler.goldenFingerprint,
	}
	return response, nil
}

// RunJob builds the runner ExecSpec through the spec builder, which prepares the
// slot and returns the absolute run.sh launch, then starts or reuses a registry
// execution using the request ID as the idempotency key.
func (handler *Handler) RunJob(
	ctx context.Context,
	request *guestproto.RunJobRequest,
) (*guestproto.RunJobResponse, error) {
	timing := &startupTimer{
		now:     handler.now,
		start:   handler.now(),
		elapsed: 0,
		phases:  make(map[string]int64),
	}
	jobRequest := JobRequest{
		timing:      timing,
		ExecutionID: request.GetExecutionId(),
		Slot:        request.GetSlot(),
		Meta:        protoMetaToExec(request.GetMeta()),
		JitConfig:   request.GetJitConfig(),
		Env:         copyEnvironment(request.GetEnv()),
	}
	// Serialize admission, prep, and start per slot for the whole critical section,
	// so two concurrent RunJobs for the same slot cannot both pass admission and
	// both run destructive prepareSlot before either records the execution. The
	// lock is released on every return path, and never held across the job run.
	slotLock := handler.slotLock(jobRequest.Slot)
	slotLock.Lock()
	defer slotLock.Unlock()
	// Peek admission before any destructive per-slot prep. Build runs prepareSlot,
	// which rm -rf's and re-clones the slot's runner dir, HOME, and keychain, so an
	// idempotent retry of a live execution or a job routed to a busy slot must be
	// rejected here rather than wiping a co-tenant runner out from under it. The
	// authoritative admission still happens under the registry lock at Register.
	admission, admitErr := handler.registry.CheckAdmission(guestexec.ExecSpec{
		ExecutionID: jobRequest.ExecutionID,
		Slot:        jobRequest.Slot,
	})
	if admitErr != nil {
		return nil, mapRegistryError(admitErr)
	}
	if admission != guestexec.OutcomeAccepted {
		response := &guestproto.RunJobResponse{Outcome: outcomeToProto(admission), StartupUs: nil}
		return response, nil
	}
	timing.mark("admission")
	spec, err := handler.specBuilder.Build(ctx, jobRequest)
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err.Error()).WithCause(err)
	}
	timing.mark("build_spec")
	outcome, err := handler.startExecution(spec)
	if err != nil {
		return nil, mapRegistryError(err)
	}
	timing.mark("launch")
	response := &guestproto.RunJobResponse{
		Outcome:   outcomeToProto(outcome),
		StartupUs: timing.phases,
	}
	return response, nil
}

// startExecution forks the runner in-process through the registry, which owns
// the fork, the pipe read ends, and the waitpid loop. A test may inject a
// ChildLauncher to record an execution without forking; production leaves it nil.
func (handler *Handler) startExecution(spec guestexec.ExecSpec) (guestexec.Outcome, error) {
	if handler.childLauncher != nil {
		return handler.childLauncher.Run(spec)
	}
	return handler.registry.Start(spec)
}

// JobStatus streams replayed and live execution events until a terminal result,
// stream cancellation, or registry close.
func (handler *Handler) JobStatus(
	ctx context.Context,
	request *guestproto.JobStatusRequest,
	stream guestprotoconnect.GuestAgentServiceJobStatusServerStream,
) error {
	events, unsubscribe, err := handler.registry.Subscribe(
		request.GetExecutionId(),
		request.GetFromSequence(),
	)
	if err != nil {
		return mapRegistryError(err)
	}
	defer unsubscribe()

	for {
		select {
		case event, ok := <-events:
			if !ok {
				return nil
			}
			protoEvent, terminal := eventToProto(event)
			if sendErr := stream.Send(protoEvent); sendErr != nil {
				return sendErr
			}
			if terminal {
				return nil
			}
		case <-ctx.Done():
			return nil
		}
	}
}

// Reattach returns active and retained executions with their last sequence.
func (handler *Handler) Reattach(
	_ context.Context,
	_ *guestproto.ReattachRequest,
) (*guestproto.ReattachResponse, error) {
	states := handler.registry.List()
	executions := make([]*guestproto.ExecutionState, 0, len(states))
	for _, state := range states {
		executions = append(executions, executionStateToProto(state))
	}
	return &guestproto.ReattachResponse{Executions: executions}, nil
}

// Drain refuses future executions and reports whether the registry is idle.
func (handler *Handler) Drain(
	_ context.Context,
	_ *guestproto.DrainRequest,
) (*guestproto.DrainResponse, error) {
	state := handler.registry.Drain()
	response := &guestproto.DrainResponse{
		Idle:             state.Idle,
		ActiveExecutions: state.ActiveExecutions,
	}
	return response, nil
}

// CancelJob requests process-group cancellation for one execution.
func (handler *Handler) CancelJob(
	_ context.Context,
	request *guestproto.CancelJobRequest,
) (*guestproto.CancelJobResponse, error) {
	if err := handler.registry.Cancel(request.GetExecutionId()); err != nil {
		return nil, mapRegistryError(err)
	}
	return &guestproto.CancelJobResponse{}, nil
}

func (handler *Handler) slots() []*guestproto.SlotInfo {
	activeBySlot := make(map[uint32]string)
	for _, state := range handler.registry.List() {
		if state.Running {
			activeBySlot[state.Slot] = state.ExecutionID
		}
	}
	slots := make([]*guestproto.SlotInfo, 0, handler.slotCount)
	for slot := uint32(0); slot < handler.slotCount; slot++ {
		executionID, busy := activeBySlot[slot]
		slots = append(
			slots,
			&guestproto.SlotInfo{
				Index:       slot,
				Busy:        busy,
				ExecutionId: executionID,
			},
		)
	}
	return slots
}
