package guestagent

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"goodkind.io/gha-mac-broker/internal/guestsupervisor"
	"goodkind.io/gha-mac-broker/internal/guesttransport"
)

const slotCountAwaitTimeout = 180 * time.Second

var errSlotCount = errors.New("guest-agent requires a positive uint32 slot count")

// Run starts a guest agent and serves jobs after VM preparation.
//
// The host supplies a slot count over Tart during boot. A standalone
// agent uses its command-line count when the host does not seed a value.
//
// Example arguments for a two-slot guest:
//
//	["-slots", "2"]
func Run(ctx context.Context, args []string, defaultAddr, fingerprint, bootTokenEnv string) error {
	flags := flag.NewFlagSet("guest-agent", flag.ExitOnError)
	listenAddr := flags.String("listen", "", "listen address (default: loopback on port 53931)")
	slotCount := flags.Uint("slots", 1, "number of guest execution slots")
	if err := flags.Parse(args); err != nil {
		slog.ErrorContext(ctx, "guest-agent flag parse failed", "err", err)

		return fmt.Errorf("guest-agent flags: %w", err)
	}

	if *slotCount == 0 || *slotCount > uint(^uint32(0)) {
		return errSlotCount
	}

	// Keep authentication stable if launchd restarts this agent.
	token, err := guestsupervisor.EnsureBootToken(
		os.Getenv(bootTokenEnv),
		guestsupervisor.TokenPath,
	)
	if err != nil {
		slog.ErrorContext(ctx, "guest-agent boot token unavailable", "err", err)

		return fmt.Errorf("guest-agent resolve token: %w", err)
	}

	ctx, stop := signal.NotifyContext(ctx, syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	slots := guestsupervisor.AwaitSlotCount(
		ctx,
		guestsupervisor.SlotCountPath,
		slotCountAwaitTimeout,
		uint32(*slotCount),
	)
	address := *listenAddr
	if address == "" {
		address = defaultAddr
	}

	var config net.ListenConfig
	listener, err := config.Listen(ctx, "tcp", address)
	if err != nil {
		slog.ErrorContext(ctx, "guest-agent listen failed", "addr", address, "err", err)

		return fmt.Errorf("guest-agent listen %q: %w", address, err)
	}

	handler, err := NewHTTPHandler(
		ctx,
		nil,
		Options{
			SlotCount:         slots,
			BootID:            "",
			AgentBuild:        "",
			GoldenFingerprint: fingerprint,
			ChildLauncher:     nil,
			SpecBuilder:       nil,
		},
	)
	if err != nil {
		_ = listener.Close()
		slog.ErrorContext(ctx, "guest-agent warmup failed", "err", err)

		return fmt.Errorf("start guest agent: %w", err)
	}

	slog.InfoContext(
		ctx,
		"guest agent starting",
		"addr",
		listener.Addr().String(),
		"slot_count",
		slots,
	)
	if err := guesttransport.Serve(
		ctx,
		listener,
		handler,
		token,
	); err != nil && !errors.Is(err, context.Canceled) {
		slog.ErrorContext(ctx, "guest-agent serve failed", "err", err)

		return fmt.Errorf("guest-agent: %w", err)
	}

	return nil
}
