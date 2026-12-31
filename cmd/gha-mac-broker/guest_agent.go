package main

import (
	"context"
	"log/slog"
	"net"
	"os"
	"strings"

	"goodkind.io/gha-mac-broker/internal/golden"
	"goodkind.io/gha-mac-broker/internal/guestagent"
)

const (
	guestAgentCredentialEnv = "GHA_GUEST_TOKEN" // #nosec G101 -- environment variable name only.
	guestAgentDefaultPort   = "53931"
	// guestAgentLoopbackHost is the only address the guest agent binds. The broker
	// reaches it over `tart exec` running the guest-dial relay, so the agent never
	// needs a routable interface. Binding loopback also removes the first-boot race
	// where the guest has no private non-loopback address yet and the agent would
	// otherwise exit and rely on a KeepAlive restart.
	guestAgentLoopbackHost = "127.0.0.1"
)

func runGuestAgent(ctx context.Context, args []string) error {
	return guestagent.Run(
		ctx,
		args,
		defaultGuestAgentListenAddr(),
		readGoldenFingerprint(ctx),
		guestAgentCredentialEnv,
	)
}

// defaultGuestAgentListenAddr is the guest agent's listen address when no
// -listen override is given. It binds loopback because the host reaches the
// agent over the tart guest-agent channel, not over the guest's NAT IP.
func defaultGuestAgentListenAddr() string {
	return net.JoinHostPort(guestAgentLoopbackHost, guestAgentDefaultPort)
}

// readGoldenFingerprint reads the baked golden fingerprint the provisioner wrote.
// It is best effort: a golden without the file (or a dev run) simply reports an
// empty fingerprint via Hello rather than failing agent startup.
func readGoldenFingerprint(ctx context.Context) string {
	content, err := os.ReadFile(golden.FingerprintPath)
	if err != nil {
		slog.DebugContext(
			ctx,
			"golden fingerprint file absent; reporting empty",
			"path",
			golden.FingerprintPath,
			"err",
			err,
		)
		return ""
	}
	return strings.TrimSpace(string(content))
}
