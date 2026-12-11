package cli_test

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"goodkind.io/gha-mac-broker/internal/cli"
)

func TestRouterDispatchesRegisteredCommand(t *testing.T) {
	t.Parallel()

	var stdout bytes.Buffer
	var gotArgs []string
	usageCalled := false

	router := cli.NewRouter(func() { usageCalled = true }, &stdout)
	cli.Register(
		router,
		"cas-proxy",
		func(_ context.Context, args []string) error {
			gotArgs = slices.Clone(args)

			return nil
		},
	)

	exitCode := router.Run([]string{"gha-mac-broker", "cas-proxy", "-socket", "/tmp/cas.sock"})
	if exitCode != 0 {
		t.Fatalf("exitCode = %d, want 0", exitCode)
	}

	if usageCalled {
		t.Fatal("usage was called for a registered command")
	}

	wantArgs := []string{"-socket", "/tmp/cas.sock"}
	if !slices.Equal(gotArgs, wantArgs) {
		t.Fatalf("args = %v, want %v", gotArgs, wantArgs)
	}
}

func TestRouterMissingAndUnknownCommandReturnUsageExitCode(t *testing.T) {
	t.Parallel()

	var stdout bytes.Buffer
	usageCount := 0

	router := cli.NewRouter(func() { usageCount++ }, &stdout)

	if code := router.Run([]string{"gha-mac-broker"}); code != 2 {
		t.Fatalf("missing command exitCode = %d, want 2", code)
	}

	if code := router.Run([]string{"gha-mac-broker", "unknown"}); code != 2 {
		t.Fatalf("unknown command exitCode = %d, want 2", code)
	}

	if usageCount != 2 {
		t.Fatalf("usageCount = %d, want 2", usageCount)
	}
}

func TestRouterCommandFailureReturnsExitCodeOne(t *testing.T) {
	t.Parallel()

	var stdout bytes.Buffer
	router := cli.NewRouter(func() {}, &stdout)
	cli.Register(
		router,
		"fail",
		func(_ context.Context, _ []string) error {
			return errors.New("boom")
		},
	)

	if code := router.Run([]string{"gha-mac-broker", "fail"}); code != 1 {
		t.Fatalf("exitCode = %d, want 1", code)
	}
}

func TestRouterVersionPrintsBrokerBanner(t *testing.T) {
	t.Parallel()

	type customCommand string
	const versionCmd customCommand = "version"

	var stdout bytes.Buffer
	router := cli.NewRouter(func() {}, &stdout)
	cli.RegisterVersion(router, versionCmd)

	if code := router.Run([]string{"gha-mac-broker", "version"}); code != 0 {
		t.Fatalf("exitCode = %d, want 0", code)
	}

	if !strings.HasPrefix(stdout.String(), "gha-mac-broker ") {
		t.Fatalf("stdout = %q, want prefix %q", stdout.String(), "gha-mac-broker ")
	}
}
