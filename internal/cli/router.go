// Package cli dispatches top-level gha-mac-broker subcommands from main.
package cli

import (
	"context"
	"fmt"
	"io"
	"log/slog"

	"goodkind.io/gha-mac-broker/internal/version"
)

const (
	minCommandArgs = 2
	exitOK         = 0
	exitFailure    = 1
	exitUsage      = 2
)

// Handler executes one broker subcommand with its remaining CLI arguments.
type Handler func(ctx context.Context, args []string) error

// Router maps subcommand names to handlers and executes process invocations.
type Router struct {
	handlers map[string]Handler
	usage    func()
	stdout   io.Writer
}

// NewRouter creates a subcommand router with a usage printer and stdout.
//
// Call Register and RegisterVersion to attach subcommands before calling Run.
//
// Example:
//
//	router := cli.NewRouter(usage, os.Stdout)
//	cli.RegisterVersion(router, "version")
//	if code := router.Run([]string{"gha-mac-broker", "version"}); code != 0 {
//		os.Exit(code)
//	}
func NewRouter(usage func(), stdout io.Writer) *Router {
	return &Router{
		handlers: make(map[string]Handler),
		usage:    usage,
		stdout:   stdout,
	}
}

// Register binds name to handler on router.
//
// Register accepts any string-based type so callers can pass typed command
// constants or plain strings without casting at the entry point.
//
// Example:
//
//	var out bytes.Buffer
//	router := cli.NewRouter(func() {}, &out)
//	cli.Register(router, "status", statusHandler)
//	code := router.Run([]string{"gha-mac-broker", "status"})
//	// Result: code is 0 when statusHandler succeeds.
func Register[Name ~string](router *Router, name Name, handler Handler) {
	router.handlers[string(name)] = handler
}

// RegisterVersion binds name to the built-in version printer on router.
//
// The handler writes the broker version and commit string to router stdout.
//
// Example:
//
//	var out bytes.Buffer
//	router := cli.NewRouter(func() {}, &out)
//	cli.RegisterVersion(router, "version")
//	code := router.Run([]string{"gha-mac-broker", "version"})
//	// Output: "gha-mac-broker <version> (<commit>)\n"
func RegisterVersion[Name ~string](router *Router, name Name) {
	Register(
		router,
		name,
		func(ctx context.Context, _ []string) error {
			if _, err := fmt.Fprintf(
				router.stdout,
				"gha-mac-broker %s (%s)\n",
				version.Version,
				version.Commit,
			); err != nil {
				slog.ErrorContext(ctx, "write version failed", "err", err)

				return fmt.Errorf("write version: %w", err)
			}

			return nil
		},
	)
}

// Run dispatches args to the matching registered subcommand.
//
// Run returns 2 after printing usage when the command is absent or unknown,
// returns 1 after logging when the handler fails, and returns 0 on success.
//
// Example:
//
//	router := cli.NewRouter(usage, os.Stdout)
//	cli.RegisterVersion(router, "version")
//	os.Exit(router.Run(os.Args))
func (router *Router) Run(args []string) int {
	ctx := context.Background()
	slog.LogAttrs(ctx, slog.LevelInfo, "gha-mac-broker invocation", version.Attrs()...)

	if len(args) < minCommandArgs {
		router.usage()

		return exitUsage
	}

	handler, ok := router.handlers[args[1]]
	if !ok {
		router.usage()

		return exitUsage
	}

	if err := handler(ctx, args[2:]); err != nil {
		slog.ErrorContext(ctx, "command failed", "err", err)

		return exitFailure
	}

	return exitOK
}
