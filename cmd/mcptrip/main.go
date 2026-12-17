// Command mcptrip is a security scanner and fuzzer for MCP servers.
package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
)

const usage = `usage: mcptrip <command> [arguments]

commands:
  tap    proxy an MCP stdio server and record every frame to a .jsonl trace

Run "mcptrip <command> -h" for command flags.
`

func main() {
	os.Exit(run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
}

func run(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprint(stderr, usage)
		return 2
	}
	switch args[0] {
	case "tap":
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		// Unhandled SIGPIPE on a closed stdout would kill tap before it tears
		// down the server's group. Notify, unlike Ignore, is not inherited
		// across exec.
		sigpipe := make(chan os.Signal, 1)
		signal.Notify(sigpipe, syscall.SIGPIPE)
		defer signal.Stop(sigpipe)
		return runTap(ctx, args[1:], stdin, stdout, stderr)
	case "-h", "-help", "--help", "help":
		fmt.Fprint(stdout, usage)
		return 0
	default:
		fmt.Fprintf(stderr, "mcptrip: unknown command %q\n\n%s", args[0], usage)
		return 2
	}
}
