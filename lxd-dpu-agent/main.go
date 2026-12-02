package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
)

const defaultStateDir = "/var/snap/lxd-dpu-agent/common"

func main() {
	err := run(os.Args[1:])
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	flags := flag.NewFlagSet("lxd-dpu-agent", flag.ContinueOnError)
	stateDir := flags.String("state-dir", defaultStateDir, "Directory holding the agent certificate, key and state")
	listenAddress := flags.String("listen-address", "", "OAM address the agent serves on and reports to LXD")

	err := flags.Parse(args)
	if err != nil {
		return err
	}

	remaining := flags.Args()
	if len(remaining) == 0 {
		address, err := resolveListenAddress(*stateDir, *listenAddress)
		if err != nil {
			return err
		}

		ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
		defer stop()

		return serve(ctx, *stateDir, address)
	}

	switch remaining[0] {
	case "init":
		return runInit(*stateDir, *listenAddress, remaining[1:], os.Stdin)
	case "join":
		joinFlags := flag.NewFlagSet("join", flag.ContinueOnError)
		force := joinFlags.Bool("force", false, "Re-pair even when the state directory already holds a matching or different association")

		err = joinFlags.Parse(remaining[1:])
		if err != nil {
			return err
		}

		if joinFlags.NArg() != 1 {
			return errors.New("Join requires a token")
		}

		address, err := resolveListenAddress(*stateDir, *listenAddress)
		if err != nil {
			return err
		}

		return join(*stateDir, address, joinFlags.Arg(0), *force)
	default:
		return fmt.Errorf("Unknown command %q", remaining[0])
	}
}
