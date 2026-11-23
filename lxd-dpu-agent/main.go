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
		ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
		defer stop()

		return serve(ctx, *stateDir, *listenAddress)
	}

	if remaining[0] != "join" {
		return fmt.Errorf("Unknown command %q", remaining[0])
	}

	if len(remaining) != 2 {
		return errors.New("Join requires a token")
	}

	return join(*stateDir, *listenAddress, remaining[1])
}
