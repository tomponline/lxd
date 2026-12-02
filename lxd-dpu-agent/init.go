package main

import (
	"bufio"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"go.yaml.in/yaml/v2"

	"github.com/canonical/lxd/shared/api"
	cli "github.com/canonical/lxd/shared/cmd"
)

// listenAddressKey is the configuration key holding the address the agent
// listens on, matching LXD's own key.
const listenAddressKey = "core.https_address"

// agentConfig is the configuration written by init, in the shape of the
// config section of an LXD preseed.
type agentConfig struct {
	Config map[string]string `yaml:"config"`
}

// runInit configures the agent interactively, or from a preseed read from
// stdin when --preseed is given.
func runInit(stateDir string, defaultAddress string, args []string, stdin io.Reader) error {
	initFlags := flag.NewFlagSet("lxd-dpu-agent init", flag.ContinueOnError)
	preseed := initFlags.Bool("preseed", false, "Configure the agent from a preseed YAML read from stdin")

	err := initFlags.Parse(args)
	if err != nil {
		return err
	}

	if initFlags.NArg() > 0 {
		return fmt.Errorf("Unexpected argument %q", initFlags.Arg(0))
	}

	var address string
	if *preseed {
		address, err = initPreseed(stateDir, stdin)
	} else {
		address, err = initInteractive(stateDir, defaultAddress, stdin)
	}

	if err != nil {
		return err
	}

	fmt.Printf("Configured the agent to listen on %s\n", address)

	return nil
}

// initInteractive asks for the address the agent listens on and saves it.
func initInteractive(stateDir string, defaultAddress string, stdin io.Reader) (string, error) {
	asker := cli.NewAsker(bufio.NewReader(stdin), nil)

	suffix := " (IP:port): "
	if defaultAddress != "" {
		suffix = " [default=" + defaultAddress + "]: "
	}

	question := "What IP address and port should the agent listen on?" + suffix

	address, err := asker.AskString(question, defaultAddress, validateListenAddress)
	if err != nil {
		return "", err
	}

	err = writeConfig(stateDir, address)
	if err != nil {
		return "", err
	}

	return address, nil
}

// initPreseed reads the listen address from an LXD-style preseed on stdin and
// saves it, rejecting unsupported settings.
func initPreseed(stateDir string, stdin io.Reader) (string, error) {
	data, err := io.ReadAll(stdin)
	if err != nil {
		return "", fmt.Errorf("Failed reading the preseed: %w", err)
	}

	preseed := api.InitPreseed{}
	err = yaml.UnmarshalStrict(data, &preseed)
	if err != nil {
		return "", fmt.Errorf("Failed parsing the preseed: %w", err)
	}

	if len(preseed.Node.Networks) > 0 || len(preseed.Node.StoragePools) > 0 || len(preseed.Node.StorageVolumes) > 0 ||
		len(preseed.Node.Profiles) > 0 || len(preseed.Node.Projects) > 0 || preseed.Cluster != nil {
		return "", errors.New("Only config.core.https_address is supported")
	}

	for key := range preseed.Node.Config {
		if key != listenAddressKey {
			return "", fmt.Errorf("Unsupported preseed key %q; only config.core.https_address is supported", "config."+key)
		}
	}

	value, ok := preseed.Node.Config[listenAddressKey]
	if !ok {
		return "", errors.New("Preseed must set config.core.https_address")
	}

	address, ok := value.(string)
	if !ok {
		return "", errors.New("config.core.https_address must be a string")
	}

	err = validateListenAddress(address)
	if err != nil {
		return "", err
	}

	err = writeConfig(stateDir, address)
	if err != nil {
		return "", err
	}

	return address, nil
}

// writeConfig saves the agent configuration in the state directory.
func writeConfig(stateDir string, address string) error {
	err := os.MkdirAll(stateDir, 0700)
	if err != nil {
		return fmt.Errorf("Failed creating state directory: %w", err)
	}

	config := agentConfig{Config: map[string]string{listenAddressKey: address}}
	data, err := yaml.Marshal(config)
	if err != nil {
		return fmt.Errorf("Failed encoding agent configuration: %w", err)
	}

	err = os.WriteFile(filepath.Join(stateDir, configFileName), data, 0600)
	if err != nil {
		return fmt.Errorf("Failed writing agent configuration: %w", err)
	}

	return nil
}
