package main

import (
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/spf13/cobra"
	yaml "go.yaml.in/yaml/v2"

	"github.com/canonical/lxd/shared/api"
	cli "github.com/canonical/lxd/shared/cmd"
)

type cmdClusterConstituent struct {
	global  *cmdGlobal
	cluster *cmdCluster
}

func (c *cmdClusterConstituent) command() *cobra.Command {
	cmd := &cobra.Command{}
	cmd.Use = usage("constituent")
	cmd.Short = "Manage cluster constituents"
	cmd.Long = cli.FormatSection("Description", cmd.Short)

	constituentAddCmd := cmdClusterConstituentAdd{global: c.global, cluster: c.cluster}
	cmd.AddCommand(constituentAddCmd.command())

	constituentListCmd := cmdClusterConstituentList{global: c.global, cluster: c.cluster}
	cmd.AddCommand(constituentListCmd.command())

	constituentShowCmd := cmdClusterConstituentShow{global: c.global, cluster: c.cluster}
	cmd.AddCommand(constituentShowCmd.command())

	constituentSetCmd := cmdClusterConstituentSet{global: c.global, cluster: c.cluster}
	cmd.AddCommand(constituentSetCmd.command())

	constituentUnsetCmd := cmdClusterConstituentUnset{global: c.global, cluster: c.cluster}
	cmd.AddCommand(constituentUnsetCmd.command())

	constituentRemoveCmd := cmdClusterConstituentRemove{global: c.global, cluster: c.cluster}
	cmd.AddCommand(constituentRemoveCmd.command())

	// Workaround for subcommand usage errors. See: https://github.com/spf13/cobra/issues/706
	cmd.Args = cobra.NoArgs
	cmd.Run = func(cmd *cobra.Command, args []string) { _ = cmd.Usage() }

	return cmd
}

// Add.
type cmdClusterConstituentAdd struct {
	global  *cmdGlobal
	cluster *cmdCluster

	flagType string
}

func (c *cmdClusterConstituentAdd) command() *cobra.Command {
	cmd := &cobra.Command{}
	cmd.Use = usage("add", "[<remote>:]<name>")
	cmd.Short = "Request a join token for a cluster constituent"
	cmd.Long = cli.FormatSection("Description", cmd.Short)
	cmd.Flags().StringVar(&c.flagType, "type", api.ConstituentTypeDPU, cli.FormatStringFlagLabel("Constituent type (dpu)"))

	cmd.RunE = c.run

	cmd.ValidArgsFunction = func(cmd *cobra.Command, args []string, toComplete string) ([]string, cobra.ShellCompDirective) {
		if len(args) == 0 {
			return c.global.cmpRemotes(toComplete, ":", false, instanceServerRemoteCompletionFilters(*c.global.conf)...)
		}

		return nil, cobra.ShellCompDirectiveNoFileComp
	}

	return cmd
}

func (c *cmdClusterConstituentAdd) run(cmd *cobra.Command, args []string) error {
	// Quick checks.
	exit, err := c.global.CheckArgs(cmd, args, 1, 1)
	if exit {
		return err
	}

	// Parse remote.
	resources, err := c.global.ParseServers(args[0])
	if err != nil {
		return err
	}

	resource := resources[0]
	if resource.name == "" {
		return errors.New("Missing constituent name")
	}

	token, err := resource.server.CreateClusterConstituentToken(api.ConstituentPost{Name: resource.name, Type: c.flagType})
	if err != nil {
		return err
	}

	if !c.global.flagQuiet {
		fmt.Printf("Constituent %s join token:\n", resource.name)
	}

	fmt.Println(token.String())

	return nil
}

// List.
type cmdClusterConstituentList struct {
	global  *cmdGlobal
	cluster *cmdCluster

	flagFormat string
}

func (c *cmdClusterConstituentList) command() *cobra.Command {
	cmd := &cobra.Command{}
	cmd.Use = usage("list", "[<remote>:]")
	cmd.Aliases = []string{"ls"}
	cmd.Short = "List cluster constituents"
	cmd.Long = cli.FormatSection("Description", cmd.Short)
	cmd.Flags().StringVarP(&c.flagFormat, "format", "f", "table", cli.FormatStringFlagLabel("Format (csv|json|table|yaml|compact)"))

	cmd.RunE = c.run

	cmd.ValidArgsFunction = func(cmd *cobra.Command, args []string, toComplete string) ([]string, cobra.ShellCompDirective) {
		if len(args) == 0 {
			return c.global.cmpRemotes(toComplete, ":", true, instanceServerRemoteCompletionFilters(*c.global.conf)...)
		}

		return nil, cobra.ShellCompDirectiveNoFileComp
	}

	return cmd
}

func (c *cmdClusterConstituentList) run(cmd *cobra.Command, args []string) error {
	// Quick checks.
	exit, err := c.global.CheckArgs(cmd, args, 0, 1)
	if exit {
		return err
	}

	// Parse remote.
	remote := ""
	if len(args) > 0 {
		remote = args[0]
	}

	resources, err := c.global.ParseServers(remote)
	if err != nil {
		return err
	}

	resource := resources[0]

	constituents, err := resource.server.GetClusterConstituents()
	if err != nil {
		return err
	}

	data := make([][]string, 0, len(constituents))
	for _, constituent := range constituents {
		state := "TRUSTED"
		if !constituent.State.Trusted {
			state = "UNTRUSTED"
		} else if !constituent.State.Reachable {
			state = "UNREACHABLE"
		}

		data = append(data, []string{
			constituent.Name,
			constituent.Type,
			constituent.Address,
			constituent.Member,
			state,
		})
	}

	sort.Sort(cli.SortColumnsNaturally(data))

	header := []string{
		"NAME",
		"TYPE",
		"ADDRESS",
		"MEMBER",
		"STATE",
	}

	return cli.RenderTable(c.flagFormat, header, data, constituents)
}

// Show.
type cmdClusterConstituentShow struct {
	global  *cmdGlobal
	cluster *cmdCluster
}

func (c *cmdClusterConstituentShow) command() *cobra.Command {
	cmd := &cobra.Command{}
	cmd.Use = usage("show", "[<remote>:]<name>")
	cmd.Short = "Show a cluster constituent"
	cmd.Long = cli.FormatSection("Description", cmd.Short)

	cmd.RunE = c.run

	cmd.ValidArgsFunction = func(cmd *cobra.Command, args []string, toComplete string) ([]string, cobra.ShellCompDirective) {
		if len(args) == 0 {
			return c.global.cmpTopLevelResource("constituent", toComplete)
		}

		return nil, cobra.ShellCompDirectiveNoFileComp
	}

	return cmd
}

func (c *cmdClusterConstituentShow) run(cmd *cobra.Command, args []string) error {
	// Quick checks.
	exit, err := c.global.CheckArgs(cmd, args, 1, 1)
	if exit {
		return err
	}

	// Parse remote.
	resources, err := c.global.ParseServers(args[0])
	if err != nil {
		return err
	}

	resource := resources[0]
	if resource.name == "" {
		return errors.New("Missing constituent name")
	}

	constituent, _, err := resource.server.GetClusterConstituent(resource.name)
	if err != nil {
		return err
	}

	state, _, err := resource.server.GetClusterConstituentState(resource.name)
	if err != nil {
		return err
	}

	data, err := yaml.Marshal(api.ConstituentInfo{Constituent: *constituent, State: *state})
	if err != nil {
		return err
	}

	fmt.Printf("%s", data)

	return nil
}

// Set.
type cmdClusterConstituentSet struct {
	global  *cmdGlobal
	cluster *cmdCluster
}

func (c *cmdClusterConstituentSet) command() *cobra.Command {
	cmd := &cobra.Command{}
	cmd.Use = usage("set", "[<remote>:]<name> <key>=<value>...")
	cmd.Short = "Set a cluster constituent's configuration keys"
	cmd.Long = cli.FormatSection("Description", cmd.Short)

	cmd.RunE = c.run

	cmd.ValidArgsFunction = func(cmd *cobra.Command, args []string, toComplete string) ([]string, cobra.ShellCompDirective) {
		if len(args) == 0 {
			return c.global.cmpTopLevelResource("constituent", toComplete)
		}

		return nil, cobra.ShellCompDirectiveNoFileComp
	}

	return cmd
}

func (c *cmdClusterConstituentSet) run(cmd *cobra.Command, args []string) error {
	// Quick checks.
	exit, err := c.global.CheckArgs(cmd, args, 2, -1)
	if exit {
		return err
	}

	// Parse remote.
	resources, err := c.global.ParseServers(args[0])
	if err != nil {
		return err
	}

	resource := resources[0]
	if resource.name == "" {
		return errors.New("Missing constituent name")
	}

	keys, err := getConfig(args[1:]...)
	if err != nil {
		return err
	}

	return resource.server.PatchClusterConstituent(resource.name, api.ConstituentPut{Config: keys}, "")
}

// Unset.
type cmdClusterConstituentUnset struct {
	global  *cmdGlobal
	cluster *cmdCluster
}

func (c *cmdClusterConstituentUnset) command() *cobra.Command {
	cmd := &cobra.Command{}
	cmd.Use = usage("unset", "[<remote>:]<name> <key>")
	cmd.Short = "Unset a cluster constituent's configuration key"
	cmd.Long = cli.FormatSection("Description", cmd.Short)

	cmd.RunE = c.run

	cmd.ValidArgsFunction = func(cmd *cobra.Command, args []string, toComplete string) ([]string, cobra.ShellCompDirective) {
		if len(args) == 0 {
			return c.global.cmpTopLevelResource("constituent", toComplete)
		}

		return nil, cobra.ShellCompDirectiveNoFileComp
	}

	return cmd
}

func (c *cmdClusterConstituentUnset) run(cmd *cobra.Command, args []string) error {
	// Quick checks.
	exit, err := c.global.CheckArgs(cmd, args, 2, 2)
	if exit {
		return err
	}

	// Parse remote.
	resources, err := c.global.ParseServers(args[0])
	if err != nil {
		return err
	}

	resource := resources[0]
	if resource.name == "" {
		return errors.New("Missing constituent name")
	}

	if !strings.HasPrefix(args[1], "user.") {
		return fmt.Errorf("Invalid constituent configuration key %q", args[1])
	}

	return resource.server.PatchClusterConstituent(resource.name, api.ConstituentPut{Config: map[string]string{args[1]: ""}}, "")
}

// Remove.
type cmdClusterConstituentRemove struct {
	global  *cmdGlobal
	cluster *cmdCluster
}

func (c *cmdClusterConstituentRemove) command() *cobra.Command {
	cmd := &cobra.Command{}
	cmd.Use = usage("remove", "[<remote>:]<name>")
	cmd.Aliases = []string{"rm"}
	cmd.Short = "Remove a cluster constituent"
	cmd.Long = cli.FormatSection("Description", cmd.Short)

	cmd.RunE = c.run

	cmd.ValidArgsFunction = func(cmd *cobra.Command, args []string, toComplete string) ([]string, cobra.ShellCompDirective) {
		if len(args) == 0 {
			return c.global.cmpTopLevelResource("constituent", toComplete)
		}

		return nil, cobra.ShellCompDirectiveNoFileComp
	}

	return cmd
}

func (c *cmdClusterConstituentRemove) run(cmd *cobra.Command, args []string) error {
	// Quick checks.
	exit, err := c.global.CheckArgs(cmd, args, 1, 1)
	if exit {
		return err
	}

	// Parse remote.
	resources, err := c.global.ParseServers(args[0])
	if err != nil {
		return err
	}

	resource := resources[0]
	if resource.name == "" {
		return errors.New("Missing constituent name")
	}

	err = resource.server.DeleteClusterConstituent(resource.name)
	if err != nil {
		return err
	}

	if !c.global.flagQuiet {
		fmt.Printf("Constituent %s removed\n", resource.name)
	}

	return nil
}
