package main

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestClusterConstituentCommands(t *testing.T) {
	cluster := cmdCluster{global: &cmdGlobal{}}
	clusterCmd := cluster.command()

	group, _, err := clusterCmd.Find([]string{"constituent"})
	require.NoError(t, err)
	require.Equal(t, "constituent", group.Name())

	tests := []struct {
		name    string
		alias   string
		wantUse string
	}{
		{name: "add", wantUse: "add [<remote>:]<name>"},
		{name: "list", alias: "ls", wantUse: "list [<remote>:]"},
		{name: "show", wantUse: "show [<remote>:]<name>"},
		{name: "set", wantUse: "set [<remote>:]<name> <key>=<value>..."},
		{name: "unset", wantUse: "unset [<remote>:]<name> <key>"},
		{name: "remove", alias: "rm", wantUse: "remove [<remote>:]<name>"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cmd, _, err := clusterCmd.Find([]string{"constituent", tt.name})
			require.NoError(t, err)
			require.Equal(t, tt.wantUse, cmd.Use)

			if tt.alias != "" {
				aliasCmd, _, err := clusterCmd.Find([]string{"constituent", tt.alias})
				require.NoError(t, err)
				require.Same(t, cmd, aliasCmd)
			}
		})
	}

	add, _, err := clusterCmd.Find([]string{"constituent", "add"})
	require.NoError(t, err)
	require.Equal(t, "dpu", add.Flags().Lookup("type").DefValue)

	list, _, err := clusterCmd.Find([]string{"constituent", "list"})
	require.NoError(t, err)
	require.Equal(t, "table", list.Flags().Lookup("format").DefValue)
}
