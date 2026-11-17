package main

import (
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/canonical/lxd/lxc/config"
	"github.com/canonical/lxd/shared/api"
	cli "github.com/canonical/lxd/shared/cmd"
)

func TestNetworkForwardColumns(t *testing.T) {
	list := &cmdNetworkForwardList{}
	list.command()

	forwards := []api.NetworkForward{
		{
			ListenAddress: "192.0.2.10",
			Config:        map[string]string{"target_instance": "c1", "target_device": "eth0"},
		},
		{
			ListenAddress: "192.0.2.11",
			Config:        map[string]string{"target_address": "10.0.0.2"},
		},
	}

	columns, err := cli.ParseShorthandColumns(list.flagColumns, list.columns())
	require.NoError(t, err)
	assert.Equal(t, [][]string{
		{"192.0.2.10", "", "", "c1/eth0", "0"},
		{"192.0.2.11", "", "10.0.0.2", "", "0"},
	}, cli.ColumnData(columns, forwards))

	columns, err = cli.ParseShorthandColumns("il", list.columns())
	require.NoError(t, err)
	assert.Equal(t, [][]string{{"c1/eth0", "192.0.2.10"}, {"", "192.0.2.11"}}, cli.ColumnData(columns, forwards))
}

func TestNetworkForwardCompletion(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Unix sockets are required")
	}

	tests := []struct {
		name            string
		set             bool
		allocate        string
		property        bool
		args            []string
		toComplete      string
		projectOverride string
		expected        []string
		expectedPaths   []string
		expectedError   bool
	}{
		{
			name:          "create_instance",
			args:          []string{"edge:ovn0", "192.0.2.10"},
			toComplete:    "target_instance=c",
			expected:      []string{"target_instance=c1", "target_instance=c2"},
			expectedPaths: []string{"/1.0/instances"},
		},
		{
			name:            "allocate_device",
			allocate:        "ipv4",
			args:            []string{"edge:ovn0", "target_instance=c1"},
			toComplete:      "target_device=eth",
			projectOverride: "selected-project",
			expected:        []string{"target_device=eth0", "target_device=eth1"},
			expectedPaths:   []string{"/1.0/instances/c1"},
		},
		{
			name:          "set_stored_instance",
			set:           true,
			args:          []string{"edge:ovn0", "192.0.2.10"},
			toComplete:    "target_device=eth0",
			expected:      []string{"target_device=eth0"},
			expectedPaths: []string{"/1.0/networks/ovn0/forwards/192.0.2.10", "/1.0/instances/c1"},
		},
		{
			name:          "set_new_instance",
			set:           true,
			args:          []string{"edge:ovn0", "192.0.2.10", "target_instance=c2"},
			toComplete:    "target_device=",
			expected:      []string{"target_device=ens3"},
			expectedPaths: []string{"/1.0/instances/c2"},
		},
		{
			name:       "set_cleared_instance",
			set:        true,
			args:       []string{"edge:ovn0", "192.0.2.10", "target_instance="},
			toComplete: "target_device=",
		},
		{
			name:       "set_property",
			set:        true,
			property:   true,
			args:       []string{"edge:ovn0", "192.0.2.10"},
			toComplete: "target_instance=",
		},
		{
			name:          "missing_instance",
			args:          []string{"edge:ovn0", "192.0.2.10", "target_instance=missing"},
			toComplete:    "target_device=",
			expectedPaths: []string{"/1.0/instances/missing"},
			expectedError: true,
		},
	}

	responses := map[string]any{
		"/1.0/instances": []string{"/1.0/instances/c1", "/1.0/instances/c2", "/1.0/instances/vm1"},
		"/1.0/instances/c1": api.Instance{
			Devices: map[string]map[string]string{"eth1": {"type": "nic"}, "root": {"type": "disk"}},
			ExpandedDevices: map[string]map[string]string{
				"eth0": {"type": "nic", "network": "ovn0"},
				"eth1": {"type": "nic", "network": "ovn0"},
				"root": {"type": "disk"},
				"gpu":  {"type": "gpu"},
			},
		},
		"/1.0/instances/c2": api.Instance{
			ExpandedDevices: map[string]map[string]string{"ens3": {"type": "nic", "network": "ovn0"}},
		},
		"/1.0/networks/ovn0/forwards/192.0.2.10": api.NetworkForward{
			Config: map[string]string{"target_instance": "c1", "target_device": "eth0"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			socketDir, err := os.MkdirTemp("/tmp", "lxd-")
			require.NoError(t, err)
			t.Cleanup(func() {
				assert.NoError(t, os.RemoveAll(socketDir))
			})

			socketPath := filepath.Join(socketDir, "lxd.sock")
			listener, err := net.Listen("unix", socketPath)
			require.NoError(t, err)

			project := "remote-project"
			if tt.projectOverride != "" {
				project = tt.projectOverride
			}

			var mu sync.Mutex
			var paths []string
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, project, r.URL.Query().Get("project"))
				mu.Lock()
				paths = append(paths, r.URL.Path)
				mu.Unlock()

				metadata, found := responses[r.URL.Path]
				response := map[string]any{"type": "sync", "metadata": metadata}
				if !found {
					w.WriteHeader(http.StatusNotFound)
					response = map[string]any{"type": "error", "error": "Instance not found", "error_code": http.StatusNotFound}
				}

				assert.NoError(t, json.NewEncoder(w).Encode(response))
			}))
			require.NoError(t, server.Listener.Close())
			server.Listener = listener
			server.Start()
			t.Cleanup(server.Close)

			global := &cmdGlobal{conf: &config.Config{
				DefaultRemote: "unused",
				Remotes: map[string]config.Remote{
					"unused": {Addr: "unix:/unused"},
					"edge":   {Addr: "unix:" + socketPath, Project: "remote-project"},
				},
				ProjectOverride: tt.projectOverride,
			}}

			var cmd *cobra.Command
			if tt.set {
				set := &cmdNetworkForwardSet{global: global, networkForward: &cmdNetworkForward{}}
				cmd = set.command()
				if tt.property {
					require.NoError(t, cmd.Flags().Set("property", "true"))
				}
			} else {
				create := &cmdNetworkForwardCreate{global: global, networkForward: &cmdNetworkForward{}}
				cmd = create.command()
				if tt.allocate != "" {
					require.NoError(t, cmd.Flags().Set("allocate", tt.allocate))
				}
			}

			names, directive := cmd.ValidArgsFunction(cmd, tt.args, tt.toComplete)
			assert.ElementsMatch(t, tt.expected, names)
			if tt.expectedError {
				assert.Equal(t, cobra.ShellCompDirectiveError, directive)
			} else {
				assert.Equal(t, cobra.ShellCompDirectiveNoFileComp, directive)
			}

			mu.Lock()
			assert.Equal(t, tt.expectedPaths, paths)
			mu.Unlock()
		})
	}
}
