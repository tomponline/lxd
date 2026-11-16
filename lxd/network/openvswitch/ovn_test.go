package openvswitch

import (
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestLogicalRouterDNATSNATAdd(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "args")
	script := "#!/bin/sh\nprintf '%s\\n' \"$@\" >> \"$OVN_TEST_LOG\"\nprintf '%s\\n' '---' >> \"$OVN_TEST_LOG\"\n"
	err := os.WriteFile(filepath.Join(dir, "ovn-nbctl"), []byte(script), 0o755)
	require.NoError(t, err)

	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("OVN_TEST_LOG", logPath)

	externalIP := net.ParseIP("192.0.2.1")
	logicalIP := net.ParseIP("10.0.0.2")
	mac, err := net.ParseMAC("00:16:3e:01:02:03")
	require.NoError(t, err)

	tests := []struct {
		name     string
		nat      OVNRouterNAT
		mayExist bool
		want     string
		wantErr  bool
	}{
		{
			name: "centralized stateless replacement",
			nat: OVNRouterNAT{
				ExternalIP: externalIP,
				LogicalIP:  externalIP,
				Stateless:  true,
			},
			mayExist: true,
			want:     "--if-exists\nlr-nat-del\nrouter1\ndnat_and_snat\n192.0.2.1\n---\n--stateless\nlr-nat-add\nrouter1\ndnat_and_snat\n192.0.2.1\n192.0.2.1\n---\n",
		},
		{
			name: "centralized stateful",
			nat: OVNRouterNAT{
				ExternalIP: externalIP,
				LogicalIP:  logicalIP,
			},
			want: "lr-nat-add\nrouter1\ndnat_and_snat\n192.0.2.1\n10.0.0.2\n---\n",
		},
		{
			name: "distributed stateful",
			nat: OVNRouterNAT{
				ExternalIP:  externalIP,
				LogicalIP:   logicalIP,
				LogicalPort: "port1",
				ExternalMAC: mac,
			},
			want: "lr-nat-add\nrouter1\ndnat_and_snat\n192.0.2.1\n10.0.0.2\nport1\n00:16:3e:01:02:03\n---\n",
		},
		{
			name: "distributed IPv6",
			nat: OVNRouterNAT{
				ExternalIP:  net.ParseIP("2001:db8::1"),
				LogicalIP:   net.ParseIP("fd00::2"),
				LogicalPort: "port1",
				ExternalMAC: mac,
			},
			want: "lr-nat-add\nrouter1\ndnat_and_snat\n2001:db8::1\nfd00::2\nport1\n00:16:3e:01:02:03\n---\n",
		},
		{
			name: "logical port without MAC",
			nat: OVNRouterNAT{
				ExternalIP:  externalIP,
				LogicalIP:   logicalIP,
				LogicalPort: "port1",
			},
			mayExist: true,
			wantErr:  true,
		},
		{
			name: "MAC without logical port",
			nat: OVNRouterNAT{
				ExternalIP:  externalIP,
				LogicalIP:   logicalIP,
				ExternalMAC: mac,
			},
			mayExist: true,
			wantErr:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := os.WriteFile(logPath, nil, 0o600)
			require.NoError(t, err)

			ovn := &OVN{nbDBAddr: "tcp:127.0.0.1:6641"}
			err = ovn.LogicalRouterDNATSNATAdd("router1", tt.nat, tt.mayExist)
			if tt.wantErr {
				require.EqualError(t, err, "Logical port and external MAC must be specified together")
			} else {
				require.NoError(t, err)
			}

			output, err := os.ReadFile(logPath)
			require.NoError(t, err)

			const prefix = "--timeout=10\n--db\ntcp:127.0.0.1:6641\n--wait=sb\n"
			require.Equal(t, tt.want, strings.ReplaceAll(string(output), prefix, ""))
		})
	}
}
