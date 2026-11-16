package openvswitch

import (
	"fmt"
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
	script := `#!/bin/sh
printf '%s\n' "$@" >> "$OVN_TEST_LOG"
printf '%s\n' '---' >> "$OVN_TEST_LOG"
case "$OVN_TEST_FAIL" in
	get) case " $* " in *" get logical_router "*) echo 'router lookup failed' >&2; exit 1 ;; esac ;;
	list) case " $* " in *" list nat "*) echo 'NAT lookup failed' >&2; exit 1 ;; esac ;;
	set) case " $* " in *" set nat "*) echo 'NAT update failed' >&2; exit 1 ;; esac ;;
esac
case " $* " in
	*" lr-nat-add "*)
		if [ -n "$OVN_TEST_ADD_ERROR" ]; then
			if [ "$OVN_TEST_ADD_CREATES" = 1 ]; then
				printf '%s\n' created > "$OVN_TEST_MARKER"
			fi
			printf '%s\n' "$OVN_TEST_ADD_ERROR" >&2
			exit 1
		fi
		;;
	*" get logical_router "*)
		if [ -f "$OVN_TEST_MARKER" ]; then
			printf '%s\n' '[11111111-1111-1111-1111-111111111111]'
		else
			printf '%s\n' "${OVN_TEST_ROUTER_NAT:-[]}"
		fi
		;;
	*" list nat "*)
		if [ -f "$OVN_TEST_MARKER" ]; then
			printf '%s\n' '11111111-1111-1111-1111-111111111111,dnat_and_snat,192.0.2.1'
		elif [ "$OVN_TEST_AUTO_LIST" = 1 ]; then
			for arg in "$@"; do
				case "$arg" in ????????-????-????-????-????????????) printf '%s,snat,192.0.2.1\n' "$arg" ;; esac
			done
		else
			printf '%s\n' "$OVN_TEST_NAT_ROWS"
		fi
		;;
esac
`
	err := os.WriteFile(filepath.Join(dir, "ovn-nbctl"), []byte(script), 0o755)
	require.NoError(t, err)

	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("OVN_TEST_LOG", logPath)
	t.Setenv("OVN_TEST_MARKER", filepath.Join(dir, "race"))
	t.Setenv("OVN_TEST_ADD_ERROR", "")
	t.Setenv("OVN_TEST_ADD_CREATES", "")
	t.Setenv("OVN_TEST_AUTO_LIST", "")

	externalIP := net.ParseIP("192.0.2.1")
	logicalIP := net.ParseIP("10.0.0.2")
	mac, err := net.ParseMAC("00:16:3e:01:02:03")
	require.NoError(t, err)

	tests := []struct {
		name      string
		nat       OVNRouterNAT
		mayExist  bool
		routerNAT string
		natRows   string
		fail      string
		want      string
		wantErr   string
	}{
		{
			name: "centralized stateless replacement",
			nat: OVNRouterNAT{
				ExternalIP: externalIP,
				LogicalIP:  externalIP,
				Stateless:  true,
			},
			mayExist: true,
			want:     "--data=bare\nget\nlogical_router\nrouter1\nnat\n---\n--stateless\nlr-nat-add\nrouter1\ndnat_and_snat\n192.0.2.1\n192.0.2.1\n---\n",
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
			name: "update distributed rule in place",
			nat: OVNRouterNAT{
				ExternalIP:  externalIP,
				LogicalIP:   logicalIP,
				LogicalPort: "port1",
				ExternalMAC: mac,
			},
			mayExist:  true,
			routerNAT: "[11111111-1111-1111-1111-111111111111]",
			natRows:   "11111111-1111-1111-1111-111111111111,dnat_and_snat,192.0.2.1",
			want: "--data=bare\nget\nlogical_router\nrouter1\nnat\n---\n" +
				"--format=csv\n--no-headings\n--data=bare\n--columns=_uuid,type,external_ip\nlist\nnat\n11111111-1111-1111-1111-111111111111\n---\n" +
				"get\nlogical_switch_port\nport1\n_uuid\n--\nset\nnat\n11111111-1111-1111-1111-111111111111\nlogical_ip=\"10.0.0.2\"\noptions:stateless=false\nlogical_port=\"port1\"\nexternal_mac=\"00:16:3e:01:02:03\"\n---\n",
		},
		{
			name: "update to centralized stateless rule",
			nat: OVNRouterNAT{
				ExternalIP: externalIP,
				LogicalIP:  externalIP,
				Stateless:  true,
			},
			mayExist:  true,
			routerNAT: "[11111111-1111-1111-1111-111111111111]",
			natRows:   "11111111-1111-1111-1111-111111111111,dnat_and_snat,192.0.2.1",
			want: "--data=bare\nget\nlogical_router\nrouter1\nnat\n---\n" +
				"--format=csv\n--no-headings\n--data=bare\n--columns=_uuid,type,external_ip\nlist\nnat\n11111111-1111-1111-1111-111111111111\n---\n" +
				"set\nnat\n11111111-1111-1111-1111-111111111111\nlogical_ip=\"192.0.2.1\"\noptions:stateless=true\nlogical_port=[]\nexternal_mac=[]\n---\n",
		},
		{
			name: "update IPv6 rule with different textual form",
			nat: OVNRouterNAT{
				ExternalIP: net.ParseIP("2001:db8::1"),
				LogicalIP:  net.ParseIP("fd00::2"),
			},
			mayExist:  true,
			routerNAT: "[11111111-1111-1111-1111-111111111111]",
			natRows:   "11111111-1111-1111-1111-111111111111,dnat_and_snat,2001:0db8:0:0:0:0:0:1",
			want: "--data=bare\nget\nlogical_router\nrouter1\nnat\n---\n" +
				"--format=csv\n--no-headings\n--data=bare\n--columns=_uuid,type,external_ip\nlist\nnat\n11111111-1111-1111-1111-111111111111\n---\n" +
				"set\nnat\n11111111-1111-1111-1111-111111111111\nlogical_ip=\"fd00::2\"\noptions:stateless=false\nlogical_port=[]\nexternal_mac=[]\n---\n",
		},
		{
			name: "unrelated NAT rule is not updated",
			nat: OVNRouterNAT{
				ExternalIP: externalIP,
				LogicalIP:  logicalIP,
			},
			mayExist:  true,
			routerNAT: "[11111111-1111-1111-1111-111111111111]",
			natRows:   "11111111-1111-1111-1111-111111111111,snat,192.0.2.1",
			want: "--data=bare\nget\nlogical_router\nrouter1\nnat\n---\n" +
				"--format=csv\n--no-headings\n--data=bare\n--columns=_uuid,type,external_ip\nlist\nnat\n11111111-1111-1111-1111-111111111111\n---\n" +
				"lr-nat-add\nrouter1\ndnat_and_snat\n192.0.2.1\n10.0.0.2\n---\n",
		},
		{
			name: "duplicate matching rules",
			nat: OVNRouterNAT{
				ExternalIP: externalIP,
				LogicalIP:  logicalIP,
			},
			mayExist:  true,
			routerNAT: "[11111111-1111-1111-1111-111111111111, 22222222-2222-2222-2222-222222222222]",
			natRows: "11111111-1111-1111-1111-111111111111,dnat_and_snat,192.0.2.1\n" +
				"22222222-2222-2222-2222-222222222222,dnat_and_snat,192.0.2.1",
			want: "--data=bare\nget\nlogical_router\nrouter1\nnat\n---\n" +
				"--format=csv\n--no-headings\n--data=bare\n--columns=_uuid,type,external_ip\nlist\nnat\n11111111-1111-1111-1111-111111111111\n22222222-2222-2222-2222-222222222222\n---\n",
			wantErr: `Multiple DNAT_AND_SNAT rules for external IP "192.0.2.1" on logical router "router1"`,
		},
		{
			name: "router lookup fails",
			nat: OVNRouterNAT{
				ExternalIP: externalIP,
				LogicalIP:  logicalIP,
			},
			mayExist: true,
			fail:     "get",
			want:     "--data=bare\nget\nlogical_router\nrouter1\nnat\n---\n",
			wantErr:  "router lookup failed",
		},
		{
			name: "NAT lookup fails",
			nat: OVNRouterNAT{
				ExternalIP: externalIP,
				LogicalIP:  logicalIP,
			},
			mayExist:  true,
			routerNAT: "[11111111-1111-1111-1111-111111111111]",
			fail:      "list",
			want: "--data=bare\nget\nlogical_router\nrouter1\nnat\n---\n" +
				"--format=csv\n--no-headings\n--data=bare\n--columns=_uuid,type,external_ip\nlist\nnat\n11111111-1111-1111-1111-111111111111\n---\n",
			wantErr: "NAT lookup failed",
		},
		{
			name: "NAT update fails",
			nat: OVNRouterNAT{
				ExternalIP: externalIP,
				LogicalIP:  logicalIP,
			},
			mayExist:  true,
			routerNAT: "[11111111-1111-1111-1111-111111111111]",
			natRows:   "11111111-1111-1111-1111-111111111111,dnat_and_snat,192.0.2.1",
			fail:      "set",
			want: "--data=bare\nget\nlogical_router\nrouter1\nnat\n---\n" +
				"--format=csv\n--no-headings\n--data=bare\n--columns=_uuid,type,external_ip\nlist\nnat\n11111111-1111-1111-1111-111111111111\n---\n" +
				"set\nnat\n11111111-1111-1111-1111-111111111111\nlogical_ip=\"10.0.0.2\"\noptions:stateless=false\nlogical_port=[]\nexternal_mac=[]\n---\n",
			wantErr: "NAT update failed",
		},
		{
			name: "invalid router NAT list",
			nat: OVNRouterNAT{
				ExternalIP: externalIP,
				LogicalIP:  logicalIP,
			},
			mayExist:  true,
			routerNAT: "invalid",
			want:      "--data=bare\nget\nlogical_router\nrouter1\nnat\n---\n",
			wantErr:   `Invalid NAT UUID list for logical router "router1"`,
		},
		{
			name: "logical port without MAC",
			nat: OVNRouterNAT{
				ExternalIP:  externalIP,
				LogicalIP:   logicalIP,
				LogicalPort: "port1",
			},
			mayExist: true,
			wantErr:  "Logical port and external MAC must be specified together",
		},
		{
			name: "MAC without logical port",
			nat: OVNRouterNAT{
				ExternalIP:  externalIP,
				LogicalIP:   logicalIP,
				ExternalMAC: mac,
			},
			mayExist: true,
			wantErr:  "Logical port and external MAC must be specified together",
		},
		{
			name: "invalid external IP",
			nat: OVNRouterNAT{
				LogicalIP: logicalIP,
			},
			mayExist: true,
			wantErr:  "External and logical IPs must be valid addresses of the same IP version",
		},
		{
			name: "mixed IP versions",
			nat: OVNRouterNAT{
				ExternalIP: externalIP,
				LogicalIP:  net.ParseIP("fd00::2"),
			},
			mayExist: true,
			wantErr:  "External and logical IPs must be valid addresses of the same IP version",
		},
		{
			name: "invalid MAC length",
			nat: OVNRouterNAT{
				ExternalIP:  externalIP,
				LogicalIP:   logicalIP,
				LogicalPort: "port1",
				ExternalMAC: net.HardwareAddr{0, 1, 2},
			},
			mayExist: true,
			wantErr:  "Invalid external MAC address",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("OVN_TEST_ROUTER_NAT", tt.routerNAT)
			t.Setenv("OVN_TEST_NAT_ROWS", tt.natRows)
			t.Setenv("OVN_TEST_FAIL", tt.fail)
			err := os.WriteFile(logPath, nil, 0o600)
			require.NoError(t, err)

			ovn := &OVN{nbDBAddr: "tcp:127.0.0.1:6641"}
			err = ovn.LogicalRouterDNATSNATAdd("router1", tt.nat, tt.mayExist)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}

			output, err := os.ReadFile(logPath)
			require.NoError(t, err)

			const prefix = "--timeout=10\n--db\ntcp:127.0.0.1:6641\n--wait=sb\n"
			require.Equal(t, tt.want, strings.ReplaceAll(string(output), prefix, ""))
		})
	}

	t.Run("large router NAT list is batched", func(t *testing.T) {
		ids := make([]string, 513)
		for i := range ids {
			ids[i] = fmt.Sprintf("%08x-0000-0000-0000-%012x", i, i)
		}

		t.Setenv("OVN_TEST_ROUTER_NAT", "["+strings.Join(ids, ", ")+"]")
		t.Setenv("OVN_TEST_AUTO_LIST", "1")
		err := os.WriteFile(logPath, nil, 0o600)
		require.NoError(t, err)

		ovn := &OVN{nbDBAddr: "tcp:127.0.0.1:6641"}
		natUUIDs, err := ovn.logicalRouterDNATSNATUUIDs("router1")
		require.NoError(t, err)
		require.Empty(t, natUUIDs)

		output, err := os.ReadFile(logPath)
		require.NoError(t, err)
		require.Equal(t, 2, strings.Count(string(output), "\nlist\nnat\n"))
	})

	raceTests := []struct {
		name        string
		addError    string
		created     bool
		mayExist    bool
		wantErr     string
		wantLookups int
		wantUpdates int
	}{
		{
			name:        "concurrent create retries update",
			addError:    "a NAT with this external_ip and logical_ip already exists",
			created:     true,
			mayExist:    true,
			wantLookups: 2,
			wantUpdates: 1,
		},
		{
			name:        "concurrent stateless create retries update",
			addError:    "External ip cannot be shared across stateless and stateful NATs",
			created:     true,
			mayExist:    true,
			wantLookups: 2,
			wantUpdates: 1,
		},
		{
			name:        "conflict without matching rule returns add error",
			addError:    "a NAT with this external_ip and logical_ip already exists",
			mayExist:    true,
			wantErr:     "already exists",
			wantLookups: 2,
		},
		{
			name:        "unrelated add error is not retried",
			addError:    "permission denied",
			mayExist:    true,
			wantErr:     "permission denied",
			wantLookups: 1,
		},
		{
			name:     "duplicate without mayExist is not retried",
			addError: "a NAT with this external_ip and logical_ip already exists",
			wantErr:  "already exists",
		},
	}

	for _, tt := range raceTests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("OVN_TEST_ROUTER_NAT", "")
			t.Setenv("OVN_TEST_NAT_ROWS", "")
			t.Setenv("OVN_TEST_FAIL", "")
			t.Setenv("OVN_TEST_ADD_ERROR", tt.addError)
			if tt.created {
				t.Setenv("OVN_TEST_ADD_CREATES", "1")
			}

			marker := filepath.Join(t.TempDir(), "race")
			t.Setenv("OVN_TEST_MARKER", marker)
			err := os.WriteFile(logPath, nil, 0o600)
			require.NoError(t, err)

			ovn := &OVN{nbDBAddr: "tcp:127.0.0.1:6641"}
			err = ovn.LogicalRouterDNATSNATAdd("router1", OVNRouterNAT{ExternalIP: externalIP, LogicalIP: logicalIP}, tt.mayExist)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}

			output, err := os.ReadFile(logPath)
			require.NoError(t, err)
			require.Equal(t, tt.wantLookups, strings.Count(string(output), "\nget\nlogical_router\n"))
			require.Equal(t, tt.wantUpdates, strings.Count(string(output), "\nset\nnat\n"))
		})
	}
}
