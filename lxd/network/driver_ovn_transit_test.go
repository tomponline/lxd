package network

import (
	"net"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/canonical/lxd/lxd/db"
	"github.com/canonical/lxd/shared"
)

func TestTransitGatewayRanges(t *testing.T) {
	const pool = "192.0.2.5-192.0.2.20"
	for _, tt := range []struct {
		name     string
		pool     string
		prefixes []string
		want     []string
	}{
		{"unrestricted", pool, nil, []string{pool}},
		{"no authorized prefixes", pool, []string{}, nil},
		{"disjoint", pool, []string{"192.0.2.32/27"}, nil},
		{"no matching family", pool, []string{"2001:db8::/64"}, nil},
		{"partial intersections", pool, []string{"192.0.2.0/29", "192.0.2.16/29"}, []string{"192.0.2.5-192.0.2.7", "192.0.2.16-192.0.2.20"}},
		{"last IPv6 address only", "2001:db8::ff-2001:db8::200", []string{"2001:db8::/120"}, []string{"2001:db8::ff-2001:db8::ff"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var restricted []*net.IPNet
			if tt.prefixes != nil {
				restricted = make([]*net.IPNet, 0, len(tt.prefixes))
				for _, prefix := range tt.prefixes {
					_, subnet, err := net.ParseCIDR(prefix)
					require.NoError(t, err)
					restricted = append(restricted, subnet)
				}
			}

			ranges, err := transitGatewayRanges(tt.pool, restricted)
			require.NoError(t, err)
			require.Len(t, ranges, len(tt.want))
			for i, want := range tt.want {
				expected, err := shared.ParseIPRange(want)
				require.NoError(t, err)
				require.True(t, ranges[i].Start.Equal(expected.Start))
				require.True(t, ranges[i].End.Equal(expected.End))
			}
		})
	}
}

func TestTransitReservationUsage(t *testing.T) {
	rows := []db.OVNUplinkAddress{
		{Project: "one", NetworkID: 1, Kind: ovnVolatileUplinkIPv4, Address: "192.0.2.1"},
		{Project: "one", NetworkID: 1, Kind: "ipv4.nat.address", Address: "192.0.2.1"},
		{Project: "one", NetworkID: 1, Kind: "forward", Address: "192.0.2.42"},
		{Project: "one", NetworkID: 1, Kind: "load-balancer", Address: "2001:db8::42"},
		{Project: "two", NetworkID: 2, Kind: ovnVolatileUplinkIPv4, Address: "192.0.2.2"},
	}

	taken, used := transitReservationUsage(rows, 1, "one", "ipv4")
	require.Equal(t, 1, used)
	require.Equal(t, []net.IP{net.ParseIP("192.0.2.2")}, taken)
	_, used = transitReservationUsage(rows, 3, "one", "ipv4")
	require.Equal(t, 2, used)
}
