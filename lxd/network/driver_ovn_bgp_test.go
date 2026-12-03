package network

import (
	"maps"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestOVNBGPConfig(t *testing.T) {
	n := &ovnBGP{}
	for _, tt := range []struct {
		name    string
		config  map[string]string
		wantErr bool
	}{
		{"empty pools", nil, false},
		{"multiple pools", map[string]string{"ipv4.routes": "192.0.2.0/24,198.51.100.0/24", "ipv4.ovn.ranges": "198.51.100.2-198.51.100.12"}, false},
		{"IPv6 pool", map[string]string{"ipv6.routes": "2001:db8:1::/64", "ipv6.ovn.ranges": "2001:db8:1::2-2001:db8:1::50"}, false},
		{"range without pool", map[string]string{"ipv4.ovn.ranges": "198.51.100.2-198.51.100.12"}, true},
		{"range crosses pool boundary", map[string]string{"ipv4.routes": "192.0.2.0/25", "ipv4.ovn.ranges": "192.0.2.100-192.0.2.200"}, true},
		{"relative range", map[string]string{"ipv4.routes": "192.0.2.0/25", "ipv4.ovn.ranges": "0.0.0.2-0.0.0.9"}, true},
		{"shared table", map[string]string{"vrf.learn.table": "200"}, true},
		{"table alias", map[string]string{"vrf.learn.table": "0200"}, true},
		{"main table", map[string]string{"vrf.export.table": "254"}, true},
		{"provider too long", map[string]string{"provider": "providera"}, true},
		{"GoBGP peer", map[string]string{"bgp.peers.tor.asn": "64512"}, true},
		{"GoBGP next hop", map[string]string{"bgp.ipv4.nexthop": "192.0.2.1"}, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			config := map[string]string{"parent": "br-fabric", "provider": "prova"}
			maps.Copy(config, tt.config)

			require.NoError(t, n.FillConfig(config))
			err := n.Validate(config)
			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}
