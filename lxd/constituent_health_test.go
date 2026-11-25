package main

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	dbCluster "github.com/canonical/lxd/lxd/db/cluster"
	"github.com/canonical/lxd/shared"
	"github.com/canonical/lxd/shared/api"
	"github.com/canonical/lxd/shared/entity"
)

func TestConstituentProbeTransportCertificateRotation(t *testing.T) {
	const name = "dpu0"
	const identityID = 1
	const address = "192.0.2.1:8443"

	var d Daemon
	t.Cleanup(d.resetConstituentHealth)

	certPEM, _, err := shared.GenerateMemCert(false, shared.CertOptions{})
	require.NoError(t, err)
	leaf, err := shared.ParseCert(certPEM)
	require.NoError(t, err)
	transport := d.constituentProbeTransport(name, identityID, address, leaf)

	// The same certificate can be parsed into a new object on each sweep.
	sameLeaf, err := shared.ParseCert(certPEM)
	require.NoError(t, err)
	require.Same(t, transport, d.constituentProbeTransport(name, identityID, address, sameLeaf))

	rotatedPEM, _, err := shared.GenerateMemCert(false, shared.CertOptions{})
	require.NoError(t, err)
	rotatedLeaf, err := shared.ParseCert(rotatedPEM)
	require.NoError(t, err)
	rotatedTransport := d.constituentProbeTransport(name, identityID, address, rotatedLeaf)
	require.NotSame(t, transport, rotatedTransport)

	verify := rotatedTransport.TLSClientConfig.VerifyConnection
	require.NoError(t, verify(tls.ConnectionState{PeerCertificates: []*x509.Certificate{rotatedLeaf}}))
	require.Error(t, verify(tls.ConnectionState{PeerCertificates: []*x509.Certificate{leaf}}))
}

func TestConstituentHealthQueueFreshness(t *testing.T) {
	row := dbCluster.ConstituentRow{Name: "dpu0", Address: "192.0.2.1:8443", IdentityID: 1}
	tests := []struct {
		name              string
		previous, current int
		age               time.Duration
		reachable         bool
		want              bool
	}{
		{name: "single batch expires as before", previous: 8, current: 8, age: 7 * time.Second, reachable: true},
		{name: "large sweep keeps healthy result", previous: 25, current: 25, age: 13 * time.Second, reachable: true, want: true},
		{name: "large sweep result still expires", previous: 25, current: 25, age: 19 * time.Second, reachable: true},
		{name: "queue shrinks", previous: 25, current: 8, age: 9 * time.Second, reachable: true, want: true},
		{name: "queue grows", previous: 8, current: 25, age: 9 * time.Second, reachable: true, want: true},
		{name: "latest probe failed", previous: 25, current: 25, age: time.Second},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d := Daemon{
				constituentHealthQueue: constituentProbeQueueDelay(tt.current),
				constituentHealthResults: map[string]constituentHealthResult{
					row.Name: {
						address:    row.Address,
						identityID: row.IdentityID,
						reachable:  tt.reachable,
						checkedAt:  time.Now().Add(-tt.age),
						queueDelay: constituentProbeQueueDelay(tt.previous),
					},
				},
			}

			require.Equal(t, tt.want, d.constituentReachable(row))
			changed := row
			changed.IdentityID++
			require.False(t, d.constituentReachable(changed))
		})
	}
}

func (f constituentFixture) setMode(mode int32) {
	f.mode.Store(mode)
}

func (f constituentFixture) probeCount() int32 {
	return f.probes.Load()
}

func (f constituentFixture) waitState(t *testing.T, name string, trusted bool, reachable bool, usable bool) {
	t.Helper()

	require.Eventually(t, func() bool {
		state, _, err := f.admin.RawQuery(http.MethodGet, entity.ConstituentURL(name).String()+"/state", nil, "")
		if err != nil {
			return false
		}

		var observed api.ConstituentState
		if json.Unmarshal(state.Metadata, &observed) != nil {
			return false
		}

		return observed.Trusted == trusted && observed.Reachable == reachable && f.d.constituentUsable(name) == usable
	}, 10*time.Second, 50*time.Millisecond)
}

func TestConstituentTrustNegotiation(t *testing.T) {
	f := newConstituentFixture(t)
	const name = "dpu0"

	token := f.token(t, name)
	require.Equal(t, http.StatusCreated, f.accept(t, token, f.addr))
	f.waitState(t, name, true, true, true)

	// Trust does not depend on the agent supporting the API LXD needs.
	f.setMode(constituentAgentUnsupportedVersion)
	f.waitState(t, name, true, true, false)

	f.setMode(constituentAgentNormal)
	f.waitState(t, name, true, true, true)

	f.setMode(constituentAgentUnsupportedExtension)
	f.waitState(t, name, true, true, false)

	f.setMode(constituentAgentNormal)
	f.waitState(t, name, true, true, true)
}

func TestConstituentUnreachableRecovery(t *testing.T) {
	f := newConstituentFixture(t)
	const name = "dpu0"

	token := f.token(t, name)
	require.Equal(t, http.StatusCreated, f.accept(t, token, f.addr))
	f.waitState(t, name, true, true, true)

	before := f.probeCount()
	f.setMode(constituentAgentHang)

	// Probes continue while the agent is silent, without reading its state.
	require.Eventually(t, func() bool {
		return f.probeCount() >= before+2
	}, 10*time.Second, 50*time.Millisecond)

	f.waitState(t, name, true, false, false)

	// Further probes are scheduled without a state request to trigger them.
	retried := f.probeCount()
	require.Eventually(t, func() bool {
		return f.probeCount() > retried
	}, 10*time.Second, 50*time.Millisecond)

	f.setMode(constituentAgentNormal)
	f.waitState(t, name, true, true, true)

	_, _, err := f.admin.RawQuery(http.MethodDelete, entity.ConstituentURL(name).String(), nil, "")
	require.NoError(t, err)
	require.False(t, f.d.constituentUsable(name))
}
