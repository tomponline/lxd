package main

import (
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/canonical/lxd/shared/api"
	"github.com/canonical/lxd/shared/entity"
)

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
