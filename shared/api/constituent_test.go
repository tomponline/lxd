package api_test

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/canonical/lxd/shared/api"
)

func TestConstituentWireTypes(t *testing.T) {
	t.Run("join request has only token and address", func(t *testing.T) {
		data, err := json.Marshal(api.ConstituentJoinPost{Token: "join-token", Address: "10.0.0.5:8443"})
		require.NoError(t, err)
		require.JSONEq(t, `{"token":"join-token","address":"10.0.0.5:8443"}`, string(data))
	})

	t.Run("only info includes runtime state", func(t *testing.T) {
		record := api.Constituent{
			Name:    "dpu0",
			Type:    api.ConstituentTypeDPU,
			Address: "10.0.0.5:8443",
			Member:  "host0",
			Config:  map[string]string{"user.owner": "network"},
		}

		data, err := json.Marshal(record)
		require.NoError(t, err)

		require.JSONEq(t, `{"name":"dpu0","type":"dpu","address":"10.0.0.5:8443","member":"host0","config":{"user.owner":"network"}}`, string(data))

		data, err = json.Marshal(api.ConstituentInfo{Constituent: record, State: api.ConstituentState{Trusted: true}})
		require.NoError(t, err)
		require.JSONEq(t, `{"name":"dpu0","type":"dpu","address":"10.0.0.5:8443","member":"host0","config":{"user.owner":"network"},"state":{"trusted":true,"reachable":false}}`, string(data))
	})

	t.Run("post names the constituent and its type", func(t *testing.T) {
		data, err := json.Marshal(api.ConstituentPost{Name: "dpu0", Type: api.ConstituentTypeDPU})
		require.NoError(t, err)
		require.JSONEq(t, `{"name":"dpu0","type":"dpu"}`, string(data))
	})

	t.Run("agent status reports API level and extensions", func(t *testing.T) {
		data, err := json.Marshal(api.DPUAgentStatus{APIVersion: "1.0", APIExtensions: []string{}})
		require.NoError(t, err)
		require.JSONEq(t, `{"api_version":"1.0","api_extensions":[]}`, string(data))
	})
}
