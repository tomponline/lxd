package main

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/canonical/lxd/shared/api"
)

func TestNetworkForwardValidateProject(t *testing.T) {
	tests := []struct {
		name    string
		project map[string]string
		config  map[string]string
		wantErr bool
	}{
		{name: "instance target in network project", project: map[string]string{"features.networks": "true"}, config: map[string]string{"target_instance": "c1", "target_device": "eth0"}},
		{name: "instance target in shared network project", project: map[string]string{"features.networks": "false"}, config: map[string]string{"target_instance": "c1", "target_device": "eth0"}, wantErr: true},
		{name: "device only in shared network project", config: map[string]string{"target_device": "eth0"}, wantErr: true},
		{name: "existing forward in shared network project", config: map[string]string{"target_address": "10.0.0.2"}},
		{name: "cleared target in shared network project", config: map[string]string{"target_instance": "", "target_device": ""}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := networkForwardValidateProject(api.Project{Name: "test", Config: tt.project}, api.NetworkForwardPut{Config: tt.config})
			if tt.wantErr {
				require.ErrorContains(t, err, "features.networks=true")
			} else {
				require.NoError(t, err)
			}
		})
	}
}
