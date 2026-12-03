package main

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestChassisRoleRevertsAfterPartialRestart(t *testing.T) {
	var state chassisRoleState
	var restarts int
	restart := func() error {
		restarts++
		if restarts == 1 {
			return errors.New("Tenant restart failed after provider withdrawal")
		}

		return nil
	}

	require.NoError(t, state.update(true, restart))
	require.Error(t, state.update(false, restart))
	require.NoError(t, state.update(true, restart))
	require.NoError(t, state.update(true, restart))
	require.Equal(t, 2, restarts)
}
