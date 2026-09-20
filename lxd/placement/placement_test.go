package placement

import (
	"context"
	"fmt"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/canonical/lxd/lxd/db"
	"github.com/canonical/lxd/lxd/db/cluster"
	"github.com/canonical/lxd/lxd/db/query"
	"github.com/canonical/lxd/lxd/instance/instancetype"
	"github.com/canonical/lxd/shared/api"
	"github.com/canonical/lxd/shared/features"
)

// TestPlaceInstanceSkipsStagesWithNoInputs confirms a single live candidate is picked unchanged
// when placementGroup is nil.
func TestPlaceInstanceSkipsStagesWithNoInputs(t *testing.T) {
	testCluster, cleanup := db.NewTestCluster(t)
	defer cleanup()

	var candidate db.NodeInfo
	err := testCluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		id, err := tx.CreateNode("member01", "192.0.2.1")
		require.NoError(t, err)
		candidate = db.NodeInfo{
			ID:   id,
			Name: "member01",
		}

		return nil
	})
	require.NoError(t, err)

	err = testCluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		selected, err := PlaceInstance(ctx, tx, Request{Candidates: []db.NodeInfo{candidate}})
		require.NoError(t, err)
		require.Equal(t, candidate, *selected)
		return nil
	})
	require.NoError(t, err)
}

// TestPlaceInstanceWrapsErrNoEligibleCandidate confirms a stage excluding every candidate returns an
// error that wraps ErrNoEligibleCandidate and carries the reason of the stage.
func TestPlaceInstanceWrapsErrNoEligibleCandidate(t *testing.T) {
	testCluster, cleanup := db.NewTestCluster(t)
	defer cleanup()

	err := testCluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		notInGroup := []db.NodeInfo{{
			ID:   1,
			Name: "member01",
		}}
		_, err := PlaceInstance(ctx, tx, Request{
			Candidates:       notInGroup,
			ClusterGroupName: "g1",
		})
		require.ErrorIs(t, err, ErrNoEligibleCandidate)
		require.ErrorContains(t, err, `No candidate belongs to cluster group "g1"`)
		return nil
	})
	require.NoError(t, err)
}

// TestPlaceInstanceEmptyCandidatesIsNotFound confirms an empty candidates list is reported as the
// least-loaded selection's own NotFound error, not as ErrNoEligibleCandidate: no stage excluded
// anything, so callers keep the status code they got before the placement stages existed.
func TestPlaceInstanceEmptyCandidatesIsNotFound(t *testing.T) {
	testCluster, cleanup := db.NewTestCluster(t)
	defer cleanup()

	err := testCluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := PlaceInstance(ctx, tx, Request{})
		require.True(t, api.StatusErrorCheck(err, http.StatusNotFound))
		require.NotErrorIs(t, err, ErrNoEligibleCandidate)
		return nil
	})
	require.NoError(t, err)
}

// TestPlaceInstanceFiltersByClusterGroup confirms the cluster-group stage narrows the candidates
// the least-loaded selection then chooses from.
func TestPlaceInstanceFiltersByClusterGroup(t *testing.T) {
	testCluster, cleanup := db.NewTestCluster(t)
	defer cleanup()

	var inGroup, outOfGroup db.NodeInfo
	err := testCluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		id, err := tx.CreateNode("member01", "192.0.2.1")
		require.NoError(t, err)
		inGroup = db.NodeInfo{
			ID:     id,
			Name:   "member01",
			Groups: []string{"g1"},
		}

		id, err = tx.CreateNode("member02", "192.0.2.2")
		require.NoError(t, err)
		outOfGroup = db.NodeInfo{
			ID:   id,
			Name: "member02",
		}

		return nil
	})
	require.NoError(t, err)

	err = testCluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		// outOfGroup is listed first so that a pass-through would pick it on the tie.
		selected, err := PlaceInstance(ctx, tx, Request{
			Candidates:       []db.NodeInfo{outOfGroup, inGroup},
			ClusterGroupName: "g1",
		})
		require.NoError(t, err)
		require.Equal(t, inGroup.ID, selected.ID)
		return nil
	})
	require.NoError(t, err)
}

// TestPlaceInstanceEvacuationIgnoresSourceMemberInstances confirms that with evacuation set, the
// placement-group stage disregards the group's instances on the local (source) member, so a
// spread/strict group can place back onto it.
func TestPlaceInstanceEvacuationIgnoresSourceMemberInstances(t *testing.T) {
	testCluster, cleanup := db.NewTestCluster(t)
	defer cleanup()

	// The test cluster's local member is the pre-seeded node 1.
	var source db.NodeInfo
	err := testCluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		source, err = tx.GetNodeByID(ctx, tx.GetNodeID())
		require.NoError(t, err)

		pgID, err := query.Create(ctx, tx.Tx(), cluster.PlacementGroupsRow{
			ProjectID: 1,
			Name:      "pg1",
		})
		require.NoError(t, err)
		require.NoError(t, cluster.PlacementGroupsConfigStore().Set(ctx, tx.Tx(), pgID, map[string]string{
			"policy": api.PlacementPolicySpread,
			"rigor":  api.PlacementRigorStrict,
		}))

		instanceID, err := cluster.CreateInstance(ctx, tx.Tx(), cluster.Instance{
			Name:    "c1",
			Node:    source.Name,
			Project: "default",
			Type:    instancetype.Container,
		})
		require.NoError(t, err)
		require.NoError(t, cluster.CreateInstanceConfig(ctx, tx.Tx(), instanceID, map[string]string{"placement.group": "pg1"}))
		return nil
	})
	require.NoError(t, err)

	err = testCluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		pg, err := NewCache().Get(ctx, tx, "pg1", "default")
		require.NoError(t, err)

		// Not evacuating: the source already hosts an instance of the group, so spread/strict
		// excludes it and nothing remains.
		_, err = PlaceInstance(ctx, tx, Request{
			Candidates:     []db.NodeInfo{source},
			PlacementGroup: pg,
		})
		require.ErrorIs(t, err, ErrNoEligibleCandidate)

		// Evacuating: that instance is about to leave the source, so the source is eligible again.
		selected, err := PlaceInstance(ctx, tx, Request{
			Candidates:     []db.NodeInfo{source},
			PlacementGroup: pg,
			Evacuation:     true,
		})
		require.NoError(t, err)
		require.Equal(t, source.ID, selected.ID)
		return nil
	})
	require.NoError(t, err)
}

// TestPlaceInstancePassesThroughNonPlacementFailures confirms a failure that isn't a placement
// outcome (here, a cancelled context aborting the least-loaded query) is returned as-is rather
// than being disguised as ErrNoEligibleCandidate.
func TestPlaceInstancePassesThroughNonPlacementFailures(t *testing.T) {
	testCluster, cleanup := db.NewTestCluster(t)
	defer cleanup()

	var candidate db.NodeInfo
	err := testCluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		id, err := tx.CreateNode("member01", "192.0.2.1")
		require.NoError(t, err)
		candidate = db.NodeInfo{
			ID:   id,
			Name: "member01",
		}

		return nil
	})
	require.NoError(t, err)

	err = testCluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		cancelled, cancel := context.WithCancel(ctx)
		cancel()

		_, err := PlaceInstance(cancelled, tx, Request{Candidates: []db.NodeInfo{candidate}})
		require.Error(t, err)
		require.NotErrorIs(t, err, ErrNoEligibleCandidate)
		require.ErrorIs(t, err, context.Canceled)
		return nil
	})
	require.NoError(t, err)
}

// TestPlaceInstanceEvacuationSkipsEvacuatedMember confirms the evacuated member leaves the footprint
// of its project: at a limits.placement.hosts.max of 2 with instances on two hosts, an unused third
// host is rejected while the source still counts, and accepted once the source is evacuated.
func TestPlaceInstanceEvacuationSkipsEvacuatedMember(t *testing.T) {
	if !features.IsEnabled(features.FailureDomainPlacement) {
		t.Skip("requires LXD_FEATURES=failure_domain_placement")
	}

	testCluster, cleanup := db.NewTestCluster(t)
	defer cleanup()

	var source, other, third db.NodeInfo
	err := testCluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		source, err = tx.GetNodeByID(ctx, tx.GetNodeID())
		require.NoError(t, err)

		id, err := tx.CreateNode("member02", "192.0.2.2")
		require.NoError(t, err)
		other = db.NodeInfo{
			ID:   id,
			Name: "member02",
		}

		id, err = tx.CreateNode("member03", "192.0.2.3")
		require.NoError(t, err)
		third = db.NodeInfo{
			ID:   id,
			Name: "member03",
		}

		for name, node := range map[string]string{"c1": source.Name, "c2": other.Name} {
			_, err := cluster.CreateInstance(ctx, tx.Tx(), cluster.Instance{
				Name:    name,
				Node:    node,
				Project: "default",
				Type:    instancetype.Container,
			})
			require.NoError(t, err)
		}

		return nil
	})
	require.NoError(t, err)

	err = testCluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		project := api.Project{
			Name:   "default",
			Config: map[string]string{"limits.placement.hosts.max": "2"},
		}

		// While the source counts, the footprint {source, other} is at the cap, so the unused third host
		// is rejected.
		_, err := PlaceInstance(ctx, tx, Request{
			Candidates: []db.NodeInfo{third},
			Project:    project,
			Evacuation: true,
		})
		require.ErrorIs(t, err, ErrNoEligibleCandidate)

		// Once the source is evacuated, the footprint shrinks to {other}, so the third host is
		// within the cap.
		err = tx.UpdateNodeStatus(source.ID, db.ClusterMemberStateEvacuated)
		require.NoError(t, err)

		selected, err := PlaceInstance(ctx, tx, Request{
			Candidates: []db.NodeInfo{third},
			Project:    project,
			Evacuation: true,
		})
		require.NoError(t, err)
		require.Equal(t, third.ID, selected.ID)
		return nil
	})
	require.NoError(t, err)
}

// TestPlaceInstancePreferenceFallsBackForLaterRequirement confirms a host demoted by one stage's
// preference is still available to a later stage's requirement: spreading within a domain prefers
// the unused host, but the project's footprint cap only admits the used one.
func TestPlaceInstancePreferenceFallsBackForLaterRequirement(t *testing.T) {
	if !features.IsEnabled(features.FailureDomainPlacement) {
		t.Skip("requires LXD_FEATURES=failure_domain_placement")
	}

	testCluster, cleanup := db.NewTestCluster(t)
	defer cleanup()

	var used, unused db.NodeInfo
	err := testCluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		for i, name := range []string{"member01", "member02"} {
			id, err := tx.CreateNode(name, fmt.Sprintf("192.0.2.%d", i+1))
			require.NoError(t, err)
			require.NoError(t, tx.UpdateNodeFailureDomain(ctx, id, "fd1"))

			if i == 0 {
				used = db.NodeInfo{
					ID:   id,
					Name: name,
				}
			} else {
				unused = db.NodeInfo{
					ID:   id,
					Name: name,
				}
			}
		}

		pgID, err := query.Create(ctx, tx.Tx(), cluster.PlacementGroupsRow{
			ProjectID: 1,
			Name:      "pg1",
		})
		require.NoError(t, err)
		require.NoError(t, cluster.PlacementGroupsConfigStore().Set(ctx, tx.Tx(), pgID, map[string]string{
			"policy": api.PlacementPolicyCompact,
			"rigor":  api.PlacementRigorStrict,
			"scope":  api.PlacementScopeFailureDomain,
		}))

		// The group already has an instance on member01, which is also the only host the project
		// uses.
		instanceID, err := cluster.CreateInstance(ctx, tx.Tx(), cluster.Instance{
			Name:    "c1",
			Node:    used.Name,
			Project: "default",
			Type:    instancetype.Container,
		})
		require.NoError(t, err)
		require.NoError(t, cluster.CreateInstanceConfig(ctx, tx.Tx(), instanceID, map[string]string{"placement.group": "pg1"}))

		// An ungrouped instance of another project on member02 ties the total load of the two
		// hosts, so only the spread preference separates them.
		_, err = cluster.CreateProject(ctx, tx.Tx(), cluster.Project{Name: "other"})
		require.NoError(t, err)

		_, err = cluster.CreateInstance(ctx, tx.Tx(), cluster.Instance{
			Name:    "c2",
			Node:    unused.Name,
			Project: "other",
			Type:    instancetype.Container,
		})
		require.NoError(t, err)
		return nil
	})
	require.NoError(t, err)

	err = testCluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		pg, err := NewCache().Get(ctx, tx, "pg1", "default")
		require.NoError(t, err)

		// Without a cap, spreading within fd1 picks the unused host. The loads are tied and
		// member01 is listed first, so only the preference gives this result.
		selected, err := PlaceInstance(ctx, tx, Request{
			Candidates:     []db.NodeInfo{used, unused},
			PlacementGroup: pg,
			Project:        api.Project{Name: "default"},
		})
		require.NoError(t, err)
		require.Equal(t, unused.ID, selected.ID)

		// At a cap of 1 the project may only reuse member01, which the spread preference had
		// demoted but not dropped.
		capped := api.Project{
			Name:   "default",
			Config: map[string]string{"limits.placement.hosts.max": "1"},
		}

		selected, err = PlaceInstance(ctx, tx, Request{
			Candidates:     []db.NodeInfo{used, unused},
			PlacementGroup: pg,
			Project:        capped,
		})
		require.NoError(t, err)
		require.Equal(t, used.ID, selected.ID)
		return nil
	})
	require.NoError(t, err)
}

// TestCheckProjectMemberLimit confirms an explicit target is held to limits.placement.hosts.max: at
// the cap, a target outside the footprint of the project is rejected and a target inside is accepted.
func TestCheckProjectMemberLimit(t *testing.T) {
	if !features.IsEnabled(features.FailureDomainPlacement) {
		t.Skip("requires LXD_FEATURES=failure_domain_placement")
	}

	testCluster, cleanup := db.NewTestCluster(t)
	defer cleanup()

	var used, unused db.NodeInfo
	err := testCluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		id, err := tx.CreateNode("member01", "192.0.2.1")
		require.NoError(t, err)
		used = db.NodeInfo{
			ID:   id,
			Name: "member01",
		}

		id, err = tx.CreateNode("member02", "192.0.2.2")
		require.NoError(t, err)
		unused = db.NodeInfo{
			ID:   id,
			Name: "member02",
		}

		_, err = cluster.CreateInstance(ctx, tx.Tx(), cluster.Instance{
			Name:    "c1",
			Node:    used.Name,
			Project: "default",
			Type:    instancetype.Container,
		})
		require.NoError(t, err)
		return nil
	})
	require.NoError(t, err)

	err = testCluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		capped := api.Project{
			Name:   "default",
			Config: map[string]string{"limits.placement.hosts.max": "1"},
		}

		err := CheckProjectMemberLimit(ctx, tx, unused, capped)
		require.ErrorIs(t, err, ErrNoEligibleCandidate)

		require.NoError(t, CheckProjectMemberLimit(ctx, tx, used, capped))

		// Without a limit, every target is accepted.
		require.NoError(t, CheckProjectMemberLimit(ctx, tx, unused, api.Project{Name: "default"}))
		return nil
	})
	require.NoError(t, err)
}
