package filters_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/suite"

	"github.com/canonical/lxd/lxd/db"
	"github.com/canonical/lxd/lxd/db/cluster"
	"github.com/canonical/lxd/lxd/instance/instancetype"
	"github.com/canonical/lxd/lxd/placement/internal/filters"
	"github.com/canonical/lxd/lxd/placement/internal/models"
)

// applyProjectFootprintStage runs FilterByProjectFootprint against a fresh PlacementArgs and
// returns the candidates that remain, in their tiers.
func applyProjectFootprintStage(ctx context.Context, tx *db.ClusterTx, candidates []db.NodeInfo, projectName string, maxHosts int) (models.Candidates, error) {
	args := &models.PlacementArgs{
		ProjectName:     projectName,
		ProjectMaxHosts: maxHosts,
	}

	return filters.FilterByProjectFootprint(ctx, tx, args, models.NewCandidates(candidates))
}

type projectFootprintSuite struct {
	suite.Suite
}

func TestProjectFootprintSuite(t *testing.T) {
	suite.Run(t, new(projectFootprintSuite))
}

// TestRestrictToProjectFootprint covers limits.placement.hosts.max: growing below the cap and
// forcing reuse at or above it.
func (s *projectFootprintSuite) TestRestrictToProjectFootprint() {
	testCluster, cleanup := db.NewTestCluster(s.T())
	defer cleanup()

	nodeNames := []string{"member01", "member02", "member03", "member04"}
	candidates := make([]db.NodeInfo, 0, len(nodeNames))
	for i, name := range nodeNames {
		candidates = append(candidates, db.NodeInfo{
			Name:    name,
			Address: fmt.Sprintf("192.0.2.%d", i),
		})
	}

	err := testCluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		for i, node := range candidates {
			id, err := tx.CreateNode(node.Name, node.Address)
			s.Require().NoError(err)
			candidates[i].ID = id
		}

		return nil
	})
	s.Require().NoError(err)

	candidatesOnly := func(names ...string) []db.NodeInfo { return candidatesNamed(candidates, names...) }

	placeInstance := func(name, node, group string) { createInstance(s.T(), testCluster, name, node, group) }

	restrict := func(maxHosts int) (models.Candidates, error) {
		var got models.Candidates
		err := testCluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
			var err error
			got, err = applyProjectFootprintStage(ctx, tx, candidates, "default", maxHosts)
			return err
		})

		return got, err
	}

	// One instance with no placement group, one in an unrelated group — both count toward the footprint.
	placeInstance("c1", "member01", "")
	placeInstance("c2", "member02", "some-other-group")

	// Below the cap: grow onto the two still-unused hosts, and keep the used ones as fallback.
	got, err := restrict(3)
	s.Require().NoError(err)
	s.ElementsMatch(candidatesOnly("member03", "member04"), got.Preferred())
	s.ElementsMatch(candidates, got.All())

	// A third instance brings the footprint to exactly the cap: forced reuse of the existing set.
	placeInstance("c3", "member03", "")
	got, err = restrict(3)
	s.Require().NoError(err)
	s.ElementsMatch(candidatesOnly("member01", "member02", "member03"), got.All())

	// An even lower cap still restricts to the existing set rather than failing, since a live
	// used candidate remains.
	got, err = restrict(1)
	s.Require().NoError(err)
	s.ElementsMatch(candidatesOnly("member01", "member02", "member03"), got.All())
}

// TestRestrictToProjectFootprintSkipsEvacuatedMembers covers evacuation: an evacuated member
// leaves the footprint of the project with every instance it holds, whether the instance migrates
// or stops in place.
func (s *projectFootprintSuite) TestRestrictToProjectFootprintSkipsEvacuatedMembers() {
	testCluster, cleanup := db.NewTestCluster(s.T())
	defer cleanup()

	nodeNames := []string{"member01", "member02", "member03"}
	candidates := make([]db.NodeInfo, 0, len(nodeNames))
	err := testCluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		for i, name := range nodeNames {
			id, err := tx.CreateNode(name, fmt.Sprintf("192.0.2.%d", 10+i))
			s.Require().NoError(err)
			candidates = append(candidates, db.NodeInfo{
				ID:   id,
				Name: name,
			})
		}

		return nil
	})
	s.Require().NoError(err)

	// Two instances on member01 and one on member02 bring the footprint to a cap of 2.
	createInstance(s.T(), testCluster, "c1", "member01", "")
	createInstance(s.T(), testCluster, "c2", "member01", "")
	createInstance(s.T(), testCluster, "c3", "member02", "")

	fresh := candidatesNamed(candidates, "member03")
	err = testCluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		// At the cap, the unused member03 is rejected.
		_, err := applyProjectFootprintStage(ctx, tx, fresh, "default", 2)
		_, isNoCandidates := errors.AsType[*filters.NoCandidatesError](err)
		s.Require().True(isNoCandidates, "Expected a NoCandidatesError, got: %v", err)

		// Once member01 is evacuated, its two instances no longer count, so the footprint shrinks
		// to {member02} and member03 is within the cap.
		err = tx.UpdateNodeStatus(candidates[0].ID, db.ClusterMemberStateEvacuated)
		s.Require().NoError(err)

		got, err := applyProjectFootprintStage(ctx, tx, fresh, "default", 2)
		s.Require().NoError(err)
		s.Equal(fresh, got.All())
		return nil
	})
	s.Require().NoError(err)
}

// TestRestrictToProjectFootprintReuseBelowCap confirms that below the cap, growing is a
// preference: with no unused candidate available, an already-used one is accepted rather than the
// placement failing.
func (s *projectFootprintSuite) TestRestrictToProjectFootprintReuseBelowCap() {
	testCluster, cleanup := db.NewTestCluster(s.T())
	defer cleanup()

	var used db.NodeInfo
	err := testCluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		id, err := tx.CreateNode("member01", "192.0.2.20")
		s.Require().NoError(err)
		used = db.NodeInfo{
			ID:   id,
			Name: "member01",
		}

		_, err = cluster.CreateInstance(ctx, tx.Tx(), cluster.Instance{
			Name:    "c1",
			Node:    "member01",
			Project: "default",
			Type:    instancetype.Container,
		})
		s.Require().NoError(err)

		return nil
	})
	s.Require().NoError(err)

	err = testCluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		// Footprint {member01} is below a cap of 2 and member01 is the only candidate.
		got, err := applyProjectFootprintStage(ctx, tx, []db.NodeInfo{used}, "default", 2)
		s.Require().NoError(err)
		s.Equal([]db.NodeInfo{used}, got.All())

		// With no candidates at all there is nothing to choose, before or after the cap.
		got, err = applyProjectFootprintStage(ctx, tx, nil, "default", 2)
		s.Require().NoError(err)
		s.Zero(got.Len())

		// At the cap, a candidate outside the footprint is still rejected.
		_, err = applyProjectFootprintStage(ctx, tx, []db.NodeInfo{{
			ID:   used.ID + 1,
			Name: "member02",
		}}, "default", 1)
		_, isNoCandidates := errors.AsType[*filters.NoCandidatesError](err)
		s.Require().True(isNoCandidates, "Expected a NoCandidatesError, got: %v", err)
		return nil
	})
	s.Require().NoError(err)
}
