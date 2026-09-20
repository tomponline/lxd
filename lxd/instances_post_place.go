package main

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/http"
	"slices"

	"github.com/canonical/lxd/lxd/cluster"
	"github.com/canonical/lxd/lxd/db"
	dbCluster "github.com/canonical/lxd/lxd/db/cluster"
	deviceConfig "github.com/canonical/lxd/lxd/device/config"
	"github.com/canonical/lxd/lxd/instance"
	"github.com/canonical/lxd/lxd/instance/instancetype"
	"github.com/canonical/lxd/lxd/placement"
	"github.com/canonical/lxd/lxd/project/limits"
	"github.com/canonical/lxd/lxd/response"
	"github.com/canonical/lxd/lxd/state"
	"github.com/canonical/lxd/shared/api"
	"github.com/canonical/lxd/shared/logger"
	"github.com/canonical/lxd/shared/osarch"
)

// instancesPostCreateInput holds the inputs of a create request that the placement and the row write of a new
// instance share.
type instancesPostCreateInput struct {
	// targetProject is the project of the new instance.
	targetProject *api.Project

	// req is the create request.
	req *api.InstancesPost

	// profiles are the profiles of the new instance.
	profiles []api.Profile

	// imageRef is the alias or the fingerprint of the source image.
	imageRef string

	// remoteImage is what the image registry tells about the source image.
	remoteImage instance.RemoteImage
}

// instancesPostPlace selects the cluster member for a new instance. It filters the members on the architectures of
// the source, the cluster group of the target, and the cluster groups that the project permits, and then applies the
// placement group of the instance. It also returns the name of the placement group.
func instancesPostPlace(ctx context.Context, s *state.State, tx *db.ClusterTx, in instancesPostCreateInput, sourceInst *dbCluster.Instance, allMembers []db.NodeInfo, targetGroupName string) (*db.NodeInfo, string, error) {
	// Determine which cluster members are suitable for this instance based on its image architecture.
	architectures, err := instance.SuitableArchitectures(ctx, tx, in.targetProject.Name, sourceInst, in.imageRef, *in.req, in.remoteImage)
	if err != nil {
		return nil, "", err
	}

	// If no architectures have been ascertained from the source then use the default
	// architecture from project or global config if available.
	if len(architectures) < 1 {
		defaultArch := in.targetProject.Config["images.default_architecture"]
		if defaultArch == "" {
			defaultArch = s.GlobalConfig.ImagesDefaultArchitecture()
		}

		if defaultArch != "" {
			defaultArchID, err := osarch.ArchitectureId(defaultArch)
			if err != nil {
				return nil, "", err
			}

			architectures = append(architectures, defaultArchID)
		} else {
			architectures = nil // Don't exclude candidate members based on architecture.
		}
	}

	clusterGroupsAllowed := limits.GetRestrictedClusterGroups(in.targetProject)

	candidateMembers, err := tx.GetCandidateMembers(ctx, allMembers, architectures, targetGroupName, clusterGroupsAllowed, s.GlobalConfig.OfflineThreshold())
	if err != nil {
		return nil, "", err
	}

	expandedConfig := instancetype.ExpandInstanceConfig(s.GlobalConfig.Dump(), in.req.Config, in.profiles)
	placementGroupName := expandedConfig["placement.group"]
	targetMemberInfo, err := instancesPostSelectClusterMember(ctx, tx, placementGroupName, candidateMembers, in.targetProject.Name, s.GlobalConfig.ExcludedFailureDomains())
	if err != nil {
		return nil, "", err
	}

	return targetMemberInfo, placementGroupName, nil
}

// instancesPostSelectClusterMember determines which cluster member to use for placing an instance during creation or migration.
// It first checks whether the instance belongs to a placement group and, if so, applies the placement group’s policy and rigor to filter the available members.
// Among the remaining candidates, the member with the fewest existing instances is selected.
func instancesPostSelectClusterMember(ctx context.Context, tx *db.ClusterTx, placementGroupName string, candidateMembers []db.NodeInfo, projectName string, excludedFailureDomains []string) (*db.NodeInfo, error) {
	var apiPlacementGroup *api.PlacementGroup
	if placementGroupName != "" {
		placementGroup, err := dbCluster.GetPlacementGroup(ctx, tx.Tx(), placementGroupName, projectName)
		if err != nil {
			return nil, err
		}

		configs, err := dbCluster.PlacementGroupsConfigStore().GetByEntityIDs(ctx, tx.Tx(), placementGroup.Row.ID)
		if err != nil {
			return nil, err
		}

		apiPlacementGroup = placementGroup.ToAPI(configs)
	}

	// Cluster-group filtering already happened upstream, via GetCandidateMembers's own
	// targetClusterGroup parameter, so no cluster group is passed here.
	selected, err := placement.PlaceInstance(ctx, tx, placement.Request{
		Candidates:             candidateMembers,
		PlacementGroup:         apiPlacementGroup,
		ExcludedFailureDomains: excludedFailureDomains,
	})
	if err != nil {
		if errors.Is(err, placement.ErrNoEligibleCandidate) {
			return nil, api.StatusErrorf(http.StatusConflict, "%w", err)
		}

		return nil, err
	}

	return selected, nil
}

// selectImageFingerprint returns the fingerprint and the architecture of the registry image in remote that a member
// with memberArch runs. It prefers the native architecture of the member, then its personalities from the newest
// to the oldest. It returns an empty fingerprint when remote has no image.
func selectImageFingerprint(remote instance.RemoteImage, memberArch int) (string, int, error) {
	if len(remote.Fingerprints) == 0 {
		return "", 0, nil
	}

	archs := []int{memberArch}
	personalities, err := osarch.ArchitecturePersonalities(memberArch)
	if err == nil {
		for i := len(personalities) - 1; i >= 0; i-- {
			archs = append(archs, personalities[i])
		}
	}

	for _, arch := range archs {
		fingerprint, ok := remote.Fingerprints[arch]
		if ok {
			return fingerprint, arch, nil
		}
	}

	archName, _ := osarch.ArchitectureName(memberArch)
	return "", 0, api.StatusErrorf(http.StatusBadRequest, "No image for the architecture %q of the selected cluster member", archName)
}

// selectRegistryImage returns the fingerprint to pin and the architecture of the registry image that a member with
// memberArch runs. With autoUpdate, a cached copy of imageRef for the member has precedence, as in ImageDownload. The
// fingerprint is then empty, so that the target resolves imageRef to the cached copy.
func selectRegistryImage(ctx context.Context, tx *db.ClusterTx, source api.InstanceSource, imageRef string, imageType instancetype.Type, remote instance.RemoteImage, memberArch int, autoUpdate bool) (string, int, error) {
	// A private image and a full fingerprint have no cached copy to prefer.
	if autoUpdate && source.Secret == "" && !slices.Contains(slices.Collect(maps.Values(remote.Fingerprints)), imageRef) {
		archs := []int{memberArch}
		personalities, err := osarch.ArchitecturePersonalities(memberArch)
		if err == nil {
			archs = append(archs, personalities...)
		}

		cachedFingerprint, arch, err := tx.FindCachedImageSourceFingerprint(ctx, source.ImageRegistry, imageRef, imageType.String(), archs)
		if err != nil {
			return "", 0, err
		}

		if cachedFingerprint != "" {
			return "", arch, nil
		}
	}

	fingerprint, arch, err := selectImageFingerprint(remote, memberArch)
	if err != nil {
		return "", 0, err
	}

	if fingerprint == "" {
		return "", 0, errors.New("Failed resolving the image from its image registry")
	}

	return fingerprint, arch, nil
}

// instancesPostCreateRecord writes the instance row of an image or a none source for member target in the caller's
// transaction, and returns the internal create request that completes the row on that member. A nil target is this
// member.
func instancesPostCreateRecord(ctx context.Context, s *state.State, tx *db.ClusterTx, in instancesPostCreateInput, sourceImage *api.Image, target *db.NodeInfo, clusterGroup string) (internalInstanceCreatePost, error) {
	dbType, err := instancetype.New(string(in.req.Type))
	if err != nil {
		return internalInstanceCreatePost{}, api.StatusErrorf(http.StatusBadRequest, "%w", err)
	}

	node := s.ServerName
	memberArch := s.OS.Architectures[0]
	if target != nil && target.Name != "" && target.Name != s.ServerName {
		// Placement never selects an evacuated member, but the user can target one.
		if target.State == db.ClusterMemberStateEvacuated {
			return internalInstanceCreatePost{}, api.StatusErrorf(http.StatusForbidden, "Cluster member is evacuated")
		}

		node = target.Name
		memberArch = target.Architecture
	}

	args := db.InstanceArgs{
		Project:     in.targetProject.Name,
		Config:      maps.Clone(in.req.Config),
		Type:        dbType,
		Description: in.req.Description,
		Devices:     deviceConfig.ApplyDeviceInitialValues(deviceConfig.NewDevices(in.req.Devices), in.profiles),
		Ephemeral:   in.req.Ephemeral,
		Name:        in.req.Name,
		Profiles:    in.profiles,
	}

	if args.Config == nil {
		args.Config = map[string]string{}
	}

	if clusterGroup != "" {
		args.Config["volatile.cluster.group"] = clusterGroup
	}

	createReq := internalInstanceCreatePost{
		Project:  in.targetProject.Name,
		Name:     in.req.Name,
		Source:   in.req.Source,
		ImageRef: in.imageRef,
		Start:    in.req.Start,
	}

	// The architecture of the instance: the image that the member runs, or the member itself.
	args.Architecture = memberArch
	if in.req.Source.Type == api.SourceTypeNone && in.req.Architecture != "" {
		args.Architecture, err = osarch.ArchitectureId(in.req.Architecture)
		if err != nil {
			return internalInstanceCreatePost{}, api.StatusErrorf(http.StatusBadRequest, "%w", err)
		}
	}

	if in.req.Source.Type == api.SourceTypeImage {
		var img *api.Image
		if in.req.Source.ImageRegistry != "" {
			// Pin the registry image that placement selected the member for, unless the member uses a cached copy.
			autoUpdate := s.GlobalConfig.ImagesAutoUpdateIntervalHours() > 0
			fingerprint, arch, err := selectRegistryImage(ctx, tx, in.req.Source, in.imageRef, dbType, in.remoteImage, memberArch, autoUpdate)
			if err != nil {
				return internalInstanceCreatePost{}, err
			}

			args.Architecture = arch
			createReq.Fingerprint = fingerprint
			img = in.remoteImage.Images[arch]
		} else {
			if sourceImage == nil {
				return internalInstanceCreatePost{}, api.StatusErrorf(http.StatusBadRequest, "Image not provided for instance creation")
			}

			img = sourceImage
			createReq.Fingerprint = sourceImage.Fingerprint
		}

		// Write the image.* keys and the base image when the metadata of the image is known here. Otherwise, the
		// target writes them after the download.
		createReq.Image = img
		if img != nil {
			args.Architecture, err = osarch.ArchitectureId(img.Architecture)
			if err != nil {
				return internalInstanceCreatePost{}, err
			}

			imgType, err := instancetype.New(img.Type)
			if err != nil {
				return internalInstanceCreatePost{}, err
			}

			if imgType != dbType {
				return internalInstanceCreatePost{}, api.StatusErrorf(http.StatusBadRequest, "Requested image's type %q does not match instance type %q", imgType, dbType)
			}

			for k, v := range img.Properties {
				args.Config["image."+k] = v
			}

			args.BaseImage = img.Fingerprint
		}
	}

	// The target validates the config that depends on its host when its driver creates the instance.
	args, err = instance.PrepareCreate(nil, args)
	if err != nil {
		return internalInstanceCreatePost{}, api.StatusErrorf(http.StatusBadRequest, "%w", err)
	}

	// The instance row does not store the initial.* device keys, so the target gets them from the request.
	createReq.InitialDevices = args.Devices.Clone().CutInitialConfig()

	stored, err := instance.CreateRecord(ctx, tx, args, node)
	if err != nil {
		return internalInstanceCreatePost{}, err
	}

	createReq.ID = stored.ID

	return createReq, nil
}

// instancesPostSendCreate sends the internal create request to the target member of the instance row, or runs it on
// this member for a nil or local target, and returns the operation of the target. When the handoff does not occur,
// it removes the row. A client disconnect does not cancel the request, so that the target completes the handoff.
func instancesPostSendCreate(r *http.Request, s *state.State, createReq internalInstanceCreatePost, target *db.NodeInfo) response.Response {
	if target == nil || target.Address == "" || target.Name == s.ServerName {
		op, err := instanceCreateOnTarget(s, r, createReq)
		if err != nil {
			instancesPostDeleteRecord(s, createReq)
			return response.SmartError(err)
		}

		return response.OperationResponse(op)
	}

	// The context keeps the requestor of the client, but not its cancellation.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), instanceCreateRequestTimeout)
	defer cancel()

	client, err := cluster.Connect(ctx, target.Address, s.Endpoints.NetworkCert(), s.ServerCert(), true)
	if err != nil {
		instancesPostDeleteRecord(s, createReq)
		return response.SmartError(err)
	}

	logger.Debug("Send internal instance create request", logger.Ctx{"local": s.ServerName, "target": target.Name, "project": createReq.Project, "instance": createReq.Name})
	opAPI, err := requestOperation(client, api.NewURL().Path("internal", "instances", "create"), createReq)
	if err == nil {
		logger.Debug("Target took over the instance row", logger.Ctx{"target": target.Name, "project": createReq.Project, "instance": createReq.Name})
		return response.ForwardedOperationResponse(opAPI)
	}

	if handoffDidNotOccur(err) {
		instancesPostDeleteRecord(s, createReq)
		return response.SmartError(err)
	}

	// The request timed out, or its response is lost. The target can hold the row.
	var held bool
	heldErr := s.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		held, err = tx.IsInstanceHeld(ctx, createReq.ID)
		return err
	})
	if heldErr == nil && held {
		return response.SmartError(fmt.Errorf("The creation of instance %q continues on cluster member %q: %w", createReq.Name, target.Name, err))
	}

	logger.Warn("Left the instance row of a create request that failed with an unknown result", logger.Ctx{"project": createReq.Project, "instance": createReq.Name, "target": target.Name, "err": err, "heldCheckErr": heldErr})
	return response.SmartError(fmt.Errorf("Failed sending the creation of instance %q to cluster member %q. Examine the instance, and delete it if it has no storage: %w", createReq.Name, target.Name, err))
}

// handoffDidNotOccur reports whether err from the internal create request shows that the target did not take over
// the instance row: the target answered with an error, or the connection to the target failed.
func handoffDidNotOccur(err error) bool {
	if api.StatusErrorCheck(err) {
		return true
	}

	netErr, ok := errors.AsType[*net.OpError](err)

	return ok && netErr.Op == "dial"
}

// instancesPostDeleteRecord removes the instance row of createReq when no operation holds it.
func instancesPostDeleteRecord(s *state.State, createReq internalInstanceCreatePost) {
	var deleted bool
	err := s.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		deleted, err = tx.DeleteInstanceIfNotHeld(ctx, createReq.ID)
		return err
	})
	if err != nil {
		logger.Warn("Failed deleting the instance row of a failed create request", logger.Ctx{"project": createReq.Project, "instance": createReq.Name, "err": err})
		return
	}

	logger.Debug("Receiver delete of an instance row", logger.Ctx{"project": createReq.Project, "instance": createReq.Name, "deleted": deleted})
}
