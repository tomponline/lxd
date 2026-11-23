package main

import (
	"context"
	"crypto/x509"
	"fmt"
	"net/http"
	"time"

	"github.com/canonical/lxd/lxd/db"
	dbCluster "github.com/canonical/lxd/lxd/db/cluster"
	"github.com/canonical/lxd/lxd/task"
	"github.com/canonical/lxd/shared"
	"github.com/canonical/lxd/shared/api"
	"github.com/canonical/lxd/shared/logger"
	"github.com/canonical/lxd/shared/version"
)

const (
	constituentHealthInterval = 2 * time.Second
	constituentHealthTimeout  = 2 * time.Second
	constituentHealthMaxAge   = 3 * constituentHealthInterval
)

// constituentAgentExtensions lists the DPU agent API extensions this LXD understands.
var constituentAgentExtensions = map[string]struct{}{}

type constituentHealthResult struct {
	address    string
	identityID int64
	reachable  bool
	compatible bool
	checkedAt  time.Time
}

type constituentProbeTarget struct {
	row         dbCluster.ConstituentRow
	certificate *x509.Certificate
}

// resetConstituentHealth drops all cached probe results, e.g. when the daemon starts.
func (d *Daemon) resetConstituentHealth() {
	d.constituentHealthMu.Lock()
	d.constituentHealthResults = make(map[string]constituentHealthResult)
	d.constituentHealthMu.Unlock()
}

// invalidateConstituentHealth drops the cached probe result for a constituent.
func (d *Daemon) invalidateConstituentHealth(name string) {
	d.constituentHealthMu.Lock()
	delete(d.constituentHealthResults, name)
	d.constituentHealthMu.Unlock()
}

// constituentHealthTask schedules health checks for the constituents owned by this member.
func (d *Daemon) constituentHealthTask() (task.Func, task.Schedule) {
	f := func(ctx context.Context) {
		d.checkConstituentHealth(ctx)
	}

	return f, task.Every(constituentHealthInterval)
}

// checkConstituentHealth probes the locally owned constituents and records their state.
func (d *Daemon) checkConstituentHealth(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}

	s := d.State()
	if s.Endpoints == nil || s.DB == nil || s.DB.Cluster == nil {
		return
	}

	networkCert := s.Endpoints.NetworkCert()
	if networkCert == nil {
		return
	}

	targets, err := d.localConstituentProbeTargets(ctx)
	if err != nil {
		logger.Warn("Failed loading constituents for health checks", logger.Ctx{"err": err})
		return
	}

	current := make(map[string]struct{}, len(targets))
	for _, target := range targets {
		current[target.row.Name] = struct{}{}
	}

	d.constituentHealthMu.Lock()
	for name := range d.constituentHealthResults {
		_, ok := current[name]
		if !ok {
			delete(d.constituentHealthResults, name)
		}
	}
	d.constituentHealthMu.Unlock()

	host := networkCert.KeyPair()
	for _, target := range targets {
		if ctx.Err() != nil {
			return
		}

		probeCtx, cancel := context.WithTimeout(ctx, constituentHealthTimeout)
		status, probeErr := probeConstituent(probeCtx, target.row.Address, host, target.certificate)
		cancel()

		result := constituentHealthResult{
			address:    target.row.Address,
			identityID: target.row.IdentityID,
			reachable:  probeErr == nil,
			checkedAt:  time.Now(),
		}

		diagnostic := ""
		if probeErr == nil {
			result.compatible = constituentAgentCompatible(status)
			if !result.compatible {
				diagnostic = constituentAgentIncompatibility(status)
			}
		}

		d.storeConstituentHealth(target.row.Name, result, diagnostic)
	}
}

func (d *Daemon) storeConstituentHealth(name string, result constituentHealthResult, diagnostic string) {
	d.constituentHealthMu.Lock()
	previous, existed := d.constituentHealthResults[name]
	if d.constituentHealthResults == nil {
		d.constituentHealthResults = make(map[string]constituentHealthResult)
	}

	d.constituentHealthResults[name] = result
	d.constituentHealthMu.Unlock()

	if diagnostic == "" || (existed && !previous.compatible) {
		return
	}

	logger.Warn("Constituent agent is incompatible", logger.Ctx{
		"constituent": name,
		"address":     result.address,
		"diagnostic":  diagnostic,
	})
}

// localConstituentProbeTargets returns the constituents owned by this member with their pinned certificates.
func (d *Daemon) localConstituentProbeTargets(ctx context.Context) ([]constituentProbeTarget, error) {
	var rows []dbCluster.ConstituentProbeRow
	err := d.db.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		memberID := tx.GetNodeID()
		if memberID == 0 {
			return nil
		}

		var err error
		rows, err = dbCluster.GetConstituentProbeRows(ctx, tx.Tx(), memberID)
		return err
	})
	if err != nil {
		return nil, err
	}

	targets := make([]constituentProbeTarget, 0, len(rows))
	for _, row := range rows {
		cert, err := shared.ParseCert([]byte(row.Certificate))
		if err != nil {
			return nil, fmt.Errorf("Failed parsing certificate for constituent %q: %w", row.Name, err)
		}

		targets = append(targets, constituentProbeTarget{row: row.ConstituentRow, certificate: cert})
	}

	return targets, nil
}

// constituentState returns the trust and reachability state of a constituent.
func (d *Daemon) constituentState(ctx context.Context, tx *db.ClusterTx, row dbCluster.ConstituentRow) (api.ConstituentState, error) {
	trusted := false

	identity, err := dbCluster.GetIdentityByID(ctx, tx.Tx(), row.IdentityID)
	if err != nil {
		if !api.StatusErrorCheck(err, http.StatusNotFound) {
			return api.ConstituentState{}, err
		}
	} else {
		trusted = identity.AuthMethod == api.AuthenticationMethodTLS && identity.Type == api.IdentityTypeCertificateConstituent
	}

	return api.ConstituentState{
		Trusted:   trusted,
		Reachable: trusted && d.constituentReachable(row),
	}, nil
}

// constituentReachable reports whether the latest authenticated probe of a constituent succeeded.
func (d *Daemon) constituentReachable(row dbCluster.ConstituentRow) bool {
	d.constituentHealthMu.Lock()
	result, ok := d.constituentHealthResults[row.Name]
	d.constituentHealthMu.Unlock()

	if !ok || !result.reachable {
		return false
	}

	if result.address != row.Address || result.identityID != row.IdentityID {
		return false
	}

	return time.Since(result.checkedAt) <= constituentHealthMaxAge
}

// constituentUsable reports whether this member may send work to a constituent.
// It fails closed when the constituent is not locally owned, is no longer trusted,
// cannot be reached over authenticated TLS, or runs an unsupported agent API.
func (d *Daemon) constituentUsable(name string) bool {
	if d == nil || d.shutdownCtx.Err() != nil || d.db == nil || d.db.Cluster == nil {
		return false
	}

	var row *dbCluster.ConstituentRow
	trusted := false
	err := d.db.Cluster.Transaction(d.shutdownCtx, func(ctx context.Context, tx *db.ClusterTx) error {
		constituent, err := dbCluster.GetConstituent(ctx, tx.Tx(), name)
		if err != nil {
			return err
		}

		row = constituent
		if constituent.MemberID != tx.GetNodeID() {
			return nil
		}

		identity, err := dbCluster.GetIdentityByID(ctx, tx.Tx(), constituent.IdentityID)
		if err != nil {
			if api.StatusErrorCheck(err, http.StatusNotFound) {
				return nil
			}

			return err
		}

		trusted = identity.AuthMethod == api.AuthenticationMethodTLS && identity.Type == api.IdentityTypeCertificateConstituent
		return nil
	})
	if err != nil || row == nil || !trusted {
		return false
	}

	d.constituentHealthMu.Lock()
	result, ok := d.constituentHealthResults[row.Name]
	d.constituentHealthMu.Unlock()

	if !ok || !result.reachable || !result.compatible {
		return false
	}

	if result.address != row.Address || result.identityID != row.IdentityID {
		return false
	}

	return time.Since(result.checkedAt) <= constituentHealthMaxAge
}

func constituentAgentCompatible(status *api.DPUAgentStatus) bool {
	if status == nil || status.APIVersion != version.APIVersion {
		return false
	}

	for _, extension := range status.APIExtensions {
		_, ok := constituentAgentExtensions[extension]
		if !ok {
			return false
		}
	}

	return true
}

func constituentAgentIncompatibility(status *api.DPUAgentStatus) string {
	if status == nil {
		return "Agent did not return a status"
	}

	if status.APIVersion != version.APIVersion {
		return fmt.Sprintf("Unsupported agent API version %q", status.APIVersion)
	}

	for _, extension := range status.APIExtensions {
		_, ok := constituentAgentExtensions[extension]
		if !ok {
			return fmt.Sprintf("Unsupported agent API extension %q", extension)
		}
	}

	return ""
}
