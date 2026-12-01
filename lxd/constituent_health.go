package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net/http"
	"sync"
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
	constituentHealthInterval   = 2 * time.Second
	constituentHealthTimeout    = 2 * time.Second
	constituentHealthBaseMaxAge = 3 * constituentHealthInterval

	// constituentHealthProbeLimit bounds how many constituents one sweep probes at once.
	constituentHealthProbeLimit = 8
)

// constituentAgentExtensions lists the DPU agent API extensions this LXD understands.
var constituentAgentExtensions = map[string]struct{}{}

type constituentHealthResult struct {
	address    string
	identityID int64
	reachable  bool
	compatible bool
	checkedAt  time.Time
	queueDelay time.Duration
}

// constituentProbeQueueDelay is the time a target can spend waiting for earlier batches.
func constituentProbeQueueDelay(targetCount int) time.Duration {
	return time.Duration(max(0, targetCount-1)/constituentHealthProbeLimit) * constituentHealthTimeout
}

type constituentProbeTarget struct {
	row         dbCluster.ConstituentRow
	certificate *x509.Certificate
}

// constituentProbeConn is the cached transport used to probe a constituent.
type constituentProbeConn struct {
	identityID  int64
	address     string
	fingerprint string
	transport   *http.Transport
}

// resetConstituentHealth drops all cached probe results, e.g. when the daemon starts.
func (d *Daemon) resetConstituentHealth() {
	d.constituentHealthMu.Lock()
	conns := d.constituentProbeConns
	d.constituentHealthResults = make(map[string]constituentHealthResult)
	d.constituentHealthQueue = 0
	d.constituentProbeConns = make(map[string]constituentProbeConn)
	d.constituentHealthMu.Unlock()

	for _, conn := range conns {
		conn.transport.CloseIdleConnections()
	}
}

// invalidateConstituentHealth drops the cached probe result and transport for a constituent.
func (d *Daemon) invalidateConstituentHealth(name string) {
	d.constituentHealthMu.Lock()
	delete(d.constituentHealthResults, name)
	conn, ok := d.constituentProbeConns[name]
	delete(d.constituentProbeConns, name)
	d.constituentHealthMu.Unlock()

	if ok {
		conn.transport.CloseIdleConnections()
	}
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

	queueDelay := constituentProbeQueueDelay(len(targets))
	d.constituentHealthMu.Lock()
	d.constituentHealthQueue = queueDelay
	for name := range d.constituentHealthResults {
		_, ok := current[name]
		if !ok {
			delete(d.constituentHealthResults, name)
		}
	}

	for name, conn := range d.constituentProbeConns {
		_, ok := current[name]
		if !ok {
			delete(d.constituentProbeConns, name)
			conn.transport.CloseIdleConnections()
		}
	}

	d.constituentHealthMu.Unlock()

	// Bound concurrent probes without assuming that a sweep finishes in one batch.
	probes := make(chan struct{}, constituentHealthProbeLimit)
	var wg sync.WaitGroup
	for _, target := range targets {
		wg.Add(1)

		go func(target constituentProbeTarget) {
			defer wg.Done()

			if ctx.Err() != nil {
				return
			}

			select {
			case probes <- struct{}{}:
				defer func() { <-probes }()
			case <-ctx.Done():
				return
			}

			probeCtx, cancel := context.WithTimeout(ctx, constituentHealthTimeout)
			status, probeErr := d.probeConstituentTarget(probeCtx, target)
			cancel()

			result := constituentHealthResult{
				address:    target.row.Address,
				identityID: target.row.IdentityID,
				reachable:  probeErr == nil,
				checkedAt:  time.Now(),
				queueDelay: queueDelay,
			}

			diagnostic := ""
			if probeErr == nil {
				result.compatible = constituentAgentCompatible(status)
				if !result.compatible {
					diagnostic = constituentAgentIncompatibility(status)
				}
			}

			d.storeConstituentHealth(target.row.Name, result, diagnostic)
		}(target)
	}

	wg.Wait()
}

func (d *Daemon) storeConstituentHealth(name string, result constituentHealthResult, diagnostic string) {
	d.constituentHealthMu.Lock()
	previous, existed := d.constituentHealthResults[name]
	if d.constituentHealthResults == nil {
		d.constituentHealthResults = make(map[string]constituentHealthResult)
	}

	d.constituentHealthResults[name] = result
	d.constituentHealthMu.Unlock()

	// Log the incompatibility once per episode: skip it when the agent was
	// already reachable and reported incompatible on the previous sweep.
	if diagnostic == "" || (existed && previous.reachable && !previous.compatible) {
		return
	}

	logger.Warn("Constituent agent is incompatible", logger.Ctx{
		"constituent": name,
		"address":     result.address,
		"diagnostic":  diagnostic,
	})
}

// probeConstituentTarget probes a constituent over its cached transport,
// authenticating with the current network certificate on every handshake.
func (d *Daemon) probeConstituentTarget(ctx context.Context, target constituentProbeTarget) (*api.DPUAgentStatus, error) {
	transport := d.constituentProbeTransport(target.row.Name, target.row.IdentityID, target.row.Address, target.certificate)
	return probeConstituentStatus(ctx, target.row.Address, transport)
}

// constituentProbeTransport returns the cached transport for a constituent,
// replacing it when the constituent's identity, address, or certificate changes.
func (d *Daemon) constituentProbeTransport(name string, identityID int64, address string, leaf *x509.Certificate) *http.Transport {
	fingerprint := shared.CertFingerprint(leaf)

	d.constituentHealthMu.Lock()
	defer d.constituentHealthMu.Unlock()

	conn, ok := d.constituentProbeConns[name]
	if ok && conn.identityID == identityID && conn.address == address && conn.fingerprint == fingerprint {
		return conn.transport
	}

	if ok {
		conn.transport.CloseIdleConnections()
	}

	if d.constituentProbeConns == nil {
		d.constituentProbeConns = make(map[string]constituentProbeConn)
	}

	transport := newAgentTransport(func() (tls.Certificate, error) {
		s := d.State()
		if s == nil || s.Endpoints == nil || s.Endpoints.NetworkCert() == nil {
			return tls.Certificate{}, errors.New("LXD network certificate is unavailable")
		}

		return s.Endpoints.NetworkCert().KeyPair(), nil
	}, leaf)
	d.constituentProbeConns[name] = constituentProbeConn{
		identityID:  identityID,
		address:     address,
		fingerprint: fingerprint,
		transport:   transport,
	}

	return transport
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
	result, ok := d.cachedConstituentHealth(row)
	return ok && result.reachable
}

// cachedConstituentHealth returns a fresh probe result for the given constituent.
func (d *Daemon) cachedConstituentHealth(row dbCluster.ConstituentRow) (constituentHealthResult, bool) {
	d.constituentHealthMu.Lock()
	result, ok := d.constituentHealthResults[row.Name]
	queueDelay := d.constituentHealthQueue
	d.constituentHealthMu.Unlock()

	if !ok || result.address != row.Address || result.identityID != row.IdentityID {
		return constituentHealthResult{}, false
	}

	// A probe may finish in the first batch of one sweep and in the last
	// batch of the next. Allow for both queues, even if the target count changes.
	maxAge := constituentHealthBaseMaxAge + result.queueDelay + queueDelay
	return result, time.Since(result.checkedAt) <= maxAge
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

	result, ok := d.cachedConstituentHealth(*row)
	return ok && result.reachable && result.compatible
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
