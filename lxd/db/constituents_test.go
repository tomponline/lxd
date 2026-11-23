//go:build linux && cgo && !agent

package db_test

import (
	"database/sql"
	"encoding/json"
	"net/http"
	"path/filepath"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/canonical/lxd/lxd/db"
	"github.com/canonical/lxd/lxd/db/cluster"
	"github.com/canonical/lxd/lxd/db/query"
	"github.com/canonical/lxd/lxd/identity"
	"github.com/canonical/lxd/shared"
	"github.com/canonical/lxd/shared/api"
	"github.com/canonical/lxd/shared/entity"
)

func TestConstituentDirectoryUpgrade(t *testing.T) {
	ctx := t.Context()
	dsn := filepath.Join(t.TempDir(), "cluster.db") + "?_foreign_keys=1"
	conn, err := sql.Open("sqlite3", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	old := cluster.Schema()
	old.Trim(92)
	_, err = old.Ensure(conn)
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, `INSERT INTO nodes (id, name, description, address, schema, api_extensions, arch)
VALUES (2, 'owner', '', '192.0.2.1:8443', 92, 1, 1)`)
	require.NoError(t, err)

	previousVersion, err := cluster.Schema().Ensure(conn)
	require.NoError(t, err)
	require.Equal(t, 92, previousVersion)

	tx, err := conn.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func(tx *sql.Tx) { _ = tx.Rollback() }(tx)

	identifier := uuid.New()
	identityID, err := query.Create(ctx, tx, cluster.IdentitiesRow{
		AuthMethod: api.AuthenticationMethodTLS,
		Type:       api.IdentityTypeCertificateConstituentPending,
		Identifier: identifier.String(),
		Name:       "dpu0",
		Metadata: `{
			"secret":"join-secret", "expiry":"2026-12-01T00:00:00Z", "member_id":2, "type":"dpu",
			"extra":{"type":"preserved", "sequence":9007199254740993}
		}`,
	})
	require.NoError(t, err)
	pending, err := cluster.GetPendingTLSIdentityByTokenSecret(ctx, tx, "join-secret")
	require.NoError(t, err)
	require.Equal(t, identityID, pending.ID)
	require.Equal(t, cluster.IdentityType(api.IdentityTypeCertificateConstituentPending), pending.Type)
	byName, err := cluster.GetPendingConstituentIdentityByName(ctx, tx, pending.Name)
	require.NoError(t, err)
	require.Equal(t, pending, byName)

	certPEM, _, err := shared.GenerateMemCert(false, shared.CertOptions{})
	require.NoError(t, err)
	cert, err := shared.ParseCert(certPEM)
	require.NoError(t, err)
	require.NoError(t, cluster.ActivateTLSIdentity(ctx, tx, identifier, cert))
	_, err = cluster.GetPendingTLSIdentityByTokenSecret(ctx, tx, "join-secret")
	require.True(t, api.StatusErrorCheck(err, http.StatusNotFound), "%v", err)
	_, err = cluster.GetPendingConstituentIdentityByName(ctx, tx, pending.Name)
	require.True(t, api.StatusErrorCheck(err, http.StatusNotFound), "%v", err)

	row := cluster.ConstituentRow{Type: api.ConstituentTypeDPU, MemberID: 2, Name: "dpu0", Address: "192.0.2.10:8443", IdentityID: identityID}
	row.ID, err = cluster.CreateConstituent(ctx, tx, row)
	require.NoError(t, err)
	store := cluster.ConstituentsConfigStore()
	require.NoError(t, store.Set(ctx, tx, row.ID, map[string]string{"user.old": "old"}))
	config := map[string]string{"user.test": "value"}
	require.NoError(t, store.Set(ctx, tx, row.ID, config))
	require.NoError(t, tx.Commit())
	require.NoError(t, conn.Close())

	reopened, err := sql.Open("sqlite3", dsn)
	require.NoError(t, err)
	defer func() { _ = reopened.Close() }()

	tx, err = reopened.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()

	got, err := cluster.GetConstituent(ctx, tx, row.Name)
	require.NoError(t, err)
	require.Equal(t, row, *got)
	gotConfig, err := store.GetByEntityID(ctx, tx, row.ID)
	require.NoError(t, err)
	require.Equal(t, config, gotConfig)
	memberName, err := cluster.GetNodeName(ctx, tx, got.MemberID)
	require.NoError(t, err)
	require.Equal(t, "owner", memberName)
	_, err = cluster.GetNodeName(ctx, tx, -1)
	require.ErrorIs(t, err, sql.ErrNoRows)

	for _, tt := range []struct {
		name, address string
		want          bool
	}{
		{name: row.Name, address: "192.0.2.20:8443", want: true},
		{name: "another", address: row.Address, want: true},
		{name: "another", address: "192.0.2.20:8443", want: false},
	} {
		exists, err := cluster.ConstituentExistsByNameOrAddress(ctx, tx, tt.name, tt.address)
		require.NoError(t, err)
		require.Equal(t, tt.want, exists, "%s at %s", tt.name, tt.address)
	}

	active, err := cluster.GetIdentityByID(ctx, tx, identityID)
	require.NoError(t, err)
	require.Equal(t, cluster.IdentityType(api.IdentityTypeCertificateConstituent), active.Type)
	require.Equal(t, shared.CertFingerprint(cert), active.Identifier)
	require.JSONEq(t, `{"extra":{"type":"preserved","sequence":9007199254740993}}`, active.Metadata)
	require.Contains(t, active.Metadata, "9007199254740993")
	pems, err := cluster.GetIdentitiesPEMCertificates(ctx, tx, &identityID)
	require.NoError(t, err)
	require.Equal(t, []string{string(certPEM)}, pems[identityID])

	constituentType, err := identity.New(string(active.Type))
	require.NoError(t, err)
	require.False(t, constituentType.IsAdmin())
	require.False(t, constituentType.IsFineGrained())
	require.False(t, constituentType.IsCacheable())

	url, err := cluster.GetEntityURL(ctx, tx, entity.TypeClusterConstituent, int(row.ID))
	require.NoError(t, err)
	require.Equal(t, "/1.0/cluster/constituents/dpu0", url.String())
	ref, err := cluster.GetEntityReferenceFromURL(ctx, tx, entity.ConstituentURL(row.Name))
	require.NoError(t, err)
	require.EqualValues(t, row.ID, ref.EntityID)
}

func TestConstituentRemoval(t *testing.T) {
	ctx := t.Context()
	clusterTx, cleanup := db.NewTestClusterTx(t)
	defer cleanup()
	tx := clusterTx.Tx()
	owner, err := clusterTx.CreateNode("owner", "192.0.2.1:8443")
	require.NoError(t, err)
	other, err := clusterTx.CreateNode("other", "192.0.2.2:8443")
	require.NoError(t, err)

	seed := func(memberID int64, name string, address string) (cluster.ConstituentRow, string) {
		t.Helper()
		cert, _, err := shared.GenerateMemCert(false, shared.CertOptions{})
		require.NoError(t, err)
		fingerprint, err := shared.CertFingerprintStr(string(cert))
		require.NoError(t, err)
		identityID, err := cluster.CreateTLSIdentity(ctx, tx, name, api.IdentityTypeCertificateConstituent, fingerprint, string(cert))
		require.NoError(t, err)
		row := cluster.ConstituentRow{Type: api.ConstituentTypeDPU, MemberID: memberID, Name: name, Address: address, IdentityID: identityID}
		row.ID, err = cluster.CreateConstituent(ctx, tx, row)
		require.NoError(t, err)
		require.NoError(t, cluster.ConstituentsConfigStore().Set(ctx, tx, row.ID, map[string]string{"user.test": name}))
		return row, fingerprint
	}

	first, firstFingerprint := seed(owner, "dpu0", "192.0.2.10:8443")
	second, secondFingerprint := seed(owner, "dpu1", "192.0.2.11:8443")
	third, thirdFingerprint := seed(owner, "dpu2", "192.0.2.12:8443")
	retained, retainedFingerprint := seed(other, "dpu3", "192.0.2.13:8443")
	pending := func(memberID int64, name string, identityType cluster.IdentityType) int64 {
		t.Helper()
		metadata, err := json.Marshal(map[string]int64{"member_id": memberID})
		require.NoError(t, err)
		id, err := query.Create(ctx, tx, cluster.IdentitiesRow{
			AuthMethod: api.AuthenticationMethodTLS,
			Type:       identityType,
			Identifier: uuid.NewString(),
			Name:       name,
			Metadata:   string(metadata),
		})
		require.NoError(t, err)
		return id
	}

	ownerPending := pending(owner, "owner-pending", api.IdentityTypeCertificateConstituentPending)
	otherPending := pending(other, "other-pending", api.IdentityTypeCertificateConstituentPending)
	clientPending := pending(owner, "client-pending", api.IdentityTypeCertificateClientPending)

	trusted, err := cluster.GetTrustedConstituentIdentities(ctx, tx)
	require.NoError(t, err)
	require.Equal(t, map[int64]struct{}{first.IdentityID: {}, second.IdentityID: {}, third.IdentityID: {}, retained.IdentityID: {}}, trusted)

	probeRows, err := cluster.GetConstituentProbeRows(ctx, tx, owner)
	require.NoError(t, err)
	require.Len(t, probeRows, 3)
	for i, row := range []cluster.ConstituentRow{first, second, third} {
		require.Equal(t, row, probeRows[i].ConstituentRow)
	}

	fingerprint, err := shared.CertFingerprintStr(probeRows[0].Certificate)
	require.NoError(t, err)
	require.Equal(t, firstFingerprint, fingerprint)

	assertRemoved := func(row cluster.ConstituentRow, fingerprint string) {
		t.Helper()
		_, err := cluster.GetConstituent(ctx, tx, row.Name)
		require.True(t, api.StatusErrorCheck(err, http.StatusNotFound), "%v", err)
		_, err = cluster.GetIdentityByID(ctx, tx, row.IdentityID)
		require.True(t, api.StatusErrorCheck(err, http.StatusNotFound), "%v", err)
		var id int64
		require.ErrorIs(t, tx.QueryRowContext(ctx, "SELECT id FROM certificates WHERE fingerprint = ?", fingerprint).Scan(&id), sql.ErrNoRows)
		require.ErrorIs(t, tx.QueryRowContext(ctx, "SELECT id FROM constituents_config WHERE constituent_id = ?", row.ID).Scan(&id), sql.ErrNoRows)
	}

	require.NoError(t, cluster.DeleteConstituent(ctx, tx, first.Name))
	assertRemoved(first, firstFingerprint)
	remaining, err := cluster.GetConstituents(ctx, tx)
	require.NoError(t, err)
	require.Equal(t, []cluster.ConstituentRow{second, third, retained}, remaining)

	require.NoError(t, clusterTx.RemoveNode(ctx, owner))
	_, err = cluster.GetIdentityByID(ctx, tx, ownerPending)
	require.True(t, api.StatusErrorCheck(err, http.StatusNotFound), "%v", err)
	_, err = cluster.GetIdentityByID(ctx, tx, otherPending)
	require.NoError(t, err)
	_, err = cluster.GetIdentityByID(ctx, tx, clientPending)
	require.NoError(t, err)
	assertRemoved(second, secondFingerprint)
	assertRemoved(third, thirdFingerprint)
	remaining, err = cluster.GetConstituents(ctx, tx)
	require.NoError(t, err)
	require.Equal(t, []cluster.ConstituentRow{retained}, remaining)
	certs, err := cluster.GetIdentitiesPEMCertificates(ctx, tx, &retained.IdentityID)
	require.NoError(t, err)
	require.Len(t, certs[retained.IdentityID], 1)
	fingerprint, err = shared.CertFingerprintStr(certs[retained.IdentityID][0])
	require.NoError(t, err)
	require.Equal(t, retainedFingerprint, fingerprint)
}
