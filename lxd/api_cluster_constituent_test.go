package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/canonical/lxd/client"
	"github.com/canonical/lxd/lxd/db"
	dbCluster "github.com/canonical/lxd/lxd/db/cluster"
	"github.com/canonical/lxd/shared"
	"github.com/canonical/lxd/shared/api"
	"github.com/canonical/lxd/shared/entity"
)

const constituentCollectionPath = "/1.0/cluster/constituents"

const (
	constituentAgentNormal int32 = iota
	constituentAgentHang
	constituentAgentUnsupportedVersion
	constituentAgentUnsupportedExtension
)

type constituentFixture struct {
	d      *Daemon
	admin  lxd.InstanceServer
	peer   *http.Client
	cert   string
	addr   string
	mode   *atomic.Int32
	probes *atomic.Int32
}

func newConstituentFixture(t *testing.T) constituentFixture {
	t.Helper()

	d, cleanup := newTestDaemon(t)
	t.Cleanup(cleanup)
	cluster := clusterFixture{t: t}
	admin := cluster.ClientUnix(d)
	cluster.EnableNetworkingWithClusterAddress(d)
	op, err := admin.UpdateCluster(api.ClusterPut{ServerName: "owner", Enabled: true}, "")
	require.NoError(t, err)
	require.NoError(t, op.Wait())

	cert, key, err := shared.GenerateMemCert(false, shared.CertOptions{})
	require.NoError(t, err)
	pair, err := tls.X509KeyPair(cert, key)
	require.NoError(t, err)
	host := d.endpoints.NetworkCert().KeyPair()
	verifyHost := func(cs tls.ConnectionState) error {
		if len(cs.PeerCertificates) == 0 || !bytes.Equal(cs.PeerCertificates[0].Raw, host.Certificate[0]) {
			return errors.New("Unexpected LXD network certificate")
		}

		return nil
	}

	mode := &atomic.Int32{}
	probes := &atomic.Int32{}
	agent := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/1.0" {
			http.NotFound(w, r)
			return
		}

		probes.Add(1)
		apiVersion := "1.0"
		extensions := []string{}
		switch mode.Load() {
		case constituentAgentHang:
			<-r.Context().Done()
			return
		case constituentAgentUnsupportedVersion:
			apiVersion = "77.0"
		case constituentAgentUnsupportedExtension:
			extensions = []string{"unknown_dpu_feature"}
		}

		metadata, err := json.Marshal(api.DPUAgentStatus{APIVersion: apiVersion, APIExtensions: extensions})
		if err != nil {
			t.Error(err)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		err = json.NewEncoder(w).Encode(api.Response{
			Type:       api.SyncResponse,
			Status:     "Success",
			StatusCode: http.StatusOK,
			Metadata:   metadata,
		})
		if err != nil {
			t.Error(err)
		}
	}))
	agent.TLS = &tls.Config{Certificates: []tls.Certificate{pair}, ClientAuth: tls.RequireAnyClientCert, VerifyConnection: verifyHost}
	agent.StartTLS()
	t.Cleanup(agent.Close)
	transport := &http.Transport{TLSClientConfig: &tls.Config{
		Certificates:       []tls.Certificate{pair},
		InsecureSkipVerify: true,
		VerifyConnection:   verifyHost,
	}}
	t.Cleanup(transport.CloseIdleConnections)
	return constituentFixture{d: d, admin: admin, peer: &http.Client{Transport: transport, Timeout: 10 * time.Second}, cert: string(cert), addr: agent.Listener.Addr().String(), mode: mode, probes: probes}
}

func (f constituentFixture) token(t *testing.T, name string) api.CertificateAddToken {
	t.Helper()

	resp, _, err := f.admin.RawQuery(http.MethodPost, constituentCollectionPath, api.ConstituentPost{Name: name, Type: api.ConstituentTypeDPU}, "")
	require.NoError(t, err)
	require.Equal(t, api.AsyncResponse, resp.Type)
	op, err := resp.MetadataAsOperation()
	require.NoError(t, err)
	data, err := json.Marshal(op.Metadata)
	require.NoError(t, err)
	var token api.CertificateAddToken
	require.NoError(t, json.Unmarshal(data, &token))
	return token
}

func (f constituentFixture) peerRequest(t *testing.T, method string, path string, body any) int {
	t.Helper()

	data, err := json.Marshal(body)
	require.NoError(t, err)
	req, err := http.NewRequestWithContext(t.Context(), method, "https://"+f.d.endpoints.NetworkAddress()+path, bytes.NewReader(data))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	resp, err := f.peer.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	return resp.StatusCode
}

func (f constituentFixture) accept(t *testing.T, token api.CertificateAddToken, address string) int {
	t.Helper()
	return f.peerRequest(t, http.MethodPost, constituentCollectionPath+"/accept", api.ConstituentJoinPost{Token: token.String(), Address: address})
}

func (f constituentFixture) certificateCount(t *testing.T) int {
	t.Helper()

	var count int
	require.NoError(t, f.d.db.Cluster.Transaction(t.Context(), func(ctx context.Context, tx *db.ClusterTx) error {
		return tx.Tx().QueryRowContext(ctx, "SELECT count(*) FROM certificates WHERE certificate = ?", f.cert).Scan(&count)
	}))
	return count
}

func TestConstituentJoinValidation(t *testing.T) {
	f := newConstituentFixture(t)
	for _, name := range []string{"accept", "remote:dpu", "a/b"} {
		_, _, err := f.admin.RawQuery(http.MethodPost, constituentCollectionPath, api.ConstituentPost{Name: name, Type: api.ConstituentTypeDPU}, "")
		require.True(t, api.StatusErrorCheck(err, http.StatusBadRequest), "%s: %v", name, err)
	}

	const clientPath = "/1.0/auth/identities/tls"
	response, _, err := f.admin.RawQuery(http.MethodPost, clientPath, api.IdentitiesTLSPost{Name: "client", Token: true}, "")
	require.NoError(t, err)
	var clientToken api.CertificateAddToken
	require.NoError(t, json.Unmarshal(response.Metadata, &clientToken))
	clientToken.Type = api.IdentityTypeCertificateConstituent
	require.Equal(t, http.StatusForbidden, f.accept(t, clientToken, f.addr))

	token := f.token(t, "dpu0")
	wrongType := token
	wrongType.Type = api.IdentityTypeCertificateClient
	require.Equal(t, http.StatusForbidden, f.peerRequest(t, http.MethodPost, clientPath, api.IdentitiesTLSPost{TrustToken: wrongType.String()}))
	wrongName := token
	wrongName.ClientName = "other"
	require.Equal(t, http.StatusForbidden, f.accept(t, wrongName, f.addr))
	for _, address := range []string{"localhost:8443", "127.0.0.1", "https://127.0.0.1:8443", "127.0.0.1:0", "127.0.0.1:65536"} {
		require.Equal(t, http.StatusBadRequest, f.accept(t, token, address), address)
	}

	wrongAgent := httptest.NewTLSServer(http.NotFoundHandler())
	t.Cleanup(wrongAgent.Close)
	require.Equal(t, http.StatusBadRequest, f.accept(t, token, wrongAgent.Listener.Addr().String()))
	_, _, err = f.admin.RawQuery(http.MethodGet, entity.ConstituentURL("dpu0").String()+"/state", nil, "")
	require.True(t, api.StatusErrorCheck(err, http.StatusNotFound), "%v", err)
	require.Zero(t, f.certificateCount(t))

	// The failed joins did not consume the token. Normalize an IPv4-mapped address on success.
	host, port, err := net.SplitHostPort(f.addr)
	require.NoError(t, err)
	require.Equal(t, http.StatusCreated, f.accept(t, token, net.JoinHostPort("::ffff:"+host, port)))
	require.Equal(t, http.StatusForbidden, f.accept(t, token, f.addr))
	require.Equal(t, http.StatusForbidden, f.peerRequest(t, http.MethodGet, constituentCollectionPath, nil))
	resp, _, err := f.admin.RawQuery(http.MethodGet, entity.ConstituentURL("dpu0").String(), nil, "")
	require.NoError(t, err)
	var record api.Constituent
	require.NoError(t, json.Unmarshal(resp.Metadata, &record))
	require.Equal(t, f.addr, record.Address)
	var fields map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(resp.Metadata, &fields))
	require.NotContains(t, fields, "state")

	resp, _, err = f.admin.RawQuery(http.MethodGet, entity.ConstituentURL("dpu0").String()+"/state", nil, "")
	require.NoError(t, err)
	var state api.ConstituentState
	require.NoError(t, json.Unmarshal(resp.Metadata, &state))
	require.True(t, state.Trusted)

	resp, _, err = f.admin.RawQuery(http.MethodGet, constituentCollectionPath+"?recursion=1", nil, "")
	require.NoError(t, err)
	var results []api.ConstituentInfo
	require.NoError(t, json.Unmarshal(resp.Metadata, &results))
	require.Len(t, results, 1)
	require.Equal(t, record, results[0].Constituent)
	require.True(t, results[0].State.Trusted)
}

func TestConstituentTokenExpiryUTC(t *testing.T) {
	f := newConstituentFixture(t)
	for _, tt := range []struct{ name, expiry string }{
		{name: "configured", expiry: "1d"},
		// An empty config value restores the default. Whitespace parses as no expiry.
		{name: "fallback", expiry: " "},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, _, err := f.admin.RawQuery(http.MethodPatch, "/1.0", api.ServerPut{Config: map[string]any{"core.remote_token_expiry": tt.expiry}}, "")
			require.NoError(t, err)
			require.Equal(t, tt.expiry, f.d.State().GlobalConfig.RemoteTokenExpiry())

			token := f.token(t, tt.name)
			require.True(t, token.ExpiresAt.After(time.Now()))
			require.Same(t, time.UTC, token.ExpiresAt.Location())

			var metadata dbCluster.PendingTLSMetadata
			err = f.d.db.Cluster.Transaction(t.Context(), func(ctx context.Context, tx *db.ClusterTx) error {
				identity, err := dbCluster.GetPendingTLSIdentityByTypeAndTokenSecret(ctx, tx.Tx(), api.IdentityTypeCertificateConstituentPending, token.Secret)
				if err != nil {
					return err
				}

				return json.Unmarshal([]byte(identity.Metadata), &metadata)
			})
			require.NoError(t, err)
			require.Equal(t, token.ExpiresAt, metadata.Expiry)
		})
	}
}

func TestConstituentAPIRemoval(t *testing.T) {
	f := newConstituentFixture(t)
	token := f.token(t, "dpu0")
	require.Equal(t, http.StatusCreated, f.accept(t, token, f.addr))
	path := entity.ConstituentURL(token.ClientName).String()
	var identityID int64
	require.NoError(t, f.d.db.Cluster.Transaction(t.Context(), func(ctx context.Context, tx *db.ClusterTx) error {
		row, err := dbCluster.GetConstituent(ctx, tx.Tx(), token.ClientName)
		if err != nil {
			return err
		}

		identityID = row.IdentityID
		return nil
	}))
	require.Equal(t, 1, f.certificateCount(t))
	_, _, err := f.admin.RawQuery(http.MethodDelete, path, nil, "")
	require.NoError(t, err)
	for _, deleted := range []string{path, path + "/state"} {
		_, _, err = f.admin.RawQuery(http.MethodGet, deleted, nil, "")
		require.True(t, api.StatusErrorCheck(err, http.StatusNotFound), "%v", err)
	}

	require.NoError(t, f.d.db.Cluster.Transaction(t.Context(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := dbCluster.GetIdentityByID(ctx, tx.Tx(), identityID)
		if api.StatusErrorCheck(err, http.StatusNotFound) {
			return nil
		}

		return errors.New("Constituent identity was not removed")
	}))
	require.Zero(t, f.certificateCount(t))
}

func TestConstituentAPIConfig(t *testing.T) {
	f := newConstituentFixture(t)
	token := f.token(t, "dpu0")
	require.Equal(t, http.StatusCreated, f.accept(t, token, f.addr))
	path := entity.ConstituentURL(token.ClientName).String()
	update := func(method string, etag string, config map[string]string) error {
		_, _, err := f.admin.RawQuery(method, path, api.ConstituentPut{Config: config}, etag)
		return err
	}

	assertConfig := func(want map[string]string) string {
		t.Helper()
		resp, etag, err := f.admin.RawQuery(http.MethodGet, path, nil, "")
		require.NoError(t, err)
		var record api.Constituent
		require.NoError(t, json.Unmarshal(resp.Metadata, &record))
		require.Equal(t, want, record.Config)
		return etag
	}

	initial := map[string]string{"user.keep": "value", "user.unset": "old", "user.change": "old"}
	require.NoError(t, update(http.MethodPut, "", initial))
	etag := assertConfig(initial)
	require.NotEmpty(t, etag)
	require.NoError(t, update(http.MethodPatch, etag, map[string]string{"user.change": "new", "user.unset": ""}))
	patched := map[string]string{"user.keep": "value", "user.change": "new"}
	assertConfig(patched)
	err := update(http.MethodPatch, etag, map[string]string{"user.keep": "stale"})
	require.True(t, api.StatusErrorCheck(err, http.StatusPreconditionFailed), "%v", err)
	for _, method := range []string{http.MethodPatch, http.MethodPut} {
		err = update(method, "", map[string]string{"user.keep": "mutated", "invalid.key": "value"})
		require.True(t, api.StatusErrorCheck(err, http.StatusBadRequest), "%v", err)
		assertConfig(patched)
	}

	replaced := map[string]string{"user.change": "replacement"}
	require.NoError(t, update(http.MethodPut, "", replaced))
	assertConfig(replaced)
}
