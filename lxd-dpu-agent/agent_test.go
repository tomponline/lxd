package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/canonical/lxd/shared"
	"github.com/canonical/lxd/shared/api"
)

func TestLoadKeyPairAfterInterruptedCreation(t *testing.T) {
	stateDir := t.TempDir()
	staged, err := os.MkdirTemp(stateDir, ".identity-*")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(staged, certFileName), []byte("Unfinished certificate"), 0644))

	pair, err := loadKeyPair(stateDir)
	require.NoError(t, err)

	key, err := os.Stat(filepath.Join(stateDir, identityDirName, keyFileName))
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0600), key.Mode().Perm())

	reloaded, err := loadKeyPair(stateDir)
	require.NoError(t, err)
	require.Equal(t, pair.Certificate, reloaded.Certificate)
}

func TestCreateKeyPairCleansUpAfterPublishFailure(t *testing.T) {
	stateDir := t.TempDir()
	identityPath := filepath.Join(stateDir, identityDirName)
	require.NoError(t, os.WriteFile(identityPath, []byte("Block publication"), 0600))

	err := createKeyPair(stateDir)
	require.ErrorContains(t, err, "Failed publishing agent identity")

	entries, err := os.ReadDir(stateDir)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	require.Equal(t, identityDirName, entries[0].Name())

	require.NoError(t, os.Remove(identityPath))
	_, err = loadKeyPair(stateDir)
	require.NoError(t, err)
}

func TestLoadLegacyKeyPair(t *testing.T) {
	stateDir := t.TempDir()
	certPEM, keyPEM, err := generateKeyPair()
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(stateDir, certFileName), certPEM, 0644))

	_, err = loadKeyPair(stateDir)
	require.ErrorContains(t, err, "Agent certificate and key are incomplete")

	require.NoError(t, os.WriteFile(filepath.Join(stateDir, keyFileName), keyPEM, 0600))
	expected, err := tls.X509KeyPair(certPEM, keyPEM)
	require.NoError(t, err)

	pair, err := loadKeyPair(stateDir)
	require.NoError(t, err)
	require.Equal(t, expected.Certificate, pair.Certificate)
	require.NoDirExists(t, filepath.Join(stateDir, identityDirName))
}

func TestPostJoinTimesOutWaitingForResponse(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		// Accept the request but withhold the response until the test ends.
		// The timer bounds the test even if the client deadline regresses.
		select {
		case <-t.Context().Done():
		case <-time.After(5 * time.Second):
		}
	}))
	t.Cleanup(server.Close)
	address := server.Listener.Addr().String()
	conn, _, err := dialHost(address, certificateFingerprint(server.Certificate()), tls.Certificate{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	_, _, err = postJoin(conn, address, "127.0.0.1:8443", "token", 250*time.Millisecond)
	require.ErrorIs(t, err, os.ErrDeadlineExceeded)
	require.ErrorContains(t, err, "Failed reading join response")
}

func allocateAddress(t *testing.T) string {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	address := listener.Addr().String()
	require.NoError(t, listener.Close())

	return address
}

func TestJoinRestartAndIdempotentRejoin(t *testing.T) {
	stateDir := t.TempDir()
	address := allocateAddress(t)

	var calls atomic.Int32
	var token api.CertificateAddToken
	var host *httptest.Server

	probe := func(certificates []tls.Certificate, expected []byte) error {
		transport := &http.Transport{
			TLSClientConfig: &tls.Config{
				Certificates:       certificates,
				InsecureSkipVerify: true,
				VerifyConnection: func(state tls.ConnectionState) error {
					if len(state.PeerCertificates) == 0 || !bytes.Equal(state.PeerCertificates[0].Raw, expected) {
						return errors.New("Wrong agent certificate")
					}

					return nil
				},
			},
		}

		defer transport.CloseIdleConnections()

		client := &http.Client{Transport: transport, Timeout: time.Second}
		response, err := client.Get("https://" + address + "/1.0")
		if err != nil {
			return err
		}

		defer func() { _ = response.Body.Close() }()

		var body struct {
			Type     string             `json:"type"`
			Metadata api.DPUAgentStatus `json:"metadata"`
		}

		err = json.NewDecoder(response.Body).Decode(&body)
		if err != nil {
			return err
		}

		if response.StatusCode != http.StatusOK || body.Type != string(api.SyncResponse) || body.Metadata.APIVersion != "1.0" || body.Metadata.APIExtensions == nil {
			return fmt.Errorf("Invalid negotiated API: %+v", body)
		}

		return nil
	}

	host = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)

		var body map[string]string
		err := json.NewDecoder(r.Body).Decode(&body)
		if r.Method != http.MethodPost || r.URL.Path != "/1.0/cluster/constituents/accept" || err != nil || len(body) != 2 || body["address"] != address || body["token"] != token.String() || len(r.TLS.PeerCertificates) != 1 {
			http.Error(w, "Bad join", http.StatusBadRequest)

			return
		}

		err = probe(host.TLS.Certificates, r.TLS.PeerCertificates[0].Raw)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)

			return
		}

		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"type":"sync","status":"Success","status_code":200,"metadata":null}`)
	}))
	host.TLS = &tls.Config{ClientAuth: tls.RequireAnyClientCert}
	host.StartTLS()
	defer host.Close()

	token = api.CertificateAddToken{
		ClientName:  "dpu0",
		Type:        api.IdentityTypeCertificateConstituent,
		Addresses:   []string{host.Listener.Addr().String()},
		Fingerprint: fmt.Sprintf("%x", sha256.Sum256(host.Certificate().Raw)),
		Secret:      "join-secret",
		ExpiresAt:   time.Now().Add(time.Hour),
	}

	require.NoError(t, join(stateDir, address, token.String(), false))

	state, err := os.ReadFile(filepath.Join(stateDir, stateFileName))
	require.NoError(t, err)

	agent, err := readKeyPair(filepath.Join(stateDir, identityDirName))
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- serve(ctx, stateDir, address) }()

	require.Eventually(t, func() bool {
		return probe(host.TLS.Certificates, agent.Certificate[0]) == nil
	}, 5*time.Second, 30*time.Millisecond)
	require.Error(t, probe(nil, agent.Certificate[0]), "No client certificate")
	require.Error(t, probe([]tls.Certificate{agent}, agent.Certificate[0]), "Wrong client certificate")

	cancel()

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("Agent did not stop")
	}

	host.Close()
	before := calls.Load()

	require.NoError(t, join(stateDir, address, token.String(), false))

	after, err := os.ReadFile(filepath.Join(stateDir, stateFileName))
	require.NoError(t, err)
	require.Equal(t, state, after)
	require.Equal(t, before, calls.Load())
}

func TestJoinRejectsTokenWithoutSecret(t *testing.T) {
	token := api.CertificateAddToken{
		ClientName:  "dpu0",
		Type:        api.IdentityTypeCertificateConstituent,
		Addresses:   []string{"127.0.0.1:8443"},
		Fingerprint: strings.Repeat("0", 64),
	}

	err := join(t.TempDir(), "127.0.0.1:9443", token.String(), false)
	require.ErrorContains(t, err, "No secret in certificate add token")
}

func TestJoinMismatchedTokenRequiresForce(t *testing.T) {
	stateDir := t.TempDir()
	address := allocateAddress(t)

	var calls atomic.Int32
	host := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"type":"sync","status":"Success","status_code":201,"metadata":null}`)
	}))
	host.TLS = &tls.Config{ClientAuth: tls.RequireAnyClientCert}
	host.StartTLS()
	defer host.Close()

	token := api.CertificateAddToken{
		ClientName:  "dpu0",
		Type:        api.IdentityTypeCertificateConstituent,
		Addresses:   []string{host.Listener.Addr().String()},
		Fingerprint: fmt.Sprintf("%x", sha256.Sum256(host.Certificate().Raw)),
		Secret:      "join-secret",
		ExpiresAt:   time.Now().Add(time.Hour),
	}

	require.NoError(t, join(stateDir, address, token.String(), false))
	require.Equal(t, int32(1), calls.Load())

	// A token for another constituent must not silently reuse the saved association.
	renamed := token
	renamed.ClientName = "dpu1"
	err := join(stateDir, address, renamed.String(), false)
	require.ErrorContains(t, err, "already paired")
	require.Equal(t, int32(1), calls.Load())

	// A token whose host certificate differs requires an explicit re-pair.
	repinned := token
	repinned.Fingerprint = strings.Repeat("0", 64)
	err = join(stateDir, address, repinned.String(), false)
	require.ErrorContains(t, err, "--force")
	require.Equal(t, int32(1), calls.Load())

	// Forcing the join re-pairs through the token's host even when the state matches.
	require.NoError(t, join(stateDir, address, token.String(), true))
	require.Equal(t, int32(2), calls.Load())

	_, err = os.Stat(filepath.Join(stateDir, stateFileName))
	require.NoError(t, err)
}

func TestJoinTriesTokenAddressesInOrder(t *testing.T) {
	stateDir := t.TempDir()
	address := allocateAddress(t)

	wrongCert, wrongKey, err := shared.GenerateMemCert(false, shared.CertOptions{})
	require.NoError(t, err)
	wrongPair, err := tls.X509KeyPair(wrongCert, wrongKey)
	require.NoError(t, err)

	var wrongCalls atomic.Int32
	wrong := httptest.NewUnstartedServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		wrongCalls.Add(1)
	}))
	wrong.TLS = &tls.Config{Certificates: []tls.Certificate{wrongPair}, ClientAuth: tls.RequireAnyClientCert}
	wrong.StartTLS()
	defer wrong.Close()

	var calls atomic.Int32
	host := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"type":"sync","status":"Success","status_code":201,"metadata":null}`)
	}))
	host.TLS = &tls.Config{ClientAuth: tls.RequireAnyClientCert}
	host.StartTLS()
	defer host.Close()

	// The first address answers with another certificate and the second with the
	// token's certificate, so the agent must fall through to the second one.
	unreachable := allocateAddress(t)
	token := api.CertificateAddToken{
		ClientName:  "dpu0",
		Type:        api.IdentityTypeCertificateConstituent,
		Addresses:   []string{unreachable, wrong.Listener.Addr().String(), host.Listener.Addr().String()},
		Fingerprint: fmt.Sprintf("%x", sha256.Sum256(host.Certificate().Raw)),
		Secret:      "join-secret",
		ExpiresAt:   time.Now().Add(time.Hour),
	}

	require.NoError(t, join(stateDir, address, token.String(), false))
	require.Zero(t, wrongCalls.Load())
	require.Equal(t, int32(1), calls.Load())
}

func TestJoinRejectsUnpinnedHost(t *testing.T) {
	stateDir := t.TempDir()
	address := allocateAddress(t)

	var calls atomic.Int32
	host := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		http.Error(w, "Unexpected join", http.StatusInternalServerError)
	}))
	host.TLS = &tls.Config{ClientAuth: tls.RequireAnyClientCert}
	host.StartTLS()
	defer host.Close()

	token := api.CertificateAddToken{
		ClientName:  "dpu0",
		Type:        api.IdentityTypeCertificateConstituent,
		Addresses:   []string{host.Listener.Addr().String()},
		Fingerprint: strings.Repeat("0", 64),
		Secret:      "join-secret",
		ExpiresAt:   time.Now().Add(time.Hour),
	}

	require.Error(t, join(stateDir, address, token.String(), false))
	require.Zero(t, calls.Load())

	_, err := os.Stat(filepath.Join(stateDir, stateFileName))
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestListenAddressValidation(t *testing.T) {
	tests := []struct {
		name    string
		address string
		wantErr bool
	}{
		{name: "IPv4", address: "127.0.0.1:8443"},
		{name: "IPv6", address: "[2001:db8::1]:8443"},
		{name: "empty", address: "", wantErr: true},
		{name: "wildcard IPv4", address: "0.0.0.0:8443", wantErr: true},
		{name: "wildcard IPv6", address: "[::]:8443", wantErr: true},
		{name: "hostname", address: "localhost:8443", wantErr: true},
		{name: "missing port", address: "127.0.0.1", wantErr: true},
		{name: "zero port", address: "127.0.0.1:0", wantErr: true},
		{name: "large port", address: "127.0.0.1:65536", wantErr: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := validateListenAddress(test.address)
			if test.wantErr {
				require.Error(t, err)

				return
			}

			require.NoError(t, err)
		})
	}
}

func TestAgentEnvelope(t *testing.T) {
	recorder := httptest.NewRecorder()
	newHandler().ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/1.0", nil))

	require.Equal(t, http.StatusOK, recorder.Code)

	var response struct {
		Type     string             `json:"type"`
		Metadata api.DPUAgentStatus `json:"metadata"`
	}

	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &response))
	require.Equal(t, string(api.SyncResponse), response.Type)
	require.Equal(t, "1.0", response.Metadata.APIVersion)
	require.NotNil(t, response.Metadata.APIExtensions)
}

func TestServeRequiresAssociation(t *testing.T) {
	err := serve(context.Background(), t.TempDir(), allocateAddress(t))
	require.Error(t, err)
}
