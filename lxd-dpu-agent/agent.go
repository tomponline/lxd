package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"go.yaml.in/yaml/v2"

	"github.com/canonical/lxd/shared"
	"github.com/canonical/lxd/shared/api"
	"github.com/canonical/lxd/shared/version"
)

const (
	stateFileName   = "state.yaml"
	configFileName  = "config.yaml"
	identityDirName = "identity"
	certFileName    = "agent.crt"
	keyFileName     = "agent.key"
)

type agentState struct {
	Name            string `yaml:"name"`
	Address         string `yaml:"address"`
	HostCertificate string `yaml:"host_certificate"`
}

// loadState reads the agent association written by a successful join.
func loadState(stateDir string) (*agentState, error) {
	data, err := os.ReadFile(filepath.Join(stateDir, stateFileName))
	if err != nil {
		return nil, err
	}

	state := &agentState{}
	err = yaml.Unmarshal(data, state)
	if err != nil {
		return nil, fmt.Errorf("Failed parsing state file: %w", err)
	}

	if state.Name == "" || state.Address == "" || state.HostCertificate == "" {
		return nil, errors.New("State file is incomplete")
	}

	return state, nil
}

// stageState writes the association to a temporary file next to the state file,
// so that only the final rename can fail after the join token is redeemed.
func stageState(stateDir string, state *agentState) (string, error) {
	data, err := yaml.Marshal(state)
	if err != nil {
		return "", fmt.Errorf("Failed encoding state file: %w", err)
	}

	tmp, err := os.CreateTemp(stateDir, ".state-*.tmp")
	if err != nil {
		return "", fmt.Errorf("Failed creating state file: %w", err)
	}

	tmpName := tmp.Name()
	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
	}

	err = tmp.Chmod(0600)
	if err != nil {
		cleanup()

		return "", fmt.Errorf("Failed securing state file: %w", err)
	}

	_, err = tmp.Write(data)
	if err != nil {
		cleanup()

		return "", fmt.Errorf("Failed writing state file: %w", err)
	}

	err = tmp.Sync()
	if err != nil {
		cleanup()

		return "", fmt.Errorf("Failed syncing state file: %w", err)
	}

	err = tmp.Close()
	if err != nil {
		_ = os.Remove(tmpName)

		return "", fmt.Errorf("Failed closing state file: %w", err)
	}

	return tmpName, nil
}

// commitState atomically replaces the state file with the staged association.
func commitState(stateDir string, staged string) error {
	err := os.Rename(staged, filepath.Join(stateDir, stateFileName))
	if err != nil {
		return fmt.Errorf("Failed replacing state file: %w", err)
	}

	return nil
}

// loadKeyPair loads the persistent agent certificate and key, creating them on first use.
func loadKeyPair(stateDir string) (tls.Certificate, error) {
	identityDir := filepath.Join(stateDir, identityDirName)
	_, err := os.Lstat(identityDir)
	if err == nil {
		return readKeyPair(identityDir)
	}

	if !errors.Is(err, os.ErrNotExist) {
		return tls.Certificate{}, fmt.Errorf("Failed checking agent identity directory: %w", err)
	}

	// Keep using existing identities stored directly in the state directory.
	_, certErr := os.Lstat(filepath.Join(stateDir, certFileName))
	_, keyErr := os.Lstat(filepath.Join(stateDir, keyFileName))
	if certErr != nil && !errors.Is(certErr, os.ErrNotExist) {
		return tls.Certificate{}, fmt.Errorf("Failed checking agent certificate: %w", certErr)
	}

	if keyErr != nil && !errors.Is(keyErr, os.ErrNotExist) {
		return tls.Certificate{}, fmt.Errorf("Failed checking agent key: %w", keyErr)
	}

	if (certErr == nil) != (keyErr == nil) {
		return tls.Certificate{}, errors.New("Agent certificate and key are incomplete")
	}

	if certErr == nil {
		return readKeyPair(stateDir)
	}

	err = createKeyPair(stateDir)
	if err != nil {
		return tls.Certificate{}, err
	}

	return readKeyPair(identityDir)
}

func readKeyPair(dir string) (tls.Certificate, error) {
	pair, err := tls.LoadX509KeyPair(filepath.Join(dir, certFileName), filepath.Join(dir, keyFileName))
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("Failed loading agent certificate: %w", err)
	}

	return pair, nil
}

// createKeyPair stages both files in a private directory and publishes them
// together with one rename. An interruption can leave an ignored staging
// directory but cannot leave half of the active identity.
func createKeyPair(stateDir string) error {
	certPEM, keyPEM, err := generateKeyPair()
	if err != nil {
		return err
	}

	staged, err := os.MkdirTemp(stateDir, ".identity-*")
	if err != nil {
		return fmt.Errorf("Failed staging agent identity: %w", err)
	}

	defer func() { _ = os.RemoveAll(staged) }()

	certPath := filepath.Join(staged, certFileName)
	err = os.WriteFile(certPath, certPEM, 0644)
	if err != nil {
		return fmt.Errorf("Failed writing agent certificate: %w", err)
	}

	keyPath := filepath.Join(staged, keyFileName)
	err = os.WriteFile(keyPath, keyPEM, 0600)
	if err != nil {
		return fmt.Errorf("Failed writing agent key: %w", err)
	}

	for _, path := range []string{certPath, keyPath, staged} {
		err = syncPath(path)
		if err != nil {
			return fmt.Errorf("Failed syncing staged agent identity: %w", err)
		}
	}

	// A concurrent creator may have published first. Rename cannot replace
	// its non-empty directory; the caller will load the winning pair.
	err = os.Rename(staged, filepath.Join(stateDir, identityDirName))
	if err != nil && !errors.Is(err, syscall.ENOTEMPTY) && !errors.Is(err, os.ErrExist) {
		return fmt.Errorf("Failed publishing agent identity: %w", err)
	}

	err = syncPath(stateDir)
	if err != nil {
		return fmt.Errorf("Failed syncing agent state directory: %w", err)
	}

	return nil
}

func syncPath(path string) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}

	defer func() { _ = file.Close() }()

	return file.Sync()
}

// generateKeyPair creates the agent's self-signed certificate and key.
func generateKeyPair() (certPEM []byte, keyPEM []byte, err error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, fmt.Errorf("Failed generating agent key: %w", err)
	}

	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		return nil, nil, fmt.Errorf("Failed generating agent certificate serial number: %w", err)
	}

	now := time.Now()
	template := x509.Certificate{
		SerialNumber: serial,
		Subject: pkix.Name{
			CommonName:   "lxd-dpu-agent",
			Organization: []string{"LXD"},
		},
		NotBefore:             now.Add(-time.Minute),
		NotAfter:              now.Add(10 * 365 * 24 * time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
	}

	der, err := x509.CreateCertificate(rand.Reader, &template, &template, &key.PublicKey, key)
	if err != nil {
		return nil, nil, fmt.Errorf("Failed creating agent certificate: %w", err)
	}

	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		return nil, nil, fmt.Errorf("Failed encoding agent key: %w", err)
	}

	certPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM = pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})

	return certPEM, keyPEM, nil
}

// validateListenAddress ensures the agent binds a concrete OAM IP and port.
func validateListenAddress(address string) error {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return fmt.Errorf("Invalid listen address %q: %w", address, err)
	}

	ip := net.ParseIP(host)
	if ip == nil {
		return fmt.Errorf("Listen address %q must contain an IP address", address)
	}

	if ip.IsUnspecified() {
		return fmt.Errorf("Listen address %q must not be a wildcard address", address)
	}

	portNumber, err := strconv.Atoi(port)
	if err != nil || portNumber < 1 || portNumber > 65535 {
		return fmt.Errorf("Listen address %q has an invalid port", address)
	}

	return nil
}

// listenSubnet returns the subnet of the local interface that holds the
// agent's listen address.
func listenSubnet(listenAddress string) (*net.IPNet, error) {
	host, _, err := net.SplitHostPort(listenAddress)
	if err != nil {
		return nil, fmt.Errorf("Invalid listen address %q: %w", listenAddress, err)
	}

	listenIP := net.ParseIP(host)
	if listenIP == nil {
		return nil, fmt.Errorf("Listen address %q must contain an IP address", listenAddress)
	}

	ifaces, err := net.Interfaces()
	if err != nil {
		return nil, fmt.Errorf("Failed listing network interfaces: %w", err)
	}

	for _, iface := range ifaces {
		addrs, err := iface.Addrs()
		if err != nil {
			continue
		}

		for _, addr := range addrs {
			ipNet, ok := addr.(*net.IPNet)
			if !ok || !ipNet.IP.Equal(listenIP) {
				continue
			}

			return &net.IPNet{IP: ipNet.IP.Mask(ipNet.Mask), Mask: ipNet.Mask}, nil
		}
	}

	return nil, fmt.Errorf("Failed finding the interface holding the listen address %q", host)
}

// tokenAddressesInSubnet returns the token addresses in the subnet of the
// agent's listen address. The join dials only those addresses so that it stays
// on the OAM network, and fails when the token has none instead of falling
// back to addresses outside the subnet.
func tokenAddressesInSubnet(tokenAddresses []string, listenAddress string) ([]string, error) {
	subnet, err := listenSubnet(listenAddress)
	if err != nil {
		return nil, err
	}

	addresses := make([]string, 0, len(tokenAddresses))
	for _, address := range tokenAddresses {
		host, _, splitErr := net.SplitHostPort(address)
		if splitErr != nil {
			continue
		}

		ip := net.ParseIP(host)
		if ip != nil && subnet.Contains(ip) {
			addresses = append(addresses, address)
		}
	}

	if len(addresses) == 0 {
		return nil, fmt.Errorf("Join token has no address in the subnet %s of the listen address %q; token addresses: %s", subnet, listenAddress, strings.Join(tokenAddresses, ", "))
	}

	return addresses, nil
}

// resolveListenAddress returns the address given on the command line, or the
// one saved by init when no address was given.
func resolveListenAddress(stateDir string, flagAddress string) (string, error) {
	if flagAddress != "" {
		return flagAddress, nil
	}

	data, err := os.ReadFile(filepath.Join(stateDir, configFileName))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", errors.New("No listen address configured, run init first")
		}

		return "", fmt.Errorf("Failed reading agent configuration: %w", err)
	}

	config := &agentConfig{}
	err = yaml.Unmarshal(data, config)
	if err != nil {
		return "", fmt.Errorf("Failed parsing agent configuration: %w", err)
	}

	address := config.Config[listenAddressKey]
	if address == "" {
		return "", errors.New("No listen address configured, run init first")
	}

	return address, nil
}

func certificateFingerprint(cert *x509.Certificate) string {
	return fmt.Sprintf("%x", sha256.Sum256(cert.Raw))
}

// newHandler serves the agent's minimal LXD-envelope API.
func newHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/1.0", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)

			return
		}

		status := api.DPUAgentStatus{
			APIVersion:    version.APIVersion,
			APIExtensions: []string{},
		}

		metadata, err := json.Marshal(status)
		if err != nil {
			http.Error(w, "Failed encoding response", http.StatusInternalServerError)

			return
		}

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(api.Response{
			Type:       api.SyncResponse,
			Status:     "Success",
			StatusCode: http.StatusOK,
			Metadata:   metadata,
		})
	})

	return mux
}

func serverTLSConfig(pair tls.Certificate, hostCert *x509.Certificate) *tls.Config {
	return &tls.Config{
		Certificates: []tls.Certificate{pair},
		MinVersion:   tls.VersionTLS12,
		ClientAuth:   tls.RequireAnyClientCert,
		VerifyPeerCertificate: func(rawCerts [][]byte, _ [][]*x509.Certificate) error {
			if len(rawCerts) != 1 {
				return errors.New("Expected exactly one client certificate")
			}

			if !bytes.Equal(rawCerts[0], hostCert.Raw) {
				return errors.New("Client certificate does not match the joining host")
			}

			return nil
		},
	}
}

func startServer(listenAddress string, pair tls.Certificate, hostCert *x509.Certificate) (*http.Server, net.Listener, <-chan error, error) {
	err := validateListenAddress(listenAddress)
	if err != nil {
		return nil, nil, nil, err
	}

	listener, err := net.Listen("tcp", listenAddress)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("Failed listening on %q: %w", listenAddress, err)
	}

	server := &http.Server{
		Handler:           newHandler(),
		ReadHeaderTimeout: 10 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- server.Serve(tls.NewListener(listener, serverTLSConfig(pair, hostCert)))
	}()

	return server, listener, errCh, nil
}

func stopServer(server *http.Server, listener net.Listener, errCh <-chan error) {
	_ = server.Close()
	_ = listener.Close()

	select {
	case err := <-errCh:
		_ = err
	case <-time.After(time.Second):
	}
}

// serve loads the persisted association and serves the agent API.
func serve(ctx context.Context, stateDir string, listenAddress string) error {
	state, err := loadState(stateDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return errors.New("No association found, run join first")
		}

		return err
	}

	hostCert, err := parseCertificate([]byte(state.HostCertificate))
	if err != nil {
		return fmt.Errorf("Failed parsing host certificate: %w", err)
	}

	pair, err := loadKeyPair(stateDir)
	if err != nil {
		return err
	}

	server, listener, errCh, err := startServer(listenAddress, pair, hostCert)
	if err != nil {
		return err
	}

	defer stopServer(server, listener, errCh)

	select {
	case <-ctx.Done():
		return nil
	case err := <-errCh:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}

		return err
	}
}

func parseCertificate(data []byte) (*x509.Certificate, error) {
	block, _ := pem.Decode(data)
	if block == nil || block.Type != "CERTIFICATE" {
		return nil, errors.New("Invalid PEM certificate")
	}

	return x509.ParseCertificate(block.Bytes)
}

func dialHost(address string, fingerprint string, pair tls.Certificate) (*tls.Conn, *x509.Certificate, error) {
	var hostCert *x509.Certificate

	config := &tls.Config{
		Certificates:       []tls.Certificate{pair},
		MinVersion:         tls.VersionTLS12,
		InsecureSkipVerify: true,
		VerifyConnection: func(state tls.ConnectionState) error {
			if len(state.PeerCertificates) == 0 {
				return errors.New("LXD did not present a certificate")
			}

			cert := state.PeerCertificates[0]
			if !strings.EqualFold(certificateFingerprint(cert), fingerprint) {
				return errors.New("LXD certificate fingerprint does not match the join token")
			}

			hostCert = cert

			return nil
		},
	}

	conn, err := tls.DialWithDialer(&net.Dialer{Timeout: 10 * time.Second}, "tcp", address, config)
	if err != nil {
		return nil, nil, fmt.Errorf("Failed connecting to LXD: %w", err)
	}

	if hostCert == nil {
		_ = conn.Close()

		return nil, nil, errors.New("LXD certificate was not verified")
	}

	return conn, hostCert, nil
}

// dialHosts tries the given addresses in order until one presents the
// certificate whose fingerprint the token carries.
func dialHosts(addresses []string, fingerprint string, pair tls.Certificate) (string, *tls.Conn, *x509.Certificate, error) {
	failures := make([]error, 0, len(addresses))
	for _, address := range addresses {
		conn, cert, err := dialHost(address, fingerprint, pair)
		if err == nil {
			return address, conn, cert, nil
		}

		failures = append(failures, fmt.Errorf("%s: %w", address, err))
	}

	return "", nil, nil, fmt.Errorf("Failed connecting to LXD at any join token address: %w", errors.Join(failures...))
}

func postJoin(conn *tls.Conn, hostAddress string, listenAddress string, token string, timeout time.Duration) (int, []byte, error) {
	body, err := json.Marshal(api.ConstituentJoinPost{Token: token, Address: listenAddress})
	if err != nil {
		return 0, nil, fmt.Errorf("Failed encoding join request: %w", err)
	}

	req, err := http.NewRequest(http.MethodPost, "https://"+hostAddress+"/1.0/cluster/constituents/accept", bytes.NewReader(body))
	if err != nil {
		return 0, nil, fmt.Errorf("Failed creating join request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")
	req.Host = hostAddress
	req.Close = true

	err = conn.SetDeadline(time.Now().Add(timeout))
	if err != nil {
		return 0, nil, fmt.Errorf("Failed setting join request deadline: %w", err)
	}

	err = req.Write(conn)
	if err != nil {
		return 0, nil, fmt.Errorf("Failed sending join request: %w", err)
	}

	resp, err := http.ReadResponse(bufio.NewReader(conn), req)
	if err != nil {
		return 0, nil, fmt.Errorf("Failed reading join response: %w", err)
	}

	defer func() { _ = resp.Body.Close() }()

	data, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return resp.StatusCode, nil, fmt.Errorf("Failed reading join response: %w", err)
	}

	return resp.StatusCode, data, nil
}

// join associates the agent with the LXD host named by the token. With force it
// re-pairs even when the state directory already holds an association.
func join(stateDir string, listenAddress string, tokenString string, force bool) error {
	err := os.MkdirAll(stateDir, 0700)
	if err != nil {
		return fmt.Errorf("Failed creating state directory: %w", err)
	}

	token, err := shared.CertificateTokenDecode(tokenString)
	if err != nil {
		return fmt.Errorf("Failed decoding join token: %w", err)
	}

	if token.Type != api.IdentityTypeCertificateConstituent {
		return errors.New("Join token is not a constituent token")
	}

	if !force {
		state, err := loadState(stateDir)
		if err == nil {
			if state.Name != token.ClientName {
				return fmt.Errorf("Agent is already paired as %q with %s; re-run join with --force to re-pair it with a new token", state.Name, state.Address)
			}

			paired, err := parseCertificate([]byte(state.HostCertificate))
			if err != nil {
				return fmt.Errorf("Failed parsing host certificate: %w", err)
			}

			if !strings.EqualFold(certificateFingerprint(paired), token.Fingerprint) {
				return fmt.Errorf("Agent is already paired as %q with %s and the host certificate changed; re-run join with --force to re-pin it", state.Name, state.Address)
			}

			// The saved association matches the token, so re-joining is a no-op.
			return nil
		}

		if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("Failed loading the saved association (re-run join with --force to replace it): %w", err)
		}
	}

	if !token.ExpiresAt.IsZero() && time.Now().After(token.ExpiresAt) {
		return errors.New("Join token has expired")
	}

	err = validateListenAddress(listenAddress)
	if err != nil {
		return err
	}

	// Dial only token addresses in the subnet of the listen address, so the
	// join stays on the OAM network.
	addresses, err := tokenAddressesInSubnet(token.Addresses, listenAddress)
	if err != nil {
		return err
	}

	pair, err := loadKeyPair(stateDir)
	if err != nil {
		return err
	}

	hostAddress, conn, hostCert, err := dialHosts(addresses, token.Fingerprint, pair)
	if err != nil {
		return err
	}

	defer func() { _ = conn.Close() }()

	state := &agentState{
		Name:            token.ClientName,
		Address:         hostAddress,
		HostCertificate: string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: hostCert.Raw})),
	}

	// Persist the association before the token is redeemed, so that only the
	// final rename can fail once LXD has accepted the join.
	staged, err := stageState(stateDir, state)
	if err != nil {
		return err
	}

	defer func() { _ = os.Remove(staged) }()

	server, listener, errCh, err := startServer(listenAddress, pair, hostCert)
	if err != nil {
		return err
	}

	defer stopServer(server, listener, errCh)

	status, body, err := postJoin(conn, hostAddress, listenAddress, tokenString, 10*time.Second)
	if err != nil {
		return err
	}

	if status < http.StatusOK || status >= http.StatusMultipleChoices {
		return fmt.Errorf("LXD rejected the join: %s: %s", http.StatusText(status), strings.TrimSpace(string(body)))
	}

	err = commitState(stateDir, staged)
	if err != nil {
		return fmt.Errorf("Failed saving the association after LXD accepted the join (the join token has been consumed): %w", err)
	}

	return nil
}
