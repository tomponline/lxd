package main

import (
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestInitPreseed(t *testing.T) {
	tests := []struct {
		name    string
		preseed string
		want    string
		wantErr string
	}{
		{
			name:    "Listen address",
			preseed: "config:\n  core.https_address: 10.0.0.5:8443\n",
			want:    "10.0.0.5:8443",
		},
		{
			name:    "Missing address",
			preseed: "config: {}\n",
			wantErr: "Preseed must set config.core.https_address",
		},
		{
			name:    "Unknown field",
			preseed: "server_name: dpu0\n",
			wantErr: "Failed parsing the preseed",
		},
		{
			name:    "Unsupported section",
			preseed: "config:\n  core.https_address: 10.0.0.5:8443\nstorage_pools:\n- driver: dir\n  name: local\n",
			wantErr: "Only config.core.https_address is supported",
		},
		{
			name:    "Unsupported config key alongside listen address",
			preseed: "config:\n  core.https_address: 10.0.0.5:8443\n  core.debug_address: 10.0.0.5:8080\n",
			wantErr: `Unsupported preseed key "config.core.debug_address"`,
		},
		{
			name:    "Wildcard address",
			preseed: "config:\n  core.https_address: 0.0.0.0:8443\n",
			wantErr: "must not be a wildcard address",
		},
		{
			name:    "Hostname address",
			preseed: "config:\n  core.https_address: dpu.example.com:8443\n",
			wantErr: "must contain an IP address",
		},
		{
			name:    "Missing port",
			preseed: "config:\n  core.https_address: 10.0.0.5\n",
			wantErr: "Invalid listen address",
		},
		{
			name:    "Non-string address",
			preseed: "config:\n  core.https_address: 8443\n",
			wantErr: "config.core.https_address must be a string",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			stateDir := t.TempDir()
			address, err := initPreseed(stateDir, strings.NewReader(test.preseed))
			if test.wantErr != "" {
				require.ErrorContains(t, err, test.wantErr)
				require.NoFileExists(t, filepath.Join(stateDir, configFileName))

				return
			}

			require.NoError(t, err)
			require.Equal(t, test.want, address)

			resolved, err := resolveListenAddress(stateDir, "")
			require.NoError(t, err)
			require.Equal(t, test.want, resolved)
		})
	}
}

func TestInitInteractive(t *testing.T) {
	tests := []struct {
		name           string
		defaultAddress string
		input          string
		want           string
		wantErr        bool
	}{
		{
			name:  "Invalid input is re-asked",
			input: "0.0.0.0:8443\n10.0.0.5:8443\n",
			want:  "10.0.0.5:8443",
		},
		{
			name:           "Empty input falls back to the default",
			defaultAddress: "10.0.0.6:8443",
			input:          "\n",
			want:           "10.0.0.6:8443",
		},
		{
			name:    "End of input is an error",
			input:   "",
			wantErr: true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			stateDir := t.TempDir()
			address, err := initInteractive(stateDir, test.defaultAddress, strings.NewReader(test.input))
			if test.wantErr {
				require.Error(t, err)

				return
			}

			require.NoError(t, err)
			require.Equal(t, test.want, address)

			resolved, err := resolveListenAddress(stateDir, "")
			require.NoError(t, err)
			require.Equal(t, test.want, resolved)
		})
	}
}

func TestResolveListenAddress(t *testing.T) {
	stateDir := t.TempDir()

	_, err := resolveListenAddress(stateDir, "")
	require.ErrorContains(t, err, "run init first")

	err = writeConfig(stateDir, "10.0.0.5:8443")
	require.NoError(t, err)

	address, err := resolveListenAddress(stateDir, "")
	require.NoError(t, err)
	require.Equal(t, "10.0.0.5:8443", address)

	address, err = resolveListenAddress(stateDir, "127.0.0.1:9999")
	require.NoError(t, err)
	require.Equal(t, "127.0.0.1:9999", address)

	err = os.WriteFile(filepath.Join(stateDir, configFileName), []byte("config: []\n"), 0600)
	require.NoError(t, err)

	_, err = resolveListenAddress(stateDir, "")
	require.ErrorContains(t, err, "Failed parsing agent configuration")
}

func TestRunInitPreseed(t *testing.T) {
	stateDir := t.TempDir()

	err := run([]string{"--state-dir", stateDir})
	require.ErrorContains(t, err, "run init first")

	preseed, err := os.CreateTemp(t.TempDir(), "preseed")
	require.NoError(t, err)

	defer func() { _ = preseed.Close() }()

	_, err = preseed.WriteString("config:\n  core.https_address: 10.0.0.5:8443\n")
	require.NoError(t, err)

	_, err = preseed.Seek(0, io.SeekStart)
	require.NoError(t, err)

	originalStdin := os.Stdin
	os.Stdin = preseed

	defer func() { os.Stdin = originalStdin }()

	err = run([]string{"--state-dir", stateDir, "init", "--preseed"})
	require.NoError(t, err)

	address, err := resolveListenAddress(stateDir, "")
	require.NoError(t, err)
	require.Equal(t, "10.0.0.5:8443", address)
}
