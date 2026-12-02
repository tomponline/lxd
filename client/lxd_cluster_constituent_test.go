package lxd

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/canonical/lxd/shared/api"
)

func newConstituentTestClient(t *testing.T, extensions []string, handler http.Handler) *ProtocolLXD {
	t.Helper()

	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)

	baseURL, err := url.Parse(server.URL)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	return &ProtocolLXD{
		ctx:                  ctx,
		ctxConnected:         ctx,
		ctxConnectedCancel:   cancel,
		http:                 server.Client(),
		httpBaseURL:          *baseURL,
		httpProtocol:         "http",
		server:               &api.Server{ServerUntrusted: api.ServerUntrusted{APIExtensions: extensions}},
		eventListenerManager: newEventListenerManager(ctx),
	}
}

func TestConstituentClientEndpoints(t *testing.T) {
	record := api.Constituent{
		Name:    "dpu0",
		Type:    api.ConstituentTypeDPU,
		Address: "10.0.0.5:8443",
		Member:  "host0",
		Config:  map[string]string{"user.foo": "bar"},
	}

	info := api.ConstituentInfo{Constituent: record, State: api.ConstituentState{Trusted: true, Reachable: true}}

	var lock sync.Mutex
	requests := []string{}
	recordRequest := func(r *http.Request) {
		lock.Lock()
		defer lock.Unlock()

		requests = append(requests, r.Method+" "+r.URL.RequestURI())
	}

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		recordRequest(r)

		w.Header().Set("Content-Type", "application/json")

		var metadata any
		responseType := api.SyncResponse

		switch {
		case r.URL.Path == "/1.0/cluster/constituents" && r.Method == http.MethodGet && r.URL.Query().Get("recursion") == "1":
			metadata = []api.ConstituentInfo{info}
		case r.URL.Path == "/1.0/cluster/constituents" && r.Method == http.MethodGet:
			metadata = []string{"/1.0/cluster/constituents/dpu0"}
		case r.URL.Path == "/1.0/cluster/constituents" && r.Method == http.MethodPost:
			responseType = api.AsyncResponse
			metadata = api.Operation{
				ID:         "operation-1",
				Status:     "Success",
				StatusCode: api.Success,
				Metadata: map[string]any{
					"client_name": record.Name,
					"fingerprint": "fingerprint",
					"addresses":   []string{record.Address},
					"secret":      "secret",
					"expires_at":  time.Now().Add(time.Hour),
					"type":        api.IdentityTypeCertificateConstituent,
				},
			}

		case r.URL.Path == "/1.0/cluster/constituents/dpu0/state":
			metadata = info.State
		case r.URL.Path == "/1.0/cluster/constituents/dpu0":
			metadata = record
			w.Header().Set("ETag", `"etag"`)
		default:
			http.NotFound(w, r)
			return
		}

		data, err := json.Marshal(metadata)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		_ = json.NewEncoder(w).Encode(api.Response{
			Type:       responseType,
			Status:     "Success",
			StatusCode: http.StatusOK,
			Metadata:   data,
		})
	})

	client := newConstituentTestClient(t, []string{"cluster_constituents"}, handler)

	constituents, err := client.GetClusterConstituents()
	require.NoError(t, err)
	require.Len(t, constituents, 1)
	require.Equal(t, info, constituents[0])

	names, err := client.GetClusterConstituentNames()
	require.NoError(t, err)
	require.Equal(t, []string{"dpu0"}, names)

	constituent, etag, err := client.GetClusterConstituent("dpu0")
	require.NoError(t, err)
	require.Equal(t, `"etag"`, etag)
	require.Equal(t, record, *constituent)

	state, _, err := client.GetClusterConstituentState("dpu0")
	require.NoError(t, err)
	require.Equal(t, info.State, *state)

	token, err := client.CreateClusterConstituentToken(api.ConstituentPost{Name: "dpu0", Type: api.ConstituentTypeDPU})
	require.NoError(t, err)
	require.Equal(t, "dpu0", token.ClientName)
	require.Equal(t, "secret", token.Secret)
	require.Equal(t, api.IdentityTypeCertificateConstituent, token.Type)

	err = client.UpdateClusterConstituent("dpu0", api.ConstituentPut{Config: map[string]string{"user.foo": "new"}}, `"etag"`)
	require.NoError(t, err)

	err = client.PatchClusterConstituent("dpu0", api.ConstituentPut{Config: map[string]string{"user.bar": "baz"}}, "")
	require.NoError(t, err)

	err = client.DeleteClusterConstituent("dpu0")
	require.NoError(t, err)

	require.Equal(t, []string{
		"GET /1.0/cluster/constituents?recursion=1",
		"GET /1.0/cluster/constituents",
		"GET /1.0/cluster/constituents/dpu0",
		"GET /1.0/cluster/constituents/dpu0/state",
		"POST /1.0/cluster/constituents",
		"PUT /1.0/cluster/constituents/dpu0",
		"PATCH /1.0/cluster/constituents/dpu0",
		"DELETE /1.0/cluster/constituents/dpu0",
	}, requests)
}

func TestConstituentClientRequiresExtension(t *testing.T) {
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("Unexpected request %s %s", r.Method, r.URL.RequestURI())
		http.NotFound(w, r)
	})

	client := newConstituentTestClient(t, nil, handler)

	_, err := client.GetClusterConstituents()
	require.ErrorContains(t, err, "cluster_constituents")

	_, err = client.GetClusterConstituentNames()
	require.ErrorContains(t, err, "cluster_constituents")

	_, _, err = client.GetClusterConstituent("dpu0")
	require.ErrorContains(t, err, "cluster_constituents")

	_, _, err = client.GetClusterConstituentState("dpu0")
	require.ErrorContains(t, err, "cluster_constituents")

	_, err = client.CreateClusterConstituentToken(api.ConstituentPost{Name: "dpu0", Type: api.ConstituentTypeDPU})
	require.ErrorContains(t, err, "cluster_constituents")

	err = client.UpdateClusterConstituent("dpu0", api.ConstituentPut{}, "")
	require.ErrorContains(t, err, "cluster_constituents")

	err = client.PatchClusterConstituent("dpu0", api.ConstituentPut{}, "")
	require.ErrorContains(t, err, "cluster_constituents")

	err = client.DeleteClusterConstituent("dpu0")
	require.ErrorContains(t, err, "cluster_constituents")
}
