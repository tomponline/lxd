package lxd

import (
	"encoding/json"
	"net/http"

	"github.com/canonical/lxd/shared/api"
)

// GetClusterConstituents returns all cluster constituents.
func (r *ProtocolLXD) GetClusterConstituents() ([]api.ConstituentInfo, error) {
	err := r.CheckExtension("cluster_constituents")
	if err != nil {
		return nil, err
	}

	constituents := []api.ConstituentInfo{}
	_, err = r.queryStruct(http.MethodGet, api.NewURL().Path("cluster", "constituents").WithQuery("recursion", "1").String(), nil, "", &constituents)
	if err != nil {
		return nil, err
	}

	return constituents, nil
}

// GetClusterConstituentNames returns the names of the cluster constituents.
func (r *ProtocolLXD) GetClusterConstituentNames() ([]string, error) {
	err := r.CheckExtension("cluster_constituents")
	if err != nil {
		return nil, err
	}

	urls := []string{}
	baseURL := api.NewURL().Path("cluster", "constituents").String()
	_, err = r.queryStruct(http.MethodGet, baseURL, nil, "", &urls)
	if err != nil {
		return nil, err
	}

	return urlsToResourceNames(baseURL, urls...)
}

// GetClusterConstituent returns information about a cluster constituent.
func (r *ProtocolLXD) GetClusterConstituent(name string) (*api.Constituent, string, error) {
	err := r.CheckExtension("cluster_constituents")
	if err != nil {
		return nil, "", err
	}

	constituent := &api.Constituent{}
	etag, err := r.queryStruct(http.MethodGet, api.NewURL().Path("cluster", "constituents", name).String(), nil, "", &constituent)
	if err != nil {
		return nil, "", err
	}

	return constituent, etag, nil
}

// GetClusterConstituentState returns the trust and reachability state of a cluster constituent.
func (r *ProtocolLXD) GetClusterConstituentState(name string) (*api.ConstituentState, string, error) {
	err := r.CheckExtension("cluster_constituents")
	if err != nil {
		return nil, "", err
	}

	state := &api.ConstituentState{}
	etag, err := r.queryStruct(http.MethodGet, api.NewURL().Path("cluster", "constituents", name, "state").String(), nil, "", &state)
	if err != nil {
		return nil, "", err
	}

	return state, etag, nil
}

// CreateClusterConstituentToken requests a join token for a cluster constituent.
func (r *ProtocolLXD) CreateClusterConstituentToken(constituent api.ConstituentPost) (*api.CertificateAddToken, error) {
	err := r.CheckExtension("cluster_constituents")
	if err != nil {
		return nil, err
	}

	op, _, err := r.queryOperation(http.MethodPost, api.NewURL().Path("cluster", "constituents").String(), constituent, "", false)
	if err != nil {
		return nil, err
	}

	metadata, err := json.Marshal(op.Get().Metadata)
	if err != nil {
		return nil, err
	}

	token := &api.CertificateAddToken{}
	err = json.Unmarshal(metadata, token)
	if err != nil {
		return nil, err
	}

	return token, nil
}

// UpdateClusterConstituent replaces a cluster constituent's configuration.
func (r *ProtocolLXD) UpdateClusterConstituent(name string, constituent api.ConstituentPut, ETag string) error {
	err := r.CheckExtension("cluster_constituents")
	if err != nil {
		return err
	}

	_, _, err = r.query(http.MethodPut, api.NewURL().Path("cluster", "constituents", name).String(), constituent, ETag)
	if err != nil {
		return err
	}

	return nil
}

// PatchClusterConstituent changes selected configuration keys of a cluster constituent.
func (r *ProtocolLXD) PatchClusterConstituent(name string, constituent api.ConstituentPut, ETag string) error {
	err := r.CheckExtension("cluster_constituents")
	if err != nil {
		return err
	}

	_, _, err = r.query(http.MethodPatch, api.NewURL().Path("cluster", "constituents", name).String(), constituent, ETag)
	if err != nil {
		return err
	}

	return nil
}

// DeleteClusterConstituent removes a cluster constituent and its certificate.
func (r *ProtocolLXD) DeleteClusterConstituent(name string) error {
	err := r.CheckExtension("cluster_constituents")
	if err != nil {
		return err
	}

	_, _, err = r.query(http.MethodDelete, api.NewURL().Path("cluster", "constituents", name).String(), nil, "")
	if err != nil {
		return err
	}

	return nil
}
