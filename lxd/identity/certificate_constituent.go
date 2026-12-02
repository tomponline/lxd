package identity

import (
	"github.com/canonical/lxd/shared/api"
)

// CertificateConstituent represents the TLS identity of a joined constituent.
// It is not cached for authentication to the LXD API.
type CertificateConstituent struct {
	typeInfoCommon
}

// AuthenticationMethod returns the authentication method used by constituents.
func (CertificateConstituent) AuthenticationMethod() string {
	return api.AuthenticationMethodTLS
}

// Code returns the database code for the identity type.
func (CertificateConstituent) Code() int64 {
	return identityTypeCertificateConstituent
}

// Name returns the API name of the identity type.
func (CertificateConstituent) Name() string {
	return api.IdentityTypeCertificateConstituent
}

// CertificateConstituentPending represents a constituent that has not yet joined.
type CertificateConstituentPending struct {
	CertificateConstituent
}

// Code returns the database code for the identity type.
func (CertificateConstituentPending) Code() int64 {
	return identityTypeCertificateConstituentPending
}

// IsPending indicates that the identity has not been activated.
func (CertificateConstituentPending) IsPending() bool {
	return true
}

// Name returns the API name of the identity type.
func (CertificateConstituentPending) Name() string {
	return api.IdentityTypeCertificateConstituentPending
}
