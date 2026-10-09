package models

// MemberFailureDomains maps a cluster member's ID to the name of the failure domain it belongs to.
// Members with no domain assigned ("default") have no entry.
type MemberFailureDomains map[int64]string
