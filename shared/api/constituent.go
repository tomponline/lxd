package api

// ConstituentTypeDPU represents a DPU managed by a cluster member.
const ConstituentTypeDPU = "dpu"

// Constituent represents something LXD manages which is not part of the dqlite cluster.
//
// swagger:model
//
// API extension: cluster_constituents.
type Constituent struct {
	// Name is the name of the constituent.
	// Example: dpu0
	Name string `json:"name" yaml:"name"`

	// Type is the constituent's type.
	// Example: dpu
	Type string `json:"type" yaml:"type"`

	// Address is the address LXD uses to reach the constituent.
	// Example: 10.0.0.5:8443
	Address string `json:"address" yaml:"address"`

	// Member is the name of the cluster member that owns the constituent.
	// Example: host0
	Member string `json:"member" yaml:"member"`

	// Config is the constituent's configuration.
	// Example: {"user.foo": "bar"}
	Config map[string]string `json:"config" yaml:"config"`
}

// ConstituentInfo combines a constituent record with its current state.
//
// swagger:model
//
// API extension: cluster_constituents.
type ConstituentInfo struct {
	Constituent `yaml:",inline"`

	// State is the constituent's trust and reachability state.
	State ConstituentState `json:"state" yaml:"state"`
}

// ConstituentPost is used to request a constituent join token.
//
// swagger:model
//
// API extension: cluster_constituents.
type ConstituentPost struct {
	// Name is the name of the constituent.
	// Example: dpu0
	Name string `json:"name" yaml:"name"`

	// Type is the constituent's type.
	// Example: dpu
	Type string `json:"type" yaml:"type"`
}

// ConstituentJoinPost is sent by a constituent when it joins.
//
// swagger:model
//
// API extension: cluster_constituents.
type ConstituentJoinPost struct {
	// Token is the encoded join token issued by LXD.
	Token string `json:"token" yaml:"token"`

	// Address is the constituent's own address.
	// Example: 10.0.0.5:8443
	Address string `json:"address" yaml:"address"`
}

// ConstituentPut contains the editable fields of a Constituent.
//
// swagger:model
//
// API extension: cluster_constituents.
type ConstituentPut struct {
	// Config is the constituent's configuration.
	// Example: {"user.foo": "bar"}
	Config map[string]string `json:"config" yaml:"config"`
}

// ConstituentState represents whether LXD trusts a constituent and whether its agent answers.
//
// swagger:model
//
// API extension: cluster_constituents.
type ConstituentState struct {
	// Trusted is true once the constituent's identity has been activated.
	// Example: true
	Trusted bool `json:"trusted" yaml:"trusted"`

	// Reachable is true while the constituent's agent answers.
	// Example: true
	Reachable bool `json:"reachable" yaml:"reachable"`
}

// DPUAgentStatus is the metadata returned by a DPU agent's GET /1.0 endpoint.
//
// swagger:model
//
// API extension: cluster_constituents.
type DPUAgentStatus struct {
	// APIVersion is the agent's API version.
	// Example: 1.0
	APIVersion string `json:"api_version" yaml:"api_version"`

	// APIExtensions is the set of features the agent supports.
	// Example: ["dpu_agent"]
	APIExtensions []string `json:"api_extensions" yaml:"api_extensions"`
}
