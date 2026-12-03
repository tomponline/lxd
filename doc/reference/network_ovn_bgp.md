(network-ovn-bgp)=
# OVN BGP uplink

Use `ovn-bgp` in the `default` project to connect one or more {ref}`OVN tenant networks <network-ovn>` to a routed fabric. Instances attach to the tenant network. LXD manages the OVN topology and host interfaces; the operator manages the Open vSwitch (OVS) fabric bridge, the routing daemon and its peers. See {ref}`network-ovn-bgp-setup` for a worked example.

## Routing and address ownership

An empty uplink has one OVN provider router per gateway candidate and one shared transit router. Each provider router learns its own fabric defaults. Each tenant connects its distributed gateway port to transit and keeps its own NAT, load balancers and direct peer routes. Deleting one tenant leaves the shared uplink in place.

| Address or route | What the fabric learns |
|---|---|
| Tenant subnet with NAT enabled | The external SNAT address as an IPv4 `/32` or IPv6 `/128`, via the member hosting the tenant gateway. |
| Public network forward | A host route via the tenant gateway once the forward has a default target or a port mapping. An empty forward alone does not advertise its listen address. |
| Public load balancer VIP | A host route via the tenant gateway as soon as the VIP is configured. Removing the last backend leaves the VIP advertised, but it cannot serve traffic. Deleting the VIP withdraws its route if no other source still uses the address. |
| Private tenant subnet or direct peer route | No advertisement. Peered tenants reach each other directly. |
| Uplink address pool | No advertisement. The pool authorizes addresses; configuring it does not announce the prefix. |

Use NAT for each enabled tenant address family. Publishing a non-NAT tenant subnet or an instance NIC's external route is unsupported. Instance-bound one-to-one NAT that follows a migrating instance, DPU gateways and changing an existing tenant to or from this uplink type are also unsupported.

## Gateway availability

If any cluster members have the `ovn-chassis` role, only role holders are gateway candidates. Otherwise, all members are candidates. An eligible member is not necessarily the active gateway for a given tenant.

On chassis failure, OVN can move the gateway binding and BIRD can announce the tenant routes from the survivor without LXD updating the configured routes. With OVN 26.03, two isolated gateways alone do not guarantee takeover: if the standby loses its only OVN tunnel, a working fabric BGP session is insufficient. Takeover was verified with two gateways and a third chassis hosting a tenant port, with a live tunnel from the standby to that chassis. Loss of a fabric BGP peer alone can remove the learned default without moving the gateway.

## Configuration options

Set `parent` and optional `vlan` per member. The provider name and table IDs are global. Choose a unique provider name of up to eight lowercase letters or digits, starting with a letter. Use a distinct pair of non-reserved routing tables for each provider. The provider, tables, parent and VLAN cannot be changed after creation.

```{include} ../metadata.txt
    :start-after: <!-- config group network-ovn-bgp-network-conf start -->
    :end-before: <!-- config group network-ovn-bgp-network-conf end -->
```
