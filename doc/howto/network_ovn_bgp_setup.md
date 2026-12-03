(network-ovn-bgp-setup)=
# How to set up a host-backed OVN BGP uplink

This example connects a dual-stack tenant to a top-of-rack router (ToR) through two gateway members, `gw1` and `gw2`. Replace the member names, VLANs and documentation prefixes with values assigned by your fabric operator. Run `lxc` commands in the `default` project.

## Prepare the gateways and fabric

- Use a working LXD and OVN cluster with the {ref}`extension-network-ovn-bgp-uplink` API extension. The routing path was tested with MicroOVN based on OVN 26.03 and its bundled BIRD.
- On each gateway, provide an OVS bridge connected to the fabric (`br-fabric` here), separate from the OVN integration bridge. Configure the physical switch to carry that member's VLAN. Check that `sudo modprobe vrf` succeeds; on minimal Ubuntu hosts you may need the extra modules package for the running kernel.
- Agree on the BGP AS numbers, peer addresses or discovery method, accepted public prefixes and default routes with the fabric operator. For IPv4 routes over an IPv6 link-local session, enable extended next hop on both peers.

## Create the uplink

Define the member-local settings first, then create the global network. If your LXD cluster has more members, supply a targeted definition for each before the global create. If only selected members should act as gateways, assign the `ovn-chassis` role to those members; this role also affects other OVN networks in the cluster.

```bash
lxc network create fabric --type=ovn-bgp --target=gw1 parent=br-fabric vlan=501
lxc network create fabric --type=ovn-bgp --target=gw2 parent=br-fabric vlan=502
lxc network create fabric --type=ovn-bgp provider=prova \
    ipv4.routes=198.51.100.0/24 ipv4.ovn.ranges=198.51.100.2-198.51.100.9 \
    ipv6.routes=2001:db8:501::/64 ipv6.ovn.ranges=2001:db8:501::2-2001:db8:501::9
lxc network info fabric --target=gw1
lxc network info fabric --target=gw2
```

Check the candidate flag, chassis ID, learn interface, table IDs and any last reconciliation error. LXD creates or reuses the named virtual routing and forwarding devices (VRFs). Leave the bridge peer of `bgp-prova` on the integration bridge: OVN redirects routing-protocol traffic to it. Moving it onto the physical VLAN can break data traffic even when BGP establishes a session.

## Configure route exchange

Configure BIRD on each gateway for the following two paths. LXD does not configure the routing daemon or originate these tenant addresses through its built-in BGP server.

| Path | Interface and VRF for `prova` | Routing policy |
|---|---|---|
| Learn from the ToR | Peer on `bgp-prova` in `bgp-prova-l`, kernel table `100` by default. | Accept the IPv4 and IPv6 defaults and install them in the learn table with reachable next hops. |
| Advertise to the ToR | Read `bgp-prova-e`, kernel table `200` by default. | Import non-default OVN kernel routes (protocol `84`) at metric `100`. Export only routes inherited from that import to the fabric peer, with next hop self. |

Use separate BIRD tables or equivalent filters so that fabric defaults and remote copies (metric `1000`) cannot be exported as local tenant routes. The export-table blackhole routes signal ownership to BIRD; do not install them in the learn table. On the ToR, permit host routes from the authorized pools. Adding a tenant within those pools needs no BIRD reload.

For example, this BIRD kernel protocol reads local IPv4 advertisements. Connect `public4` to the BGP session's IPv4 table and export only routes with `proto = "local4" && source = RTS_INHERIT`. Apply the same policy in a separate IPv6 table and kernel protocol. Use the routing daemon's own configuration for peer addresses, AS numbers and next-hop policy.

```text
ipv4 table public4;
protocol kernel local4 {
    vrf "bgp-prova-e";
    kernel table 200;
    learn;
    ipv4 {
        table public4;
        import where net.len > 0 && krt_source = 84 && krt_metric = 100;
        export none;
    };
}
```

On both gateways, check `ip -4 route show table 100 default` and `ip -6 route show table 100 default` before adding tenants. An empty uplink should already have fabric defaults, but no tenant host routes.

## Attach a tenant and trace its routes

```bash
lxc network create blue --type=ovn network=fabric \
    ipv4.address=10.50.0.1/24 ipv4.nat=true \
    ipv6.address=fd42:50::1/64 ipv6.nat=true
lxc network get blue volatile.network.ipv4.address
lxc network get blue volatile.network.ipv6.address
lxc network load-balancer create blue 2001:db8:501::42
```

The first two addresses are the tenant's automatically allocated SNAT addresses. The last command creates a public VIP. To serve traffic, attach a backend on `blue` and add a listener as described in {ref}`network-load-balancers`.

1. Inspect the OVN Southbound route and follow its `tracked_port` UUID to the port binding. Use a host with MicroOVN database access:

   ```bash
   sudo microovn.ovn-sbctl --columns=ip_prefix,tracked_port find Advertised_Route 'ip_prefix="2001:db8:501::42"'
   ```

   To look up just the tracked port, run `sudo microovn.ovn-sbctl get Port_Binding <tracked_port_UUID> logical_port`. Compare the tenant gateway's chassis redirect binding (`cr-` followed by the gateway port name) with the chassis reported by `lxc network info blue`.

1. On both gateways, inspect the export route:

   ```bash
   ip -6 route show table 200 proto 84 exact 2001:db8:501::42/128
   ```

   Expect metric `100` on the serving gateway. A remote copy at metric `1000` does not qualify for export. For IPv4 SNAT, repeat with `ip -4` and the allocated `/32`.

1. In the gateway's BIRD control client, use `show protocols` to identify the established fabric session and `show route export <session>` to check the advertisement. On the ToR, look up the same host route and verify its next hop and outgoing link lead to that gateway. On a Linux ToR that installs BIRD routes, use `ip -6 route show proto bird exact 2001:db8:501::42/128`. A route confirms ownership; probe the listener from outside the cluster to confirm delivery.

## Verify withdrawal and remove the uplink

Delete the example VIP and repeat the ToR lookup. Its `/128` should disappear after convergence; the tenant's SNAT host routes should remain. Remove any instances or devices using `blue` before deleting the network.

```bash
lxc network load-balancer delete blue 2001:db8:501::42
lxc network delete blue
lxc network delete fabric
```

Deleting `blue` withdraws its SNAT routes. Until `fabric` itself is deleted, the transit router remains available to other tenants and the provider routers keep their learned defaults. LXD refuses to delete a referenced uplink. It leaves the parent bridge and VRFs in place after the uplink is deleted; retire the deployment's BIRD sessions and unused VRFs when they are no longer needed.
