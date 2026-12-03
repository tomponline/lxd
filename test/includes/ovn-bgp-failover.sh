# Exercise both gateways against the same external router while the OVN databases retain quorum.
test_gateway_outage() {
    local name idx vid mac dev active standby chassis binding router before after next
    local ns=tenant-tor bird=/snap/microovn/current/usr/sbin/bird
    local tmp
    tmp=$(mktemp -d /run/bgp-ha.XXXXXX)
    ip netns add "${ns}"
    ip -n "${ns}" link set lo up
    ip -n "${ns}" addr add 203.0.113.1/32 dev lo
    ip -n "${ns}" addr add 2001:db8:ffff::1/128 dev lo
    cat > "${tmp}/tor.conf" <<'EOF'
router id 192.0.2.1;
protocol device {}
protocol static static4 { ipv4; route 0.0.0.0/0 blackhole; }
protocol static static6 { ipv6; route ::/0 blackhole; }
protocol kernel kernel4 { ipv4 { import none; export where source = RTS_BGP; }; }
protocol kernel kernel6 { ipv6 { import none; export where source = RTS_BGP; }; }
EOF
    for idx in 1 2; do
        name="bgp-m${idx}"; vid=$((500+idx)); mac="02:00:51:00:00:0${idx}"
        ip link add "rack${idx}" type bridge
        ip link set "rack${idx}" up
        lxc config device add "${name}" uplink nic nictype=bridged parent="rack${idx}" hwaddr="${mac}"
        dev=$(guest "${name}" -- ip -json link show | jq --exit-status --raw-output --arg mac "${mac}" '.[] | select(.address==$mac) | .ifname')
        guest "${name}" -- microovn.ovs-vsctl add-port br-fabric "${dev}"
        guest "${name}" -- ip link set "${dev}" up
        ip link add "rack${idx}-port" type veth peer name "eth${idx}" netns "${ns}"
        ip link set "rack${idx}-port" master "rack${idx}" up
        ip -n "${ns}" link set "eth${idx}" up
        ip -n "${ns}" link add link "eth${idx}" name "tor${idx}" type vlan id "${vid}"
        ip -n "${ns}" link set "tor${idx}" up
        cat >> "${tmp}/tor.conf" <<EOF
protocol radv tor_ra${idx} { interface "tor${idx}" { min ra interval 3; max ra interval 4; default lifetime 12; }; }
protocol bgp peer${idx} {
  local as 64513; neighbor range fe80::/10 as 64512; interface "tor${idx}"; passive on; hold time 9;
  ipv4 { extended next hop on; import where net ~ [198.51.100.0/24{32,32}]; export where net.len = 0; };
  ipv6 { import where net ~ [2001:db8:501::/64{128,128}]; export where net.len = 0; };
}
EOF
        # The deployment owns this BIRD configuration, not the LXD daemon.
        cat <<'EOF' | lxc file push - "${name}/run/tenant-gateway.conf"
router id 192.0.2.2;
protocol device {}
neighbor table peers;
protocol radv discover_tor { vrf "bgp-prova-l"; neighbors { table peers; }; interface "bgp-prova" { router discovery yes; default lifetime 0; }; }
ipv4 table public4; ipv6 table public6;
protocol kernel loc4 { vrf "bgp-prova-e"; kernel table 200; learn; ipv4 { table public4; import where krt_source = 84 && krt_metric = 100 && net.len > 0; export none; }; }
protocol kernel loc6 { vrf "bgp-prova-e"; kernel table 200; learn; ipv6 { table public6; import where krt_source = 84 && krt_metric = 100 && net.len > 0; export none; }; }
protocol pipe pipe4 { table public4; peer table master4; import none; export all; }
protocol pipe pipe6 { table public6; peer table master6; import none; export all; }
protocol kernel learn4 { vrf "bgp-prova-l"; kernel table 100; ipv4 { import none; export where net.len = 0; }; }
protocol kernel learn6 { vrf "bgp-prova-l"; kernel table 100; ipv6 { import none; export where net.len = 0; }; }
protocol bgp fabric { vrf "bgp-prova-l"; local as 64512; neighbor range fe80::/10 as 64513; interface "bgp-prova"; direct; neighbors { table peers; export all; }; connect retry time 2; hold time 9;
  ipv4 { extended next hop on; next hop self; import where net.len=0; export where proto="loc4" && source=RTS_INHERIT; };
  ipv6 { next hop self; import where net.len=0; export where proto="loc6" && source=RTS_INHERIT; };
}
EOF
        guest "${name}" -- "${bird}" -c /run/tenant-gateway.conf -P /run/tenant-gateway.pid -s /run/tenant-gateway.sock
    done
    ip netns exec "${ns}" "${bird}" -c "${tmp}/tor.conf" -P "${tmp}/tor.pid" -s "${tmp}/tor.sock"
    systemd-run --unit=test-tor-http ip netns exec "${ns}" python3 -m http.server 8081 --bind ::
    cms network set ext ipv4.routes=198.51.100.0/24 ipv4.ovn.ranges=198.51.100.2-198.51.100.9 ipv6.routes=2001:db8:501::/64 ipv6.ovn.ranges=2001:db8:501::2-2001:db8:501::9
    cms network create t1 --type=ovn network=ext ipv4.address=10.50.0.1/24 ipv4.nat=true ipv6.address=fd42:50::1/64 ipv6.nat=true ipv6.dhcp.stateful=true
    router=$(nb --bare --columns=name find Logical_Router | awk '/^lxd-net[0-9]+-lr$/')
    binding="cr-${router}-lrp-ext"
    gateway() {
        for _ in $(seq 40); do
            chassis=$(guest bgp-m1 -- microovn.ovn-sbctl --if-exists get Port_Binding "${binding}" chassis)
            if [ -n "${chassis}" ] && [ "${chassis}" != '[]' ]; then
                guest bgp-m1 -- microovn.ovn-sbctl get Chassis "${chassis}" name | tr -d '"'
                return
            fi
            sleep 1
        done
        return 1
    }
    active=$(gateway)
    case "${active}" in bgp-m1) standby=bgp-m2;; bgp-m2) standby=bgp-m1;; *) return 1;; esac
    # A non-gateway chassis hosts the endpoint and supplies the surviving gateway's live reference.
    # shellcheck disable=SC2016 # Expand switch and port names inside the compute guest.
    guest bgp-compute -- bash -ec 'set -eu
      sw=$(microovn.ovn-nbctl --bare --columns=name find Logical_Switch | awk '\''/^lxd-net[0-9]+-ls-int$/ { print }'\''); test -n "$sw"
      microovn.ovn-nbctl lsp-add "$sw" ha-endpoint -- lsp-set-addresses ha-endpoint "02:00:50:00:00:10 10.50.0.10 fd42:50::10"
      ip netns add endpoint; ip link add ha-ep type veth peer name eth0 netns endpoint
      microovn.ovs-vsctl add-port br-int ha-ep -- set Interface ha-ep external_ids:iface-id=ha-endpoint
      ip link set ha-ep up; ip -n endpoint link set lo up; ip -n endpoint link set eth0 address 02:00:50:00:00:10 up
      ip -n endpoint addr add 10.50.0.10/24 dev eth0; ip -n endpoint addr add fd42:50::10/64 dev eth0 nodad
      ip -n endpoint route add default via 10.50.0.1; ip -n endpoint -6 route replace default via fd42:50::1 dev eth0
      systemd-run --unit=test-ha-http ip netns exec endpoint python3 -m http.server 8080 --bind ::'
    # Concurrent writes through different LXD members must retain both VIPs.
    local ipv4_writer ipv6_writer
    cms network forward create t1 198.51.100.40 target_address=10.50.0.10 &
    ipv4_writer=$!
    guest bgp-m2 -- lxc network forward create t1 2001:db8:501::40 target_address=fd42:50::10 &
    ipv6_writer=$!
    wait "${ipv4_writer}"
    wait "${ipv6_writer}"
    route_via() {
        local want=$1
        for _ in $(seq 80); do
            if ip -n "${ns}" route show proto bird exact 198.51.100.40/32 | grep -wF "${want}" && ip -n "${ns}" -6 route show proto bird exact 2001:db8:501::40/128 | grep -wF "${want}"; then return 0; fi
            sleep 1
        done
        return 1
    }
    probe_ha() {
        ip netns exec "${ns}" curl --noproxy '*' -fsS --retry 3 --retry-all-errors --max-time 4 --interface 203.0.113.1 http://198.51.100.40:8080/ >/dev/null
        ip netns exec "${ns}" curl --noproxy '*' -fsS --retry 3 --retry-all-errors --max-time 4 --interface 2001:db8:ffff::1 'http://[2001:db8:501::40]:8080/' >/dev/null
        guest bgp-compute -- ip netns exec endpoint python3 -c 'import socket
for addr in ("203.0.113.1", "2001:db8:ffff::1"):
    with socket.create_connection((addr,8081),timeout=4) as conn:
        conn.sendall(b"GET / HTTP/1.0\r\n\r\n"); assert b"200" in conn.recv(128)'
    }
    snapshot() {
        local table
        for table in Logical_Router_Static_Route Logical_Router_Policy NAT HA_Chassis HA_Chassis_Group; do nb list "${table}"; done
    }
    route_via "tor${active#bgp-m}"
    probe_ha
    # Change the configured gateway set while the tenant is live. Verify
    # traffic after the move and again after the removed exit is restored.
    cms cluster role add "${standby}" ovn-chassis
    wait_exits 1
    route_via "tor${standby#bgp-m}"
    probe_ha
    cms cluster role remove "${standby}" ovn-chassis
    wait_exits 2
    active=$(gateway)
    case "${active}" in bgp-m1) standby=bgp-m2;; bgp-m2) standby=bgp-m1;; *) return 1;; esac
    route_via "tor${active#bgp-m}"
    probe_ha
    local compute_uuid ha_uuid compute_ip tunnel
    compute_uuid=$(guest bgp-m1 -- microovn.ovn-sbctl get Chassis bgp-compute _uuid)
    ha_uuid=$(guest bgp-m1 -- microovn.ovn-sbctl get Port_Binding "${binding}" ha_chassis_group)
    test "$(guest bgp-m1 -- microovn.ovn-sbctl get Port_Binding ha-endpoint chassis)" = "${compute_uuid}"
    guest bgp-m1 -- microovn.ovn-sbctl get HA_Chassis_Group "${ha_uuid}" ref_chassis | grep -F "${compute_uuid}"
    compute_ip=$(guest bgp-compute -- microovn.ovs-vsctl get Open_vSwitch . external_ids:ovn-encap-ip | tr -d '"')
    tunnel=$(guest "${standby}" -- microovn.ovs-vsctl --bare --columns=name find Interface type=geneve "options:remote_ip=\"${compute_ip}\"")
    test "$(guest "${standby}" -- microovn.ovs-vsctl get Interface "${tunnel}" bfd_status:forwarding | tr -d '"')" = true
    for name in bgp-m1 bgp-m2; do guest "${name}" -- systemctl kill --kill-whom=main --signal=STOP snap.lxd.daemon; done
    before=$(snapshot)
    guest "${active}" -- snap stop microovn.chassis microovn.switch
    next="tor${standby#bgp-m}"
    route_via "${next}"
    test "$(gateway)" = "${standby}"
    probe_ha
    after=$(snapshot)
    test "${before}" = "${after}"
    guest "${active}" -- snap start microovn.switch microovn.chassis
    for name in bgp-m1 bgp-m2; do guest "${name}" -- systemctl kill --kill-whom=main --signal=CONT snap.lxd.daemon; done
    cms network delete t1
    /snap/microovn/current/usr/sbin/birdc -s "${tmp}/tor.sock" down
    systemctl stop test-tor-http
    ip netns del "${ns}"
    for idx in 1 2; do lxc config device remove "bgp-m${idx}" uplink; ip link del "rack${idx}"; done
    rm -r "${tmp}"
}
