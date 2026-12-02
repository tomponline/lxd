dpu_join_token() {
  local name="${1:-dpu0}"
  lxc query -X POST /1.0/cluster/constituents -d "{\"name\":\"${name}\",\"type\":\"dpu\"}" |
    jq --exit-status --raw-output '.metadata | select(.type == "Constituent certificate") | @base64'
}

dpu_join() {
  local token="${1}"
  lxd-dpu-agent --state-dir "${LXD_DIR}/dpu" --listen-address "127.0.0.1:$(local_tcp_port)" join "${token}"
}

dpu_agent_start() {
  local state_dir="${1}"
  local listen_address="${2}"
  lxd-dpu-agent --state-dir "${state_dir}" --listen-address "${listen_address}" &
  DPU_AGENT_PID=$!
}

dpu_agent_stop() {
  if [ -n "${DPU_AGENT_PID:-}" ]; then
    kill "${DPU_AGENT_PID}" 2>/dev/null || true
    wait "${DPU_AGENT_PID}" 2>/dev/null || true
    DPU_AGENT_PID=""
  fi
}

dpu_wait_state() {
  local name="${1}" trusted="${2}" reachable="${3}"
  for _ in $(seq 1 100); do
    if lxc query "/1.0/cluster/constituents/${name}/state" |
      jq --exit-status --argjson trusted "${trusted}" --argjson reachable "${reachable}" \
        '(.trusted == $trusted) and (.reachable == $reachable)' >/dev/null 2>&1; then
      return 0
    fi

    sleep 0.1
  done

  echo "ERROR: Constituent ${name} did not report trusted=${trusted} reachable=${reachable}"
  lxc query "/1.0/cluster/constituents/${name}/state" || true
  return 1
}

test_dpu_trust_established() {
  local LXD_DIR state_dir listen_address token
  LXD_DIR="$(mktemp -d -p "${TEST_DIR}" XXX)"
  spawn_lxd "${LXD_DIR}" false
  lxc cluster enable owner
  state_dir="${LXD_DIR}/dpu"
  listen_address="127.0.0.1:$(local_tcp_port)"
  token="$(dpu_join_token)"

  sub_test "A completed loopback mTLS handshake marks the DPU trusted and reachable"
  lxd-dpu-agent --state-dir "${state_dir}" --listen-address "${listen_address}" join "${token}"
  dpu_agent_start "${state_dir}" "${listen_address}"
  dpu_wait_state dpu0 true true
  lxc query '/1.0/cluster/constituents?recursion=1' | jq --exit-status '.[0].state.trusted == true'

  sub_test "An unreachable agent stays trusted and becomes usable again after recovery"
  kill -STOP "${DPU_AGENT_PID}"
  dpu_wait_state dpu0 true false
  kill -CONT "${DPU_AGENT_PID}"
  dpu_wait_state dpu0 true true

  dpu_agent_stop
  kill_lxd "${LXD_DIR}"
}

test_dpu_agent_unreachable() {
  local LXD_DIR state_dir listen_address token
  LXD_DIR="$(mktemp -d -p "${TEST_DIR}" XXX)"
  spawn_lxd "${LXD_DIR}" false
  lxc cluster enable owner
  state_dir="${LXD_DIR}/dpu"
  listen_address="127.0.0.1:$(local_tcp_port)"
  token="$(dpu_join_token)"

  lxd-dpu-agent --state-dir "${state_dir}" --listen-address "${listen_address}" join "${token}"
  dpu_agent_start "${state_dir}" "${listen_address}"
  dpu_wait_state dpu0 true true

  sub_test "A silent agent is reported unreachable and keeps being retried"
  kill -STOP "${DPU_AGENT_PID}"
  dpu_wait_state dpu0 true false
  sleep 2
  dpu_wait_state dpu0 true false

  sub_test "Recovery is detected without triggering a state read"
  kill -CONT "${DPU_AGENT_PID}"
  dpu_wait_state dpu0 true true

  dpu_agent_stop
  kill_lxd "${LXD_DIR}"
}

test_dpu_remove() {
  local LXD_DIR token fingerprint
  LXD_DIR="$(mktemp -d -p "${TEST_DIR}" XXX)"
  spawn_lxd "${LXD_DIR}" false
  lxc cluster enable owner
  token="$(dpu_join_token)"
  dpu_join "${token}"

  sub_test "Remove the directory entry and its pinned certificate"
  fingerprint="$(cert_fingerprint "${LXD_DIR}/dpu/identity/agent.crt")"
  lxc query /1.0/cluster/constituents/dpu0/state | jq --exit-status '.trusted == true'
  [ "$(lxd sql global --format csv "SELECT count(*) FROM identities WHERE identifier='${fingerprint}'")" = 1 ]
  [ "$(lxd sql global --format csv "SELECT count(*) FROM certificates WHERE fingerprint='${fingerprint}'")" = 1 ]
  lxc query -X DELETE /1.0/cluster/constituents/dpu0
  lxc query /1.0/cluster/constituents | jq --exit-status '. == []'
  if lxc query /1.0/cluster/constituents/dpu0/state; then
    echo 'ERROR: Removed constituent still has a state endpoint'
    exit 1
  fi

  [ "$(lxd sql global --format csv "SELECT count(*) FROM identities WHERE identifier='${fingerprint}'")" = 0 ]
  [ "$(lxd sql global --format csv "SELECT count(*) FROM certificates WHERE fingerprint='${fingerprint}'")" = 0 ]
  kill_lxd "${LXD_DIR}"
}

test_dpu_join_validation() {
  local LXD_DIR token other_token address
  LXD_DIR="$(mktemp -d -p "${TEST_DIR}" XXX)"
  spawn_lxd "${LXD_DIR}" false
  lxc cluster enable owner
  address="$(lxc config get core.https_address)"

  openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=dpu0 -keyout "${LXD_DIR}/join.key" -out "${LXD_DIR}/join.crt"

  sub_test "Reject non-constituent tokens even with a rewritten type"
  other_token="$(lxc query -X POST /1.0/auth/identities/tls -d '{"name":"client","token":true}' |
    jq --exit-status --raw-output '.type = "Constituent certificate" | @base64')"
  curl -ksS --cert "${LXD_DIR}/join.crt" --key "${LXD_DIR}/join.key" \
    --json "$(jq --exit-status --null-input --compact-output --arg token "${other_token}" --arg address "${address}" '{token:$token,address:$address}')" \
    "https://${address}/1.0/cluster/constituents/accept" | jq --exit-status '.error_code == 403'

  sub_test "Invalid addresses and failed reverse verification leave the token pending"
  token="$(dpu_join_token)"
  for rejected in localhost:8443 127.0.0.1 127.0.0.1:0 "${address}"; do
    curl -ksS --cert "${LXD_DIR}/join.crt" --key "${LXD_DIR}/join.key" \
      --json "$(jq --exit-status --null-input --compact-output --arg token "${token}" --arg address "${rejected}" '{token:$token,address:$address}')" \
      "https://${address}/1.0/cluster/constituents/accept" | jq --exit-status '.error_code == 400'
    lxc query /1.0/cluster/constituents | jq --exit-status '. == []'
  done

  dpu_join "${token}"
  lxc query /1.0/cluster/constituents/dpu0/state | jq --exit-status '.trusted == true'
  kill_lxd "${LXD_DIR}"
}

test_dpu_agent_init() {
  local LXD_DIR state_dir listen_address token agent_pid
  LXD_DIR="$(mktemp -d -p "${TEST_DIR}" XXX)"
  spawn_lxd "${LXD_DIR}" false
  lxc cluster enable owner
  state_dir="${LXD_DIR}/dpu"
  listen_address="127.0.0.1:$(local_tcp_port)"

  sub_test "A preseed configures the listen address"
  printf 'config:\n  core.https_address: %s\n' "${listen_address}" |
    lxd-dpu-agent --state-dir "${state_dir}" init --preseed
  [ "$(yq -r --exit-status '.config["core.https_address"]' "${state_dir}/config.yaml")" = "${listen_address}" ]

  sub_test "The join and the daemon use the configured address"
  token="$(dpu_join_token)"
  lxd-dpu-agent --state-dir "${state_dir}" join "${token}"
  lxc query /1.0/cluster/constituents/dpu0 | jq --exit-status --arg addr "${listen_address}" '.address == $addr'
  lxd-dpu-agent --state-dir "${state_dir}" &
  agent_pid=$!
  dpu_wait_state dpu0 true true
  kill "${agent_pid}"
  wait "${agent_pid}" 2>/dev/null || true

  sub_test "An invalid preseed address is rejected"
  if printf 'config:\n  core.https_address: 0.0.0.0:8443\n' | lxd-dpu-agent --state-dir "${state_dir}" init --preseed; then
    echo "ERROR: A wildcard preseed address was accepted"
    exit 1
  fi

  kill_lxd "${LXD_DIR}"
}

test_dpu_add() {
  local LXD_DIR state0 state1 addr0 addr1 token0 token1 pid0 pid1 names new_state new_addr
  LXD_DIR="$(mktemp -d -p "${TEST_DIR}" XXX)"
  spawn_lxd "${LXD_DIR}" false
  lxc cluster enable owner

  state0="${LXD_DIR}/dpu0"
  state1="${LXD_DIR}/dpu1"
  addr0="127.0.0.1:$(local_tcp_port)"
  addr1="127.0.0.1:$(local_tcp_port)"

  sub_test "CLI add prints a single-use token carrying the host address and DPU name"
  token0="$(lxc cluster constituent add --quiet dpu0)"
  echo "${token0}" | base64 -d | jq --exit-status --arg name dpu0 '.client_name == $name and .type == "Constituent certificate" and (.addresses | length > 0) and (.secret != "") and (.expires_at != null)'

  sub_test "REST add returns another token for the same member"
  token1="$(dpu_join_token dpu1)"
  echo "${token1}" | base64 -d | jq --exit-status '.client_name == "dpu1" and .type == "Constituent certificate"'
  lxc query /1.0/cluster/constituents | jq --exit-status '. == []'

  sub_test "Two agents join the same member"
  lxd-dpu-agent --state-dir "${state0}" --listen-address "${addr0}" join "${token0}"
  lxd-dpu-agent --state-dir "${state1}" --listen-address "${addr1}" join "${token1}"
  lxd-dpu-agent --state-dir "${state0}" --listen-address "${addr0}" &
  pid0=$!
  lxd-dpu-agent --state-dir "${state1}" --listen-address "${addr1}" &
  pid1=$!
  dpu_wait_state dpu0 true true
  dpu_wait_state dpu1 true true

  sub_test "API and CLI expose the directory records"
  lxc query /1.0/cluster/constituents/dpu0 | jq --exit-status --arg addr "${addr0}" '.name == "dpu0" and .type == "dpu" and .address == $addr and .member == "owner" and (has("state") | not)'
  lxc cluster constituent list --format json | jq --exit-status --arg a "${addr0}" --arg b "${addr1}" 'length == 2 and (map(.name) | sort) == ["dpu0", "dpu1"] and (map(select(.name == "dpu0"))[0].address == $a) and (map(select(.name == "dpu1"))[0].address == $b) and all(.[]; .state.trusted and .state.reachable)'
  names="$(lxc cluster constituent list --format yaml | yq --exit-status -r 'map(.name) | sort | .[]')"
  [ "${names}" = $'dpu0\ndpu1' ]
  [ "$(lxc cluster constituent list --format csv | wc -l)" = 2 ]
  local header
  for header in NAME TYPE ADDRESS MEMBER STATE; do
    lxc cluster constituent list --format table | grep -wF "${header}" >/dev/null
  done

  lxc cluster constituent show dpu0 | yq --exit-status '.name == "dpu0" and .type == "dpu" and .address == "'"${addr0}"'" and .member == "owner" and .state.trusted == true'

  sub_test "PATCH set and unset change only the constituent configuration"
  lxc cluster constituent set dpu0 user.keep=preserved user.drop=temporary
  lxc cluster constituent unset dpu0 user.drop
  lxc query /1.0/cluster/constituents/dpu0 | jq --exit-status '.config == {"user.keep": "preserved"}'
  lxc cluster constituent show dpu0 | yq --exit-status '.config["user.keep"] == "preserved" and (.config["user.drop"] // "") == ""'

  sub_test "Constituents and configuration survive an LXD restart"
  shutdown_lxd "${LXD_DIR}"
  respawn_lxd "${LXD_DIR}" true
  dpu_wait_state dpu0 true true
  dpu_wait_state dpu1 true true
  lxc cluster constituent show dpu0 | yq --exit-status '.name == "dpu0" and .config["user.keep"] == "preserved" and .state.trusted == true'

  sub_test "A consumed token cannot join a second agent"
  new_state="${LXD_DIR}/replay"
  new_addr="127.0.0.1:$(local_tcp_port)"
  if lxd-dpu-agent --state-dir "${new_state}" --listen-address "${new_addr}" join "${token1}"; then
    echo "ERROR: A consumed constituent token was accepted again"
    exit 1
  fi

  lxc query /1.0/cluster/constituents | jq --exit-status 'length == 2'

  kill "${pid0}" "${pid1}" 2>/dev/null || true
  wait "${pid0}" "${pid1}" 2>/dev/null || true
  kill_lxd "${LXD_DIR}"
}

test_dpu_agent_restart() {
  local LXD_DIR state_dir listen_address token fingerprint pid
  LXD_DIR="$(mktemp -d -p "${TEST_DIR}" XXX)"
  spawn_lxd "${LXD_DIR}" false
  lxc cluster enable owner
  state_dir="${LXD_DIR}/dpu"
  listen_address="127.0.0.1:$(local_tcp_port)"
  token="$(dpu_join_token)"

  lxd-dpu-agent --state-dir "${state_dir}" --listen-address "${listen_address}" join "${token}"
  fingerprint="$(cert_fingerprint "${state_dir}/identity/agent.crt")"
  cp "${state_dir}/state.yaml" "${LXD_DIR}/state.before"

  sub_test "A restarted agent serves from its saved association without joining"
  lxd-dpu-agent --state-dir "${state_dir}" --listen-address "${listen_address}" &
  pid=$!
  dpu_wait_state dpu0 true true
  kill "${pid}"
  wait "${pid}" 2>/dev/null || true
  dpu_wait_state dpu0 true false
  lxd-dpu-agent --state-dir "${state_dir}" --listen-address "${listen_address}" &
  pid=$!
  dpu_wait_state dpu0 true true

  sub_test "Joining again is idempotent and keeps the association"
  lxd-dpu-agent --state-dir "${state_dir}" --listen-address "${listen_address}" join "${token}"
  [ "$(cert_fingerprint "${state_dir}/identity/agent.crt")" = "${fingerprint}" ]
  cmp "${LXD_DIR}/state.before" "${state_dir}/state.yaml"

  lxc query /1.0/cluster/constituents | jq --exit-status 'length == 1'

  kill "${pid}" 2>/dev/null || true
  wait "${pid}" 2>/dev/null || true
  kill_lxd "${LXD_DIR}"
}

test_dpu_remove_member() {
  local cert token listen_address fingerprint agent_pid state_dir
  spawn_lxd_and_bootstrap_cluster
  # shellcheck disable=SC2153
  cert="$(cert_to_yaml "${LXD_ONE_DIR}/cluster.crt")"
  spawn_lxd_and_join_cluster "${cert}" 2 1 "${LXD_ONE_DIR}"

  state_dir="${LXD_TWO_DIR}/dpu"
  listen_address="100.64.1.102:$(local_tcp_port)"
  token="$(LXD_DIR="${LXD_TWO_DIR}" lxc cluster constituent add --quiet dpu2)"

  sub_test "A DPU joins the second member"
  # shellcheck disable=SC2154
  ip netns exec "${ns2}" lxd-dpu-agent --state-dir "${state_dir}" --listen-address "${listen_address}" join "${token}"
  fingerprint="$(cert_fingerprint "${state_dir}/identity/agent.crt")"
  ip netns exec "${ns2}" lxd-dpu-agent --state-dir "${state_dir}" --listen-address "${listen_address}" &
  agent_pid=$!
  LXD_DIR="${LXD_TWO_DIR}" dpu_wait_state dpu2 true true
  LXD_DIR="${LXD_ONE_DIR}" lxc query /1.0/cluster/constituents/dpu2 | jq --exit-status '.member == "node2" and (has("state") | not)'
  LXD_DIR="${LXD_ONE_DIR}" lxc query '/1.0/cluster/constituents?recursion=1' | jq --exit-status '.[0] | .name == "dpu2" and .state.trusted and .state.reachable'

  sub_test "Removing the member drops its constituents, identities and certificates"
  [ "$(LXD_DIR="${LXD_ONE_DIR}" lxd sql global --format csv "SELECT COUNT(*) FROM constituents WHERE name='dpu2'")" = 1 ]
  LXD_DIR="${LXD_ONE_DIR}" lxc cluster remove node2
  [ "$(LXD_DIR="${LXD_ONE_DIR}" lxd sql global --format csv "SELECT COUNT(*) FROM constituents WHERE name='dpu2'")" = 0 ]
  [ "$(LXD_DIR="${LXD_ONE_DIR}" lxd sql global --format csv "SELECT COUNT(*) FROM identities WHERE identifier='${fingerprint}'")" = 0 ]
  [ "$(LXD_DIR="${LXD_ONE_DIR}" lxd sql global --format csv "SELECT COUNT(*) FROM certificates WHERE fingerprint='${fingerprint}'")" = 0 ]

  kill "${agent_pid}" 2>/dev/null || true
  wait "${agent_pid}" 2>/dev/null || true
  kill_lxd "${LXD_ONE_DIR}"
  kill_lxd "${LXD_TWO_DIR}"
}

test_dpu_constituent_config() {
  local LXD_DIR path=/1.0/cluster/constituents/dpu0
  LXD_DIR="$(mktemp -d -p "${TEST_DIR}" XXX)"
  spawn_lxd "${LXD_DIR}" false
  lxc cluster enable owner
  dpu_join "$(dpu_join_token)"

  sub_test "PATCH merges and unsets keys; PUT replaces the configuration"
  lxc query -X PUT "${path}" -d '{"config":{"user.first":"one","user.second":"two","user.unset":"old"}}'
  lxc query -X PATCH "${path}" -d '{"config":{"user.first":"new","user.unset":""}}'
  lxc query "${path}" | jq --exit-status '.config == {"user.first":"new","user.second":"two"}'
  lxc query -X PUT "${path}" -d '{"config":{"user.first":"replacement"}}'
  lxc query "${path}" | jq --exit-status '.config == {"user.first":"replacement"}'

  sub_test "Reject unknown keys without changing configuration"
  local method
  for method in PUT PATCH; do
    if lxc query -X "${method}" "${path}" -d '{"config":{"user.first":"changed","other.key":"invalid"}}'; then
      echo "ERROR: ${method} accepted an invalid constituent configuration key"
      exit 1
    fi

    lxc query "${path}" | jq --exit-status '.config == {"user.first":"replacement"}'
  done

  kill_lxd "${LXD_DIR}"
}
