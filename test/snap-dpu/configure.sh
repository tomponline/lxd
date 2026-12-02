#!/bin/bash
set -euo pipefail
shopt -s inherit_errexit

if [ "${EUID}" -ne 0 ]; then
    echo "This test must be run as root." >&2
    exit 1
fi

# shellcheck disable=SC1091
. "$(dirname "${BASH_SOURCE[0]}")/../includes/logging.sh"
# shellcheck disable=SC2034 # Used by sub_test.
TEST_CURRENT_DESCRIPTION="DPU agent snap configuration"

sub_test "The agent service is disabled and inactive on install"
services=$(LC_ALL=C snap services lxd-dpu-agent)
[ "$(awk 'NR > 1 { print $2, $3 }' <<< "${services}")" = 'disabled inactive' ]

sub_test "The configure hook accepts state-dir and the wrapper uses it for preseed"
state_dir=$(mktemp -d /var/snap/lxd-dpu-agent/common/configure-test.XXXXXX)
snap set lxd-dpu-agent state-dir="${state_dir}"
[ "$(snap get lxd-dpu-agent state-dir)" = "${state_dir}" ]

listen_address=127.0.0.1:18443
printf 'config:\n  core.https_address: %s\n' "${listen_address}" | snap run lxd-dpu-agent init --preseed
grep -Fx "  core.https_address: ${listen_address}" "${state_dir}/config.yaml"

# Restore the default for the system tests, preserving state on failure.
snap unset lxd-dpu-agent state-dir
rm "${state_dir}/config.yaml"
rmdir "${state_dir}"
