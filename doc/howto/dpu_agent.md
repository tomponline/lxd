---
myst:
  html_meta:
    description: Pair a DPU with its LXD host manually and configure the LXD DPU agent snap service.
---

(howto-dpu-agent)=
# How to pair a DPU agent

LXD can manage the DPUs attached to a cluster member.
Each DPU is recorded as a constituent of type `dpu`, associated with the member that owns it.
The `lxd-dpu-agent` program runs on the DPU, serves LXD over the DPU's OAM interface, and establishes mutual TLS trust with the owning member.

Pairing is manual at this stage: the operator requests a join token on the host and gives it to the agent.
A token is single-use and expires.

(howto-dpu-agent-prerequisites)=
## Prerequisites

- The DPU runs the `lxd-dpu-agent` snap and has an OAM address reachable from its LXD host.
- The LXD host is reachable from the DPU over OAM on its HTTPS address.
- The host's `core.https_address` covers its OAM address, so that join tokens include an address on the OAM network.
- The host is a LXD cluster member.

The agent binds only the OAM address that you configure.
It does not listen on tenant or client networks.

(howto-dpu-agent-token)=
## Request a join token

On the LXD host, request a token for the DPU name that you want to use:

```bash
lxc cluster constituent add dpu0
```

The command prints a base64-encoded token.
The token contains the host's network certificate fingerprint and address, the DPU name, an expiry time, and a join secret.
The addresses in the token are the ones that the host's `core.https_address` covers, so LXD must also listen on the host's OAM address for the token to include it.
A wildcard address covers every interface:

```bash
lxc config set core.https_address 0.0.0.0:8443
```

The constituent does not exist in the directory until the agent joins with the token.

(howto-dpu-agent-service)=
## Configure the agent snap service

The agent snap runs `lxd-dpu-agent` as a daemon.

Set the OAM address that the agent serves on and reports to LXD, using the address and port that LXD can reach over OAM.
Like `lxd init`, the `init` command configures the agent interactively:

```bash
sudo lxd-dpu-agent init
```

or non-interactively from a preseed on standard input:

```bash
sudo lxd-dpu-agent init --preseed <<EOF
config:
  core.https_address: 10.0.0.5:8443
EOF
```

Only the listen address is needed, so `config.core.https_address` is the only supported preseed field.
The address must be a literal IP address and port, so the agent binds only the OAM interface.
`init` saves the address as `config.yaml` in the state directory; `join` and the service use it when no `--listen-address` option is given.

The state directory defaults to `/var/snap/lxd-dpu-agent/common`.
It holds the agent's certificate and key (`identity/agent.crt` and `identity/agent.key`), the saved association (`state.yaml`) and the configuration written by `init` (`config.yaml`).
If an existing certificate and key are stored directly in the state directory, the agent continues to use them unchanged.
If you need a different state directory, set `state-dir` before running `init`:

```bash
sudo snap set lxd-dpu-agent state-dir=/var/snap/lxd-dpu-agent/common/custom-state
```

The service is installed disabled, and it needs the association from the join below before it can serve.
Starting it earlier makes it exit with `No listen address configured` or `No association found` and `restart-condition: on-failure` restarts it in a loop, so start the service only after a successful join.
Check the installed configuration with:

```bash
snap services lxd-dpu-agent
```

The agent creates its certificate and key together on first use and reuses them afterward.

(howto-dpu-agent-join)=
## Join the DPU

Run the join with the token from the host.
The join command dials only the token's addresses that are in the subnet of its listen address, taken from the local interface that holds that address, and uses the first one that presents the certificate matching the token fingerprint; it presents the agent certificate and saves the association in the state directory.
It also starts a temporary listener so the host can check that the agent answers at the reported address.
When no token address is in that subnet, the join fails with an error naming the listen address's subnet and the token's addresses instead of dialing the others.

```bash
sudo snap run lxd-dpu-agent join <token>
```

The join uses the address configured with `init`; pass `--listen-address` to override it for the join.

If the token is invalid or expired, the address is not a literal IP address and port, or the host cannot reach the agent at the reported address with the same certificate, the join is rejected and the constituent remains untrusted.

After a successful join, start the snap service and enable it to start automatically at boot:

```bash
sudo snap start --enable lxd-dpu-agent
```

On every later start, the agent loads `state.yaml` and the saved host certificate and serves without joining again.
Running `join` again with the same state directory is idempotent: it succeeds without contacting the host when the saved association matches the token's DPU name and host certificate.

(howto-dpu-agent-repair)=
### Re-pair after removal or certificate rotation

Without `--force`, `join` succeeds as an idempotent check of the saved association: it does not redeem the token, and it fails with an explanatory error when the token's DPU name or host certificate does not match the saved state.
Use these steps to re-pair a DPU after removing its constituent record, after rotating the host's network certificate (for example with `lxc cluster update-certificate`), or when moving the DPU to another host.

If the old constituent is still registered, {ref}`remove it <howto-dpu-agent-remove>` before requesting a new token.
LXD cannot issue a token for a registered name, and joining under a different name still fails if the old record holds the agent's address.

{ref}`Request a new token <howto-dpu-agent-token>` from the LXD host that will own the DPU.
If you rotated the host's certificate, request the token after the rotation so it carries the new fingerprint.
On the DPU, stop the service so `join` can bind the OAM address for the host's check, then join and restart the service:

```bash
sudo snap stop lxd-dpu-agent
sudo snap run lxd-dpu-agent join --force <new token>
sudo snap start lxd-dpu-agent
```

LXD sends no work to the DPU until it has rejoined and is reachable.

(howto-dpu-agent-check)=
## Check the pairing

List the constituents and show one record:

```bash
lxc cluster constituent list
lxc cluster constituent show dpu0
```

The list shows the name, type, OAM address, owning member, and state.
The `show` command displays the configuration and the `trusted` and `reachable` state. REST clients can retrieve the state of one constituent from `/1.0/cluster/constituents/<name>/state`.

- `trusted` becomes true once the TLS identity is active and the host has verified the agent.
- `reachable` is true while the agent answers the host's regular health check.

Set `user.*` configuration on a constituent with `set` and remove a key with `unset`:

```bash
lxc cluster constituent set dpu0 user.role=storage
lxc cluster constituent unset dpu0 user.role
```

Only `user.*` keys are accepted.

(howto-dpu-agent-remove)=
## Remove a DPU

Remove the directory entry from the host:

```bash
lxc cluster constituent remove dpu0
```

This drops the constituent, its identity, and its certificate.
Removing the cluster member that owns a DPU also removes its constituents, identities, and certificates.
