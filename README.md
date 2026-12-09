# T3 Brigade Fleet

T3 Brigade Fleet dispatches T3 Code sessions across an allowlisted set of
machines. It gives operators of several T3 Code hosts one CLI to start work,
track requests, and recover an uncertain dispatch.

The CLI works with [T3 Code](https://github.com/pingdotgg/t3code) on each
target machine.

## Install

Use Python 3.11 or newer. The package has no third-party Python runtime
dependencies. For evaluation, install from the public repository:

```bash
pipx install git+https://github.com/escoffier-labs/t3-brigade-fleet.git
```

- `t3-fleet` is the controller CLI for dispatch, status, and recovery.
- `t3-fleet-agent` talks to T3 Code on the target.
- `t3-lane` is the [local lane client](docs/lane-client.md) for binding a
  thread and delivering evidence or context.

The project is pre-1.0. For deployment, use a reviewed commit and an
operator-owned pin. The [pinned runtime builder](scripts/build-public-runtime.py)
builds and verifies a wheel against the pin's Git commit, tree, and package
contract. The
[installer](scripts/install-public-runtime.py) can plan and verify changes
against an existing layout. In-place pin upgrades support POSIX source wrappers
and retain a transaction record for rollback. The installer expects two
managed commands in existing virtual environments and Windows user-site
layouts. Prepare a separate install before switching those launchers to a
wheel that includes `t3-lane`. See the
[pinned runtime procedure](docs/deployment.md#pinned-runtime-artifacts) for the
required interpreter flags, artifact checks, and rollback steps.

## Quick start

Try the shipped offline example from a source checkout after installing
`t3-fleet`:

```bash
git clone https://github.com/escoffier-labs/t3-brigade-fleet.git
cd t3-brigade-fleet
chmod 600 examples/local.example.toml
T3_FLEET_CONFIG="$PWD/examples/local.example.toml" t3-fleet doctor
```

The example points at an intentionally unavailable local agent. The diagnostic
exits successfully with `blocked_offline` because the target cannot accept work.
For a live target, follow the
[deployment prerequisites](docs/deployment.md#before-a-real-dispatch), then
[submit and wait for a request](docs/quickstart.md).

## Public commands

Use `t3-fleet` to inspect readiness and capacity, submit and follow work, and
respond to requests that need operator input.

- `t3-fleet doctor`
- `t3-fleet capacity`
- `t3-fleet submit`
- `t3-fleet status`
- `t3-fleet wait`
- `t3-fleet followup`
- `t3-fleet interrupt`
- `t3-fleet approve`
- `t3-fleet answer`
- `t3-fleet recover`
- `t3-fleet tick`

`answer` is JSON-stdin-only. See the
[quick start](docs/quickstart.md#5-inspect-attention-and-completion) for its
input shape.

## How it works

![The dispatch skill guides the controller. The controller exchanges requests and results with the target agent over a local process or SSH. On the target, the agent reads local T3 Code and updates the request receipt.](docs/assets/dispatch-flow.svg)

The controller checks policy and capacity before it sends the request to the
target agent. For enrolled dispatch, the controller obtains a model plan and
the target obtains launch admission. The agent talks to T3 Code over loopback.
The target records a receipt keyed to the request so later commands can match
the correct session.

Run `t3-fleet-agent observe` on the target to check T3 Code snapshots and
refresh receipts and reservation status. If a transport failure leaves a
dispatch outcome unknown, an operator can authorize `t3-fleet recover` to
reconcile the existing request from target evidence without replaying the
prompt. See the [recovery guide](docs/recovery.md) for containment and when
capacity remains reserved.

The [shared dispatch skill](skills/t3-fleet-dispatch/SKILL.md) guides agents
through choosing a route, checking readiness, and handling approvals and
recovery with the CLI.

## Configuration

Start with the [fleet TOML example](examples/fleet.example.toml). Keep the
active file outside the checkout and set it to mode `0600` on Unix. It defines
allowed hosts and transports, per-host repository paths, and capacity limits.
Configure and authenticate T3 Code on each target before dispatching.

Install a compatible Brigade CLI separately on the controller and each target.
With enrollment off, dispatch still needs Brigade model admission for an
explicit logical seat. With enrollment required, the Brigade Hub owns routing
and reservations through the CLI. Keep credentials and operator pins in
protected storage. See [deployment](docs/deployment.md) and the
[security model](docs/security-model.md).

## BrigadeStack integration

When fleet routing sends a `brigade run` seat to another machine,
[BrigadeStack](https://github.com/escoffier-labs/brigadestack) can call an external
`t3-fleet` client. In turn, the client uses the external `brigade` CLI for
model admission and enrolled reservation operations.

## Reference

- [Architecture](docs/architecture.md)
- [Wire schemas](schemas/)
- [Changelog](CHANGELOG.md)
- [Contributing](CONTRIBUTING.md)
- [Apache-2.0 license](LICENSE)
