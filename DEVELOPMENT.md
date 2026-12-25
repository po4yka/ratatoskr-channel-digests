# Development

The repository uses Rust 1.100.1, one current PostgreSQL schema, synthetic MTProto/provider fixtures,
and no migration tooling. On the shared development Mac, every compiler-backed command below runs
through `build-gate --`; CI runs the equivalent Cargo command directly.

## Full gate

`.github/workflows/ci.yml` is the command-list source of truth. A separate `deny` job runs `cargo deny --locked check` on its own, so a new RustSec advisory cannot hide a clippy or test failure behind it. Its `gate` job runs, in this order, with `CHANNEL_DIGEST_TEST_DATABASE_URL=postgres://channel_digest:channel_digest@127.0.0.1:15435/channel_digest` and `CHANNEL_DIGEST_TEST_NATS_URL=nats://127.0.0.1:14224` set:

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
cargo test --workspace --all-features --locked -- --test-threads=1
cargo build --workspace --all-targets --all-features --locked
cargo doc --workspace --all-features --no-deps --locked
cargo build --workspace --release --locked --jobs 2
```

It then enforces the 850-line Rust source ceiling and a content/credential-to-outbox audit, and runs `git diff --check`. Locally, prefix each compiler-backed command with `build-gate --`.

Two more jobs handle the release artifact. `artifact` builds the `Dockerfile` on an arm64 runner, checks that its
`export` stage holds exactly the two binaries that `deploy/systemd/` starts, and runs
`.github/scripts/smoke-artifact.sh`. `release-artifact` publishes the binaries, on `main` only, after `gate` and
`artifact` passed; see [OPERATIONS.md](docs/OPERATIONS.md#release-artifact). To run the smoke test on your own
architecture:

```sh
docker build --tag ratatoskr-channel-digests:ci .
bash .github/scripts/smoke-artifact.sh ratatoskr-channel-digests:ci
```

The smoke test starts its own PostgreSQL on a network without a route out. The worker gets a synthetic session from
`.github/scripts/synthetic-session.py`, so it never calls Telegram.

## Test services

Start disposable PostgreSQL 17 and NATS JetStream fixtures before the gate, on the ports and with the
images that `ci.yml` uses:

```sh
docker run -d --name channel-digest-postgres \
  -e POSTGRES_USER=channel_digest -e POSTGRES_PASSWORD=channel_digest -e POSTGRES_DB=channel_digest \
  -p 127.0.0.1:15435:5432 \
  postgres:17@sha256:00bac32e99d4924150fa2a55aa5ae7ef0cea493b04f9484af55219ca20152a57
docker run -d --name channel-digest-nats -p 127.0.0.1:14224:4222 \
  nats@sha256:fa092d225d8f01cf6a2e8dd0cb51f2dc9457a4cabc47996c18eb1c0bd79aa523 -js
```

Many database tests have no built-in default, so set both variables. No test needs a Telegram
credential, network session, private channel, real user/chat identifier, or source body.

## Authorized-broker test

`services/worker/tests/authorized_bus.rs` renders `deploy/nats/identity.conf` into the `authorization`
block of a real `nats-server`, provisions the streams and the five durables as an admin identity, and
proves the worker's connect helper, its five consumers and its envelopes as the
channel-digests identity, including the refusals. It starts the `nats-server` binary when one is on
`PATH` (or named by `CHANNEL_DIGEST_TEST_NATS_SERVER`) and the pinned CI image through `docker`
otherwise. The seed it generates is written to a private temporary file; the deployed seed path is
`/etc/ratatoskr/channel-digests.nkey`. When Platform's ACL changes, copy this service's stanza into
`deploy/nats/identity.conf`; the workspace test fails when the two differ.

## Check configuration

Both binaries accept `check-config`. It parses strict role-specific settings and, for the worker,
authenticates the bounded encrypted session file without binding ports or contacting Telegram.
Diagnostics report only stable error classes and key names.

The worker also has `login`, which signs in to Telegram and writes the session files; see
[OPERATIONS.md](docs/OPERATIONS.md#session-provisioning-and-reauthorization). It is a real sign-in to a real
account, so do not run it in a test.

## After you clone

Turn on the pre-commit hook, which refuses a private key or a credential in a URL. Git cannot turn it on
for you, so each clone does it once:

```bash
git config core.hooksPath .githooks
```

## The Rust skills in this repository

`.agents/skills/` holds eighteen Rust skills vendored from `po4yka/rust-skills`, and
`.claude/skills/` symlinks to them. Unlike the steps above this needs nothing from your machine: the
files are in the tree, so a fresh clone already has them.

Update them with the catalogue and never by hand:

```bash
npx skills update
```

That rewrites `.agents/skills/` and `skills-lock.json` from the catalogue. Run it in one repository,
read the diff, then apply the same change to every Ratatoskr repository whose stack is Rust.
`ratatoskr-workspace/.github/workflows/drift.yml` fails when one copy differs from the others.
