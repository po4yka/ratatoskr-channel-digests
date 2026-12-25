# Channel Digests testing strategy

Required tests:

- Configuration: unknown prefixed settings fail naming only the key and safe reason, and the API reaches truthful readiness with valid storage/service-auth settings and no provider material.
- Subscriptions: redelivered enable/disable commands converge on one subscription, another owner cannot observe or disable it, and the 20-active-per-owner limit is enforced.
- Session and provider policy: a missing or unreadable session key keeps the worker unready with zero fake-provider calls, and an invite or message-link locator is rejected before any provider call. A session that a fake provider revokes stops the calls and notifies each owner once, also over a restart, and a network failure recovers without a notification.
- Notices about scheduled digests: a ready digest is announced once with its link, a period without posts and an on-demand run are silent, each reason of a failure is told once until a scheduled run ends well, also with a second worker, digests that were missed bring one message with the newest, and a spending limit is left to Knowledge.
- Sign-in: a right code, a wrong code, a two-step password, a flood wait and an interrupted run against a double of Telegram; the loader of the worker reads the written files, a failure leaves the old files, and a terminal does not show a secret answer. No test signs in for real.
- Acquisition: duplicate observations converge, an edited post appends another immutable content-digest revision, a bounded flood-wait survives a worker restart without an early retry, and deleted/unavailable/partial-channel outcomes checkpoint durably.
- Runs and manifests: a redelivered scheduled occurrence reuses the same run, window, and manifest identity; canonical manifest bytes and SHA-256 stay identical when the same revisions arrive in another order; on-demand and scheduled window bounds match the documented rules.
- API and command intake: a foreign manifest or result read returns the same absence as a nonexistent one, and a duplicate subscription or run command produces one domain effect and one replayable outcome.
- Knowledge exchange and schedule execution: a non-empty manifest yields exactly one typed recap request, a worker restart before publish acknowledgement republishes the same request identity without a new manifest, a foreign or out-of-order completion leaves the run unsettled, and a redelivered deployment occurrence still produces exactly one run per active owner.
- Result projection: a completed or partial result is returned only when the Knowledge analysis identity and result digest match durable linkage; a failed result stays local and never contacts Knowledge; a missing or foreign result is indistinguishable; an unavailable, malformed, oversized, unauthorized, or digest-inconsistent Knowledge response fails closed with a content-free `502`/`503` and no recap bytes.
- Reads of the web page: the sources of a recap stay after the retention sweep removed the post bodies and the manifest text, a cursor reaches every item exactly once also when all have one creation time, and the state of a channel follows the answers of Telegram but not its failures.
- Retention, telemetry, and shutdown: a synthetic post carrying a unique marker never reaches ordinary telemetry or outbox payloads, and a shutdown mid-acquisition leaves a valid checkpoint that resumes without duplicate revision effects.

Fixtures use synthetic MTProto session material, a fake public-channel provider, and a fake Knowledge result-reader server; no test uses a real Telegram credential, a live provider session, or a real user/chat identifier.

## The gate

`.github/workflows/ci.yml` is the command-list source of truth; there is no separate gate script. A separate `deny` job runs `cargo deny --locked check` on its own, so a new RustSec advisory cannot hide a clippy or test failure behind it. The `gate` job runs, against a disposable PostgreSQL 17 service and a disposable JetStream container it starts, with `CHANNEL_DIGEST_TEST_DATABASE_URL` and `CHANNEL_DIGEST_TEST_NATS_URL` set:

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
cargo test --workspace --all-features --locked -- --test-threads=1
cargo build --workspace --all-targets --all-features --locked
cargo doc --workspace --all-features --no-deps --locked
cargo build --workspace --release --locked --jobs 2
```

It then enforces the 850-line Rust source ceiling, audits that no source or credential material reaches the outbox, and runs `git diff --check`. Locally, prefix each compiler-backed command with `build-gate --`, matching `DEVELOPMENT.md`.

## Test-first

`AGENTS.md` carries the rule: work on one behaviour at a time, add a failing test, then make it pass.

The loop:

1. Write the test that states the behaviour. Run it. Confirm it fails, and read the failure — a test that fails because it does not compile has proved nothing about the behaviour.
2. Write the smallest change that makes it pass. Run it again.
3. Refactor only once it is green, adding no test and changing no behaviour.

One check stands behind this, and it cannot see the order: a step in `ratatoskr-workspace/.github/workflows/fleet.yml` fails when this repository holds a manifest and a `ci.yml` that never runs a test.

`ratatoskr-workspace/docs/QUALITY_GATES.md` records why the order itself is not checkable, rather than leaving the gap to be discovered.
