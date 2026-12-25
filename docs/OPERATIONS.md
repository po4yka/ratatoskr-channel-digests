# Channel Digest Operations

## Authority and evidence boundary

The API serves only loopback service-authenticated, owner-scoped projections. The worker is the only
process that can read the separately mounted session ciphertext and 32-byte key. Local fake-provider
tests prove bounds and recovery logic; they do not prove live Telegram authorization, channel
visibility, production NATS topology, or deployment acceptance.

## PostgreSQL

The service shares Ratatoskr's one database, `ratatoskr`, and connects to it as its own role `ratatoskr_channel_digests` on port 5432, as both shipped examples spell it. `deploy/postgres/role.sql` creates that role without a password and without superuser, database, role, replication or row-security bypass privileges, grants it `connect` and `create` on the database, and revokes the `public` schema from it; the service creates and owns its own `channel_digests` schema from `schema.sql` at start. The order is: Platform's `01-database-and-roles.sql`, the first Edge start and `02-grants.sql`, then this file as an administrator (`psql -f deploy/postgres/role.sql`), then `\password ratatoskr_channel_digests`, then the first start of the API and the worker. The same password goes into `RATATOSKR__DATABASE__URL` of both configuration files.

Start the services in this order: Edge, Knowledge, then this service. `RATATOSKR__AUTH__SERVICE_SECRET` must carry the same value as Edge's `RATATOSKR__CHANNEL_DIGESTS__SERVICE_SECRET` and Knowledge's `RATATOSKR__CHANNEL_RECAP__DIGEST_SOURCE_SERVICE_SECRET`; a renamed key on one side leaves a flow silently refused.

## Knowledge result-reader authority

Only the API role receives these settings:

- `RATATOSKR__KNOWLEDGE__BASE_URL` — numeric loopback HTTP origin with a nonzero port and no path. It
  is Knowledge's domain API listener, `http://127.0.0.1:8091`, which serves
  `/internal/channel-digest-results/*`; Knowledge's operator listener on 9081 does not;
- `RATATOSKR__KNOWLEDGE__RESULT_READER_SERVICE_SECRET` — dedicated non-empty secret, at most 4096
  bytes;
- `RATATOSKR__KNOWLEDGE__CONNECT_TIMEOUT_MS` — `1..10000`;
- `RATATOSKR__KNOWLEDGE__REQUEST_TIMEOUT_MS` — `1..30000` and not shorter than connect timeout;
- `RATATOSKR__KNOWLEDGE__MAX_RESPONSE_BYTES` — `1..65536`.

The worker rejects every one of these keys. `check-config` validates their shape without binding a
listener or contacting Knowledge, and diagnostics redact the secret. The API builds one pooled
client, disables proxies and redirects, and performs one bounded request with no handler retry.

Rotate the dedicated secret in this order: configure Knowledge to accept the new value, stage the
new API secret, run API `check-config`, restart only the API, then probe direct Knowledge scope. Use
an explicit nonexistent UUID; `404` proves the new credential reached the owner-scoped reader while
the same request without authorization must return `401`:

```sh
test -n "${CHANNEL_DIGEST_KNOWLEDGE_RESULT_READER_SECRET:?set rotated reader secret}"
test -n "${RATATOSKR__KNOWLEDGE__BASE_URL:?set validated Knowledge loopback origin}"
curl --silent --output /dev/null --write-out '%{http_code}\n' --max-time 2 \
  --header "Authorization: Bearer ${CHANNEL_DIGEST_KNOWLEDGE_RESULT_READER_SECRET}" \
  "${RATATOSKR__KNOWLEDGE__BASE_URL}/internal/channel-digest-results/00000000-0000-0000-0000-000000000000"
curl --silent --output /dev/null --write-out '%{http_code}\n' --max-time 2 \
  "${RATATOSKR__KNOWLEDGE__BASE_URL}/internal/channel-digest-results/00000000-0000-0000-0000-000000000000"
```

Do not use a real analysis UUID for this probe and do not pass the secret with shell tracing enabled.
Remove the old Knowledge credential only after an authorized Channel Digests result read succeeds.

## Logging

Both processes install a log subscriber first thing after the configuration loads, so the warnings described in this guide reach the operator. Events go to standard output, which the shipped units append to `/mnt/nvme/ratatoskr/logs/channel-digests-api.log` and `channel-digests-worker.log`. Both roles accept, and `check-config` validates:

- `RATATOSKR__TELEMETRY__LOG_FORMAT` - `json` (the default, one JSON object per line) or `pretty`;
- `RATATOSKR__TELEMETRY__LOG_FILTER` - a `tracing_subscriber::EnvFilter` directive string, default `info,hyper=warn,h2=warn,sqlx=warn`. A value that does not parse is refused at load with the key named and the value not echoed.

Events carry safe classes and counts only (`provider_unavailable`, `provider_reauth_required`, `deadline_exceeded`, `run_execution_unavailable`, `schedule_owner_absent`); no post body, channel name, token or session byte is a field. A worker that cannot reach Telegram logs, once a second, a WARN event with `"class":"provider_unavailable"`, and recovers by itself. A worker whose session Telegram refuses logs one ERROR event with `"class":"provider_reauth_required"` and stops calling Telegram, see [Session provisioning and reauthorization](#session-provisioning-and-reauthorization). Filter on the `class` field rather than the text. The relay, the consumers and the supervisor of `ratatoskr-service-runtime` log without a `class`; their events name the `task` or the `durable` and the `error`.

## Bus credential

The broker authenticates this service by nkey. Generate the CHANNEL_DIGESTS seed as
`ratatoskr-platform/deploy/nats/README.md` describes, install it as the file
`/etc/ratatoskr/channel-digests.nkey` owned by the worker user with mode `0600`, and point the
worker at it with `RATATOSKR__BUS__NKEY_SEED_PATH` (absolute path, worker role only; the API role
rejects the key). The seed is read when the worker connects and is never logged. Leave the key unset
only for an unauthenticated local development broker.

The worker connection uses the inbox prefix `_INBOX_channel_digests`, and the ACL lets this identity subscribe to exactly `_INBOX_channel_digests.>` and nothing else (XR-021 R3-01). JetStream replies and fetched messages therefore never travel on the shared `_INBOX` namespace where another service could read them. A worker built before this change cannot complete JetStream requests under the narrowed ACL: reload NATS and deploy the services of one snapshot together.

Start order on a fresh broker: reload NATS with the ACL, start Edge so it provisions the fixed
durables, then start the worker; the worker verifies each durable and stays unready until all five
match.

## Daily schedule registration

At start the worker queues one `platform.schedule.registration_requested.v1` command for its
`daily-digest` schedule. The settings are worker-only and strict:

- `RATATOSKR__SCHEDULE__OWNER_USER_ID` - canonical lowercase UUID of the Platform user that owns the
  schedule. Without it nothing is registered and the worker logs the safe class
  `schedule_owner_absent`. This user MUST exist in `identity.users`: Platform has no system
  principal, so a registration for an unknown user is rejected;
- `RATATOSKR__SCHEDULE__CRON` - five-field UTC cron expression, default `0 6 * * *`;
- `RATATOSKR__SCHEDULE__ENABLED` - `true` or `false`, default `true` once an owner is set;
- `RATATOSKR__SCHEDULE__OUTPUT_LANGUAGE` - `ru` or `en`, default `ru`: the recap language of every
  run an occurrence creates. It does not change the registration sent to Platform.

The bot tells an owner when a scheduled digest is ready and, once for each reason, why none came; the
[specification](specs/channel-digest-service.md#notices-about-scheduled-digests) lists the cases. Set
`RATATOSKR__NOTIFICATIONS__WEB_BASE_URL` of the worker to the public `https` address of the web client,
so that the message links to the digest. Without it the message names the place only.
`select owner_id,reason,announced_at from channel_digests.announced_failures` shows which failures the
owners know. Deleting a row makes the next failure of that kind a new message.

Setting the cron, enabled or language key without an owner is a configuration error. The worker
compares the configuration with the last registration in the outbox: an unchanged one queues nothing, a
changed one registers again, and so does the return to an earlier one. The outbox keeps a published
message for 7 days, so a later start registers the same again. Platform upserts on
`(service_name, name)`, so that changes nothing, and the producer must be an allowlisted registrar
(`ALLOWED_REGISTRARS` includes `ratatoskr-channel-digests`).

## Incomplete acquisition

The worker acquires every subscribed channel of a run, newest page first, and stops a channel's walk after the page that holds a post published before the window start (a post exactly at the window start is inside the window). A channel that was unavailable or does not exist, or that stopped part way through its pages (a provider failure after the first page, or the page limit of 20 pages reached while the pages still reach into the window), makes the acquisition incomplete and sets `digest_runs.acquisition_incomplete`. A channel whose walk reached the window start is complete however deep its older history is, so a quiet channel with no post in the window completes as an empty success and a busy one is not marked partial. An incomplete acquisition is never reported as an empty or complete window:

- with no selected source, when the only channels that were not read have no public channel at Telegram, the run fails with `channels_not_found` and the report `channel_digest.channels_not_found`, which is not retryable. The owner has to correct the names: `read_state` of the subscriptions shows them;
- otherwise with no selected source the run fails with `provider_unavailable` and the retryable report `channel_digest.provider_unavailable`; there is no `succeeded` report with stage `no_sources`;
- with selected sources the run proceeds, the recap request is the same, and the Knowledge completion settles the result as `partial`. An on-demand run reports `partially_succeeded` with the warning `channel_digest.acquisition_incomplete`, in addition to `channel_digest.context_omitted` when sources were also omitted. A scheduled run reports nothing and settles `partial`.

A window that holds more posts than one digest takes sets the same flag. The digest keeps the newest `RATATOSKR__LIMITS__SOURCE_COUNT` posts (`1..=100`, default 100), never the oldest, and the worker logs a WARN with the class `digest_source_count_exceeded` and the `selected` and `eligible` counts, no content. The warning on the operation is the same `channel_digest.acquisition_incomplete`; its message names both causes, so read the worker log to tell a truncated window from an unread channel.

Find the affected runs with `select run_id,state from channel_digests.digest_runs where acquisition_incomplete`.

A post that is only partly in the digest does not set the flag: its source in the manifest has `content_truncated`, and the recap covers its beginning. The worker logs a WARN with the class `digest_posts_truncated` and the `truncated` and `sources` counts. Find the runs with `select run_id,truncated_count from channel_digests.digest_manifests where truncated_count > 0`, and the posts that Telegram gave only in part, or that are longer than 16384 bytes, with `select channel_id,provider_message_id from channel_digests.post_revisions where truncated`.

Deploy a Knowledge that reads `content_truncated` before a worker that writes it. An older Knowledge refuses a manifest with the mark.

## Deleted posts

A post deleted upstream is withdrawn the next time a run reads a page that proves it is gone: every stored, non-deleted revision of a message that lies in the page's id range and is not on the page gets `deleted_at`, a null body and `minimized_at`, and later digests skip it. A walk that stops at the page limit or at a provider failure withdraws only inside the pages it read, and a post without text counts as present. A recap that Knowledge already stored is not withdrawn; only later digests change. A withdrawal also minimizes every manifest that holds a withdrawn message, whatever the state of its run: the whole manifest text is dropped (it is one hashed document, so one post cannot be cut out of it), and a later request for that manifest gets `410 Gone`. A recap request whose manifest is withdrawn before Knowledge fetches it ends as `manifest_unavailable` on the Knowledge side and is retryable as a new run. Find withdrawn messages with `select distinct channel_id,provider_message_id from channel_digests.post_revisions where deleted_at is not null`.

## Body retention

The worker minimizes stored post bodies on its own task, so it keeps working while the Telegram provider or the bus is down. `RATATOSKR__RETENTION__BODY_DAYS` (`8..=3650`, default 30, above the seven day window bound) sets the age after which a body is nulled, and `RATATOSKR__RETENTION__SWEEP_INTERVAL_SECONDS` (`60..=86400`, default 3600) sets the timer. Both keys are worker-only. A pass minimizes at most 5000 rows, oldest first, so a backlog drains over several ticks. The digest, publication time and revision identity stay. Manifests follow the same cutoff: after the body pass, the sweep nulls `digest_manifests.canonical_text` and sets `minimized_at` for manifests of a settled run (`completed`, `partial` or `failed`) whose run `window_start` is older than the cutoff, oldest window first, at most 5000 per pass. The key is the run window, not the manifest's creation time, so a manifest never keeps a body longer than the revisions it was built from, and a run that still waits for its recap keeps its text. No new key is involved. The digest, counts, owner, run, creation time and the result linkage stay. The worker logs only the counts (`bodies` and `manifests`). The counters `channel_digests_bodies_minimized_total` and `channel_digests_manifests_minimized_total` (which also counts the manifests a withdrawal minimized) are served in the Prometheus text format on `http://127.0.0.1:9470/metrics`. Find minimized manifests with `select manifest_id, run_id from channel_digests.digest_manifests where minimized_at is not null`. A minimized manifest is not recoverable; the caller sees `410`.

## Run deadline

`RATATOSKR__LIMITS__RUN_DEADLINE_SECONDS` (`60..=86400`, default 1800) bounds how long a run may stay
in `accepted`, `acquiring` or `waiting_recap` after its last update. The worker's reaper checks every
30 seconds on its own task, so it keeps working while the Telegram provider or the bus is down and it
never changes readiness. An overdue run becomes `failed` with `deadline_exceeded` and its Platform
operation is reported `failed` with the retryable code `channel_digest.run_deadline_exceeded`; the
worker logs only the count and the class. A recap that arrives later is ignored. An accepted on-demand run is reported `queued` (stage `awaiting_acquisition`) and becomes `running` (stage `acquiring`) only when the executor starts it, which needs the Telegram provider connected; while the provider is down the operation stays `queued` until this deadline fails it. Raise the deadline
rather than the Knowledge retry budget if recaps legitimately take longer.

## Rejected commands

A run or subscription command that fails validation but names its operation and owner is reported as
a failed operation with `channel_digest.command_invalid` and acknowledged, so Platform shows the
failure instead of waiting for its own stale reaper. Inspect them with
`select subject,message_id,consumed_at from channel_digests.inbox where outcome = 'rejected'`; the reason is
the error code of the `failed` report with the causation `command:<message_id>`. The inbox keeps a row
for 8 days.
A command that cannot be attributed is terminated and appears only as a bus redelivery counter.

## Release artifact

CI publishes the two binaries for `linux/arm64` for each commit on `main`, after the gate and the arm64 smoke test
passed on it: `ghcr.io/po4yka/ratatoskr-channel-digests:sha-<full commit SHA>`. The artifact holds
`ratatoskr-channel-digests-api`, `ratatoskr-channel-digests-worker`, `SHA256SUMS` and an SPDX SBOM. The rules are in
[release-artifacts](https://github.com/po4yka/ratatoskr-workspace/blob/main/docs/specs/release-artifacts.md), and the
playbook of the workspace installs only such an artifact. To check one by hand:

```sh
commit=<full commit SHA>
image=ghcr.io/po4yka/ratatoskr-channel-digests
digest=$(oras resolve "$image:sha-$commit")
gh attestation verify "oci://$image@$digest" --repo po4yka/ratatoskr-channel-digests \
  --source-digest "$commit" \
  --signer-workflow po4yka/ratatoskr-workspace/.github/workflows/reusable-release-artifact.yml
oras pull "$image@$digest" --output channel-digests-artifact
(cd channel-digests-artifact && sha256sum --check SHA256SUMS)
```

## Units

`deploy/systemd/` has one unit for each role, and `deploy/sysusers.d/` the user that it runs as. Install the
units in `/etc/systemd/system`, the users in `/usr/lib/sysusers.d` and the binaries in `/usr/local/bin`, then
run `systemd-sysusers` and `systemctl daemon-reload`. Both units are part of `ratatoskr.target`, which Platform
owns, and run `check-config` before each start.

| Role | User | Files that must exist |
| --- | --- | --- |
| `ratatoskr-channel-digests-api` | `ratatoskr-channel-digests-api` | `/etc/ratatoskr/channel-digests-api.conf` |
| `ratatoskr-channel-digests-worker` | `ratatoskr-channel-digests` | `/etc/ratatoskr/channel-digests-worker.conf`, `/etc/ratatoskr/channel-digests.nkey`, and in `/var/lib/ratatoskr-channel-digests` `session.enc` and `session.key` |

The worker's user is shorter than the name of its unit, because `systemd-sysusers` refuses a name of more than
31 characters. It must be able to read the nkey seed. The `login` command of the worker makes
the two session files; see [below](#session-provisioning-and-reauthorization). No live host has started these
units yet.

Without the nkey seed or a session file the worker's unit does not start: systemd refuses the missing path
(`status=226/NAMESPACE`) and tries again every 10 seconds. The API does not need the session, so it runs and
answers reads. Commands for the worker wait in their durables. Do not enable the worker's unit before the
session files exist.

## Shipped examples

`deploy/systemd/api.conf.example` and `deploy/systemd/worker.conf.example` list every key a flow
needs, with `CHANGE-ME` for each secret. `tests/deployment_profile.rs` loads both through the real
configuration loader, so they cannot drift from the keys this service accepts. Copy them to
`/etc/ratatoskr/channel-digests-api.conf` and `/etc/ratatoskr/channel-digests-worker.conf` and replace
the placeholders; the schedule owner in the worker file must be a user that exists in
`identity.users`.

## Session provisioning and reauthorization

The owner of the Telegram account signs in on the host, with one command. It needs the worker's
configuration with the real `API_ID` and `API_HASH`, the worker's user and the binary, but no session
file, no database and no bus:

```sh
sudo systemd-run --pty --wait --collect --uid=ratatoskr-channel-digests \
  -p EnvironmentFile=/etc/ratatoskr/channel-digests-worker.conf \
  -p StateDirectory=ratatoskr-channel-digests -p StateDirectoryMode=0700 \
  /usr/local/bin/ratatoskr-channel-digests-worker login
```

systemd creates `/var/lib/ratatoskr-channel-digests` for the worker's user, so nothing runs as root.
The command asks for the phone number, for the code that Telegram sends and, when the account has
one, for the two-step password. The terminal does not show the code and the password. Then the
command writes `session.enc` and the new key `session.key` into that folder, both with mode `0600`.
Start the worker, or restart it, because it reads the files only at its start:

```sh
sudo systemctl restart ratatoskr-channel-digests-worker
```

Two facts for the owner of the account:

- The sign-in shows up as a new device in the Telegram settings under "Devices". Ending that device
  ends the session of the worker. After a repeated sign-in the old device stays in the list; end it
  there by hand.
- Telegram ends a session that two processes use at the same time. Never copy the two files to
  another machine and never put them into a backup: sign in again instead.

A failed or interrupted command leaves the old files as they were, and says why. After a power loss
in the moment of the replacement the worker can refuse the files; sign in again then. Do not repeat
the command quickly, because Telegram answers with a waiting time that grows.

When Telegram refuses the session, the worker logs `provider_reauth_required`, its `/ready` answers
`503` with the line `provider: reauth_required`, and each owner with an active subscription gets one
notification, also one who subscribes later, at their first failed scheduled run. The worker does not
try the session again and reads the files only at its start. First
find out why the session ended: the account owner can end it in the Telegram settings, and Telegram
ends a session that two processes used at the same time. Then sign in again as above and restart the
worker. Never paste a key, session, phone code, or raw provider error into logs or tickets.

## Recovery and inspection

A stuck run is failed by the deadline reaper; read-only inspection of runs and replay state:

```sh
psql "$CHANNEL_DIGEST_DATABASE_URL" -v ON_ERROR_STOP=1 -c \
  "select run_id,state,updated_at,safe_failure_class from channel_digests.digest_runs where state not in ('completed','partial','failed') order by updated_at limit 100"
psql "$CHANNEL_DIGEST_DATABASE_URL" -v ON_ERROR_STOP=1 -c \
  "select consumer,subject,semantic_key,outcome,consumed_at from channel_digests.inbox where outcome <> 'applied' order by consumed_at limit 100"
psql "$CHANNEL_DIGEST_DATABASE_URL" -v ON_ERROR_STOP=1 -c \
  "select subject,message_id,attempt_count,next_attempt_at,last_error,undeliverable_at from channel_digests.outbox where published_at is null order by position limit 100"
psql "$CHANNEL_DIGEST_DATABASE_URL" -v ON_ERROR_STOP=1 -c \
  "select resource_kind,resource_id,expires_at,checkpoint from channel_digests.leases order by expires_at limit 100"
```

Restarting after a page boundary reuses immutable revision keys, the persisted cursor, the run
natural key, and the message ids of the outbox. Do not delete inbox/outbox/run rows to force progress.
Disable the Platform-owned schedule first if repeated occurrences would amplify an outage.

## Health and shutdown

The API domain listener answers `GET /ready` behind the service bearer alone (`200` when the database
answers, `503` otherwise); this is the probe Platform and Knowledge use. The API operator listener is
`127.0.0.1:9469`; worker is `127.0.0.1:9470`. `/live` reports process
liveness and `/ready` reports dependency readiness; both send `Cache-Control: no-store`. A `503` of the
operator listener names each reason as a line `<component>: <reason>`, for example `bus: disconnected`,
`provider: reauth_required`, `outbox: publish_failed` or a durable with `restarting`; the
[spec](specs/channel-digest-service.md#processes) lists all of them. A durable that stays at `restarting` is
absent or differs from its specification, and the log names it. A value of
`channel_digests_outbox_undeliverable` above zero on `/metrics` is lost work: find the row with the outbox
query above. `SIGTERM` immediately removes readiness and drains listeners within the configured bound.

Dry-run service and schedule actions before writes:

```sh
systemctl show ratatoskr-channel-digests-api ratatoskr-channel-digests-worker \
  -p FragmentPath -p User -p Group -p ActiveState -p SubState
curl --fail --max-time 2 http://127.0.0.1:9469/live
curl --fail --max-time 2 http://127.0.0.1:9470/live
```

The Platform runbook owns the actual schedule disable write. During an outage, first inspect its
registered digest schedule and pending occurrence count, then disable it through that documented
Platform command before stopping either digest role. Re-enable only after both digest `/ready`
endpoints and Knowledge compatibility are healthy.

## Result-reader rollout and rollback

Roll out Knowledge first, recreate the development Channel Digests schema from `schema.sql`, then
deploy Channel Digests API with the five reader settings. Do not give them to the worker. Exercise
completed, partial, failed, foreign, missing, and unavailable result reads before enabling the
Platform consumer; deploy Platform last.

Roll back in reverse: disable or roll back Platform consumption, roll back Channel Digests API, and
only then remove or rotate away the Knowledge reader. A transient Knowledge failure is request-local:
the result route returns an empty `503`, while unrelated API `/ready` remains healthy. Invalid or
integrity-inconsistent upstream data returns an empty `502`. There is no recap cleanup or conversion
step because Channel Digests never stores recap narrative and development databases are recreated
from the one current schema.
