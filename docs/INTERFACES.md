# Interfaces

## Loopback HTTP

The API binds only to `127.0.0.1:8098`. Every `/v1` request requires
`Authorization: Bearer <service secret>` and `X-Ratatoskr-Owner-Id: <bare internal user UUID>`; a
missing or wrong bearer, or an owner header that is not a canonical lowercase UUID, returns `401`.
Foreign and missing resources both return `404`; responses use `Cache-Control: no-store`. The header
names and the manifest path are constants of `ratatoskr_channel_digest_contracts` (XR-021
CONTRACTS.md S08), and the subscription and result bodies are its view types.

Routes are:

- `GET /ready` requires the bearer only, with no owner header, and answers `200` while the database
  answers `select 1` and `503` otherwise. It sits outside `/v1` and is how Platform and Knowledge
  probe this service. `/live` stays `404` on this listener; liveness is on the operator plane;
- `GET /v1/subscriptions?page_size=<1..100>&cursor=<next_cursor>` (default 50 items), newest first by
  first activation, with `read_state` and `read_state_at`, see the
  [spec](specs/channel-digest-service.md#state-of-the-channel);
- `GET /v1/results?page_size=<1..100>&cursor=<next_cursor>` (default 50 items), newest first, as
  content-free summaries (`result_id`, `run_id`, `outcome`, `safe_failure_class`, `created_at`,
  `window`, `output_language`, `trigger`);
- `GET /v1/results/{result_id}`;
- `GET /v1/manifests/{manifest_id}`.

Both lists clamp `page_size` to the configured `RATATOSKR__LIMITS__PAGE_SIZE` (default 100): a valid
request above the ceiling, and the default of 50 under a lower ceiling, return a page of at most the
ceiling instead of a `400`. Zero, a value above 100 and a non-number remain `400`.

A list with more items behind it has `next_cursor`, which the next request sends back as `cursor`. It
is absent on the last page. A cursor that names no item of the caller is a `400` with an empty body.

`GET /v1/manifests/{manifest_id}` also requires the claims `X-Ratatoskr-Digest-Run-Id` (bare run
UUID) and `X-Ratatoskr-Manifest-Digest` (64 lowercase hex). It answers `200` with
`Content-Type: application/json` and a body that is exactly the stored canonical manifest text,
never re-serialized, so the SHA-256 of the body is the digest header. It answers `404` with an empty
body for an absent manifest, another owner's manifest, a missing or malformed claim, a run id that is
not the manifest's run, and a digest that is not the stored one; these `404` cases are
indistinguishable. It answers `410 Gone` with an empty body, and no `Content-Type`, when the owner,
run and digest claims all match a manifest whose text was minimized by retention or a withdrawal
(see [OPERATIONS.md](OPERATIONS.md)); a minimized manifest never comes back, and because the claims
gate the row, a caller that does not prove all three still gets the `404`. A database failure is
`503`. The statuses are service behaviour; the path and the three header names are contract
constants.

For a completed or partial result, `GET /v1/results/{result_id}` returns the local linkage and the
Knowledge-owned recap only after the upstream analysis UUID and SHA-256 match the stored completion
fact:

```json
{
  "result_id": "<uuid>",
  "run_id": "<uuid>",
  "outcome": "completed",
  "recap_id": "<knowledge-analysis-uuid>",
  "citation_count": 2,
  "result_digest": { "algorithm": "sha256", "hex": "<64 lowercase hex>" },
  "recap": {
    "contract_version": "channel_digest_recap.v1",
    "prompt_version": "channel_digest_recap_prompt.v1",
    "context_version": "channel_digest_recap_context.v1",
    "output_language": "ru",
    "manifest_digest": { "algorithm": "sha256", "hex": "<64 lowercase hex>" },
    "headline": "...",
    "overview": "...",
    "topics": [
      { "label": "...", "summary": "...", "citations": ["channel-post-revision:<uuid>"] }
    ],
    "notable_items": [
      { "title": "...", "summary": "...", "citations": ["channel-post-revision:<uuid>"] }
    ],
    "coverage": {
      "selected_count": 2, "included_count": 2, "omitted_count": 0, "channel_count": 1
    },
    "warnings": ["limited_evidence"]
  },
  "sources": [
    {
      "citation": "channel-post-revision:<uuid>",
      "channel_username": "example_channel",
      "published_at": "2026-08-20T12:00:00Z",
      "public_link": "https://t.me/example_channel/5"
    }
  ],
  "created_at": "2026-08-21T10:01:00Z",
  "window": { "start_at": "2026-08-20T10:00:00Z", "end_at": "2026-08-21T10:00:00Z" },
  "output_language": "ru",
  "trigger": "on_demand"
}
```

Knowledge owns the recap, and its members are those that Knowledge stores. `sources` comes from the
revisions stored here and has no text of a post. A citation without a stored revision has no entry in
it. `citation_count` counts the posts in the context of Knowledge, not the citations. A failed result is
local and minimized to `result_id`, `run_id`, `outcome`, `safe_failure_class`, `created_at`, `window`,
`output_language` and `trigger`; it does not contact Knowledge. Missing or
foreign local results return `404` before any dependency request. Knowledge transport failures,
timeouts, and `5xx` return content-free `503`; `401`, `403`, `404`, redirects, oversized or malformed
JSON, unknown envelope fields, and identity/digest mismatch return content-free `502`. No result
response is cacheable.

The API calls exactly
`GET /internal/channel-digest-results/{analysis_id}` at the configured numeric loopback HTTP origin,
with its dedicated bearer secret. It follows no redirects, performs no automatic retry, and accepts
at most 65,536 response bytes within the configured connect and request deadlines.

The HTTP client is built without TLS on purpose: it is the only HTTP client, it talks plain HTTP to
a loopback service, and `src/config.rs` refuses any other address. A future non-loopback HTTP client
must add TLS with compiled-in roots.

Platform publishes subscription and run mutations through Contracts instead of bypassing the
durable command path. Knowledge retrieves an owner-bound immutable manifest through the same
service-authenticated boundary.

## JetStream

The worker opens but never creates these fleet-owned pull consumers:

| Stream | Durable | Exact filter |
| --- | --- | --- |
| `ratatoskr_commands` | `ratatoskr_channel_digest_subscriptions` | `cmd.channel_digest.subscription.set_requested.v1` |
| `ratatoskr_commands` | `ratatoskr_channel_digest_runs` | `cmd.channel_digest.run.requested.v1` |
| `ratatoskr_commands` | `ratatoskr_channel_digest_schedule_occurrences` | `cmd.channel_digest.schedule.occurrence_requested.v1` |
| `ratatoskr_events` | `ratatoskr_channel_digest_recap_completed` | `evt.knowledge.channel_digest_recap.completed.v1` |
| `ratatoskr_events` | `ratatoskr_channel_digest_recap_failed` | `evt.knowledge.channel_digest_recap.failed.v1` |

All are durable pull consumers with explicit acknowledgements, a 30 second acknowledgement wait and
deliver-all replay; the worker verifies filter, acknowledgement policy, wait and the absence of a delivery
limit before it reads a durable, and stays unready on any difference. Each durable gives one message at a time. The worker authenticates with the nkey seed file named by
`RATATOSKR__BUS__NKEY_SEED_PATH` (`/etc/ratatoskr/channel-digests.nkey`) when the broker requires
one; `deploy/nats/identity.conf` is this identity's stanza of the deployed ACL.

From its transactional outbox the worker publishes, as contract envelopes with `Nats-Msg-Id` equal to
the durable outbox identity:

- `cmd.knowledge.channel_digest_recap.requested.v1`, a `CommandEnvelope` correlated to the
  operation;
- `evt.platform.operation.reported.v1`, an `EventEnvelope` carrying an `OperationReported` with
  correlation `operation:<uuid>` and tenant `user:<owner>`;
- `evt.platform.notification.raised.v1`, an `EventEnvelope` carrying a `NotificationRaised` of the
  class `analysis_ready` or `operation_failed` with aggregate `notification:<uuid>`, correlation
  `event:<event id>` and tenant `user:<owner>`, without `operation_ref` and `analysis_ref`. It is raised
  once when Telegram refuses the session, when a scheduled digest is ready, and once for each new reason
  why a scheduled run fails;
- `cmd.platform.schedule.registration_requested.v1`, the one command that registers this service's
  `daily-digest` schedule with Platform. Its producer equals `payload.service_name`.

A publish the broker does not acknowledge leaves the row unpublished, counts the attempt and backs
the row off, so one refused row does not starve the others. A refused publish and a denied one look
the same to the client: check the NATS server log for a `Publish Violation`.

Bus payloads contain references, counts, and safe classes, never post or session bodies.

### Operation reports

Every report is a validated `OperationReported`, queued in the transaction that changes the state it
reports, once per operation and status: the message id is derived from both.

| Point | Status | Stage | Notes |
| --- | --- | --- | --- |
| subscription applied | `succeeded` | `applied` | |
| command rejected as invalid | `failed` | `rejected` | `channel_digest.command_invalid`, not retryable; see below |
| run past its deadline | `failed` | `deadline` | `channel_digest.run_deadline_exceeded`, retryable, same transaction as the run's `failed` state |
| 21st active subscription | `failed` | `rejected` | `channel_digest.subscription_limit_reached`, not retryable; the inbox row is `rejected` and the message is acknowledged |
| on-demand run accepted | `queued` | `awaiting_acquisition` | nothing acquires yet; with the provider down the operation stays queued until the deadline reaper fails it |
| acquisition started | `running` | `acquiring` | queued in the transaction that moves the run from `accepted` to `acquiring`, once |
| run selects no source and acquisition was complete | `succeeded` | `no_sources` | no results, same transaction as the run's `completed` state |
| Knowledge completion | `succeeded` or `partially_succeeded` | `completed` | one `channel_digest.result` reference; omitted sources add the warning `channel_digest.context_omitted` and an incomplete acquisition adds `channel_digest.acquisition_incomplete`, either one making the status `partially_succeeded` |
| Knowledge failure | `failed` | `recap` | `channel_digest.recap.<safe_failure_class>`, retryable for `provider_unavailable`, `provider_timeout`, `manifest_unavailable` |
| no source, and the only channels that were not read have no public channel at Telegram | `failed` | `acquiring` | `channel_digest.channels_not_found`, not retryable, same transaction as the run's `failed` state |
| no source, and a channel was not read, or only in part, for another reason | `failed` | `acquiring` | `channel_digest.provider_unavailable`, retryable, same transaction as the run's `failed` state |
| manifest bound or validity | `failed` | `manifest` | `channel_digest.manifest_invalid`, not retryable, same transaction as the run's `failed` state |
| schedule occurrence fanned out | `succeeded` | `fanned_out` | on the occurrence operation, which the fanned-out runs reuse for correlation |

A run or subscription command that fails validation or an invariant is reported as `failed` and
acknowledged when it is attributable: its envelope tenant is a user, its payload names an
`operation_id`, and its payload `owner` equals that tenant. The inbox row is stored as `rejected`,
even when the payload does not decode into the typed command (for
example a window longer than the contract allows). A command that cannot be attributed, or whose
producer or command type is wrong, is terminated without a report.

A run in `accepted`, `acquiring` or `waiting_recap` whose last update is older than
`RATATOSKR__LIMITS__RUN_DEADLINE_SECONDS` (default 1800, `60..=86400`) is failed by the worker's
reaper, which runs every 30 seconds independently of the provider connection. The run gets the safe
class `deadline_exceeded`. An on-demand run also queues the one `failed` report above; the message
id keeps an already queued report from being duplicated. A scheduled run fails
without a report. A Knowledge completion or failure that arrives for such a run changes no state and
queues no report.

Scheduled digest runs are owned by no Platform operation and report nothing; the
[notices](specs/channel-digest-service.md#notices-about-scheduled-digests) tell their owner how they end. A schedule occurrence
takes its operation from the envelope `correlation_id` and its owner from the envelope `tenant_id`;
an occurrence missing either is terminated.

## Operator plane

Both roles expose `GET /live` and `GET /ready`. Worker readiness requires the exact JetStream
topology, a working outbox relay and an authorized provider session; the API requires its database at the
start and its listeners. A drain turns readiness off before work is joined. A `503` names each reason as a
line `<component>: <reason>`; the [spec](specs/channel-digest-service.md#processes) lists the components. The
worker operator plane also serves `GET /metrics` in the Prometheus text format: the counters
`channel_digests_bodies_minimized_total` and `channel_digests_manifests_minimized_total`, and the gauge
`channel_digests_outbox_undeliverable`, which is absent until the first read of the outbox.
