# Data Model

`schema.sql` is the only current schema definition; this development repository has no migrations.

The API and the worker both apply the whole file at every start, in one transaction under one advisory lock, so two
processes that start together do not collide and a failure leaves the database as it was. A repetition replaces the
functions and creates a table or an index that is missing. It does not change an existing table: after such a change the
database is created again. It does not wait for transactions that write, because each index looks into the catalogue
before `create index`, which would lock its table against writers. Write a new index in the same way.

The `channel_digests` schema owns:

- `provider_status`, one row with the last answer of Telegram about the session (`ready` or
  `reauth_required`), which a network failure does not change; public `channels`, and owner-scoped `subscriptions` with `read_state` and `read_state_at`, what the last answer of Telegram told this owner about the channel;
- `announced_failures`, one row for each owner and reason why the schedule of the owner fails, from the notification about it until a scheduled run of the owner ends well, or for `session_refused` until a session works; the first active subscription after none removes them too;
- `unannounced_digests`, the scheduled digests that are ready while another scheduled run of the owner is open, with the text of the notice, which holds counts and the address only;
- immutable `post_revisions`, including bounded normalized body bytes, their SHA-256 identity and `truncated`, which says that the post has text that is not in the body;
- replay-safe `digest_runs`, canonical `digest_manifests`, and terminal `digest_results`;
- the `outbox` and the `inbox` of `ratatoskr-service-runtime`, and restart `leases`.

Every run carries the Platform `operation_id` it was accepted under (`digest_runs.operation_id`), and
a scheduled run carries the occurrence operation, so the executor selects pending runs from the run
table alone. `digest_manifests.canonical_text` holds the exact canonical manifest text and
`sha256` is the SHA-256 of that text; the API returns the text unchanged. The text contains every selected post body, so it is under the same retention as `post_revisions.body`: `canonical_text` is nullable, `minimized_at` records when it was dropped, and a CHECK requires exactly one of the two (text and no instant, or instant and no text). Minimizing keeps `sha256`, `source_count`, `channel_count`, `owner_id`, `run_id`, `created_at` and the `digest_results` linkage, and never deletes the row. `digest_manifest_sources (manifest_id, channel_id, provider_message_id)` lists the distinct messages a manifest holds, written in the same transaction as the manifest row, so a withdrawal can find the manifests that carry a message; it has no reference to `post_revisions`, because withdrawal works by message. A run that selects no
source completes without a manifest row. `digest_runs.acquisition_incomplete` is true when acquisition left any subscribed channel unavailable or only partly read, or a post of the window that has text but gave none of it; it is also true when the window held more eligible revisions than `RATATOSKR__LIMITS__SOURCE_COUNT`, the executor writes it after it selects sources, and a Knowledge completion reads it from the run row, so the result outcome is `partial` for an incomplete acquisition as well as for omitted sources. A run with no source and an incomplete acquisition fails instead of completing.

`outbox` and `inbox` are the tables of `crates/service-runtime/sql/messaging.sql` in `ratatoskr-contracts`, with these
additions. `outbox` has a closed check of its four subjects (recap request, operation report, notification, schedule
registration), and `payload` holds the whole contract envelope. The relay deletes a published row after 7 days. `inbox`
has the column `semantic_key`, unique for each `consumer`: the idempotency key of a command, the occurrence, the result
id or the run id. `consumer` is the name of the durable. A row with the outcome `rejected` is a command that was refused
for good; the reason is the error code of its operation report. Rows are deleted 8 days after their message. Domain
identities, such as the run, the manifest and the result, stay and stop a later repetition.

The natural subscription key is owner plus canonical lowercase username. A revision is immutable by
channel, provider message ID, content digest, and `truncated`, so edits append, and so does the whole
text of a post that had only its beginning. A run is unique by owner, trigger,
idempotency identity, and closed-open window. Manifest and result links are one-to-one with a run. A
completed or partial `digest_results` row stores the exact Knowledge `recap_id` and canonical
lowercase 64-hex `result_digest_hex` accepted from the terminal fact; a failed row stores neither.
Replay equality includes the owner, run, manifest digest, recap identity, result digest, outcome,
and citation count. Expected-state transitions prevent terminal regression.

The database does not store MTProto session/key bytes, Telegram Bot API data, Platform sessions,
Knowledge recap or analysis bodies, or provider credentials. `result_digest_hex` is integrity
linkage, not a narrative cache. Disabling a subscription stops future capture without deleting
immutable run evidence.
