# Channel digest service

How the service reads public Telegram channels, turns their posts into a source manifest for one digest, and links the recap that Knowledge writes. [INTERFACES.md](../INTERFACES.md) lists the HTTP routes, durables and operation reports in full.

## Processes

| Role | Listener | Operator port | Holds |
|---|---|---|---|
| API | `127.0.0.1:8098` | 9469 | the Knowledge result-reader secret; no provider credential and no session access |
| Worker | none | 9470 | the Telegram session, the bus connection, the timers |

- On a termination signal readiness fails at once. Both processes then drain and join their tasks within `RATATOSKR__LIMITS__SHUTDOWN_TIMEOUT_MS` (default 120000). A message or a run that is in process ends first. A process that does not finish in time aborts the rest and exits with an error.
- Work that a restart interrupts continues from its stored checkpoint and has no double effect.

- `/ready` of the operator port answers `200`, or `503` with one line `<component>: <reason>` for each component that is down.

| Component | Role | Down with |
|---|---|---|
| `process` | both | `starting`, `draining` |
| `bus` | worker | `disconnected` until the first connection; it does not follow the connection later |
| `provider` | worker | `starting`, `unavailable`, `reauth_required` |
| `outbox` | worker | `publish_failed` while the oldest message has 3 failed attempts, or has failed and is older than 300 seconds |
| the name of each of the five durables | worker | the reasons of the last line |
| `run_reaper`, `retention`, `outbox_gauge` | worker | the reasons of the last line |
| every task | worker | `starting`, `restarting` after an error or a panic, `stopped` |

- The outbox and the durables appear with the first connection to the bus. The crate `ratatoskr-service-runtime` runs the tasks of the worker, and its spec in `ratatoskr-contracts` has the delays and the other rules.

Tests: `services/api/tests/boot.rs`, `services/worker/tests/boot.rs`.

## Configuration

Settings come from environment variables with the prefix `RATATOSKR__`. The key set is closed for each role. An unknown key, a key of the other role or an invalid value stops the start with an error that names the key and the reason, and never the value.

| Key after `RATATOSKR__` | Default | Allowed |
|---|---|---|
| `LIMITS__REQUEST_BYTES` | 262144 | 1 to 1048576 |
| `LIMITS__PAGE_SIZE` | 100 | 1 to 100 |
| `LIMITS__SOURCE_COUNT` | 100 | 1 to 100 |
| `LIMITS__RUN_DEADLINE_SECONDS` | 1800 | 60 to 86400 |
| `LIMITS__SHUTDOWN_TIMEOUT_MS` | 120000 | 1 to 130000 |
| `TELEMETRY__LOG_FORMAT` | `json` | `json` or `pretty` |
| `TELEMETRY__LOG_FILTER` | `info,hyper=warn,h2=warn,sqlx=warn` | a valid `EnvFilter` string |
| `RETENTION__BODY_DAYS` (worker) | 30 | 8 to 3650 |
| `RETENTION__SWEEP_INTERVAL_SECONDS` (worker) | 3600 | 60 to 86400 |
| `SCHEDULE__OWNER_USER_ID` (worker) | none | a user UUID |
| `SCHEDULE__CRON` (worker) | `0 6 * * *` | five fields, UTC; needs the owner |
| `SCHEDULE__ENABLED` (worker) | `true` | `true` or `false`; needs the owner |
| `SCHEDULE__OUTPUT_LANGUAGE` (worker) | `ru` | `ru` or `en`; needs the owner |
| `BUS__NKEY_SEED_PATH` (worker) | none | absolute path |
| `NOTIFICATIONS__WEB_BASE_URL` (worker) | none | the `https` address of the web client, at most 256 bytes, with an optional port and path, without credentials, query and fragment; a slash at the end is dropped |

- Both roles need `DATABASE__URL` and `AUTH__SERVICE_SECRET`. The API also needs `KNOWLEDGE__BASE_URL`, `KNOWLEDGE__RESULT_READER_SERVICE_SECRET`, `KNOWLEDGE__CONNECT_TIMEOUT_MS` (1 to 10000), `KNOWLEDGE__REQUEST_TIMEOUT_MS` (1 to 30000, not below the connect timeout) and `KNOWLEDGE__MAX_RESPONSE_BYTES` (1 to 65536). The worker also needs `PROVIDER__API_ID`, `PROVIDER__API_HASH`, `PROVIDER__SESSION_FILE`, `PROVIDER__SESSION_KEY_FILE` and `BUS__ENDPOINT`.
- `API__LISTEN_ADDRESS`, `OPERATOR__LISTEN_ADDRESS` and `KNOWLEDGE__BASE_URL` accept only loopback addresses.
- The limits of 20 channels and 16384 bytes for each post are fixed and have no key.
- The database pool has 8 connections and an acquire timeout of 5 seconds.
- `deploy/systemd/api.conf.example` and `deploy/systemd/worker.conf.example` load through the loader of their role and bind only ports of the deployment-target table. Both use the role `ratatoskr_channel_digests` on the database `ratatoskr`, port 5432, which `deploy/postgres/role.sql` creates.
- `deploy/systemd/` has a unit for each role, and `deploy/sysusers.d/` its user: `ratatoskr-channel-digests-api`, and `ratatoskr-channel-digests` for the worker. The unit checks the configuration before each start. The API unit cannot see the session files and the bus seed.

Tests: `tests/config.rs`, `tests/deployment_profile.rs`.

## Telegram access

- Only the worker reads the session. The ciphertext and its key are separate files, and each must be a regular file that only its owner can read.
- With an absent, damaged, unauthentic or too open file the worker does not start, and `check-config` fails. The one line on standard error names the configuration key of the file and the reason: it does not exist, this user cannot read it, it is not a regular file with mode 0600, it has a wrong size, or it does not decrypt. It holds no byte and no path. When both files are absent, it names the key file.
- A locator must be a public username: 5 to 32 lowercase letters, digits or underscores, starting with a letter. An invite link, a message link or a numeric id is refused as an invalid channel before any provider call. A user, a group or a community behind a username is refused too.
- The provider interface can resolve a public channel and read its posts. It has no function for a private channel, a group, a dialog or an invite, and none to join or leave.

Tests: `services/worker/tests/session.rs`, `tests/provider_policy.rs`.

### Sign-in

`ratatoskr-channel-digests-worker login` makes the two session files. It reads the configuration of the worker and needs neither the files, the database nor the bus.

- It asks on the terminal for the phone number, for the login code and, when the account has one, for the two-step password. The terminal does not show the code and the password. Without a terminal it refuses. It takes no value from an argument.
- A phone number of 7 to 15 digits is sent; other signs in it are ignored. Each of the three questions accepts 3 answers. One step at Telegram takes at most 30 seconds.
- It writes no log. An error is one line on standard error and names a safe reason: for a waiting time the seconds, for another refusal the numeric code of Telegram. It holds no entered value. The exit code is 1.
- Before it asks, it checks that both files can be written, that the two paths differ, and that the user who runs it owns the folder. So a wrong folder costs no login code.
- The files are replaced only after Telegram accepted the sign-in. Each run makes a new random key. Both files are complete on disk with mode `0600` before the first rename. When the second rename fails, the old key comes back and the new session is ended at Telegram. A power loss between the renames leaves a pair that the worker refuses.
- An interrupt (Ctrl-C or SIGTERM), a closed terminal or a refusal leaves the old files unchanged.
- It does not end the previous session. The owner of the account does that in the list of devices.

Tests: `tests/login.rs`, `src/telegram_sign_in.rs`, `src/terminal.rs`, `services/worker/tests/session.rs`. They use a double in place of Telegram.

### Connection and refused session

The worker keeps one connection and reads runs on it once a second. `/ready` of the worker names what is down.

| Answer | Connection | `/ready` holds | Log |
|---|---|---|---|
| Telegram accepts the session | runs are executed | no line for the provider | none |
| no answer, a time limit of 5 seconds, or another error | tried again after 1 second, without an end | `provider: unavailable` | WARN `provider_unavailable` for each attempt |
| Telegram refuses the session | none until the worker starts again | `provider: reauth_required` | ERROR `provider_reauth_required`, once |

- A refused session is an answer with the code 401, the error `AUTH_KEY_DUPLICATED`, or a decrypted session that the worker cannot decode.
- When a call of a run gets such an answer, the worker sends no other call on that connection. It connects once more after 1 second, and the answer to that connection decides. The run ends as with unavailable channels, and a scheduled one brings no [notice](#notices-about-scheduled-digests): when the new connection is refused too, the notification about the session follows, and when it is accepted, nobody is told about that one run.
- A session that ends while no run needs Telegram is noticed at the next run or restart. The worker does not ask in between.
- While the session is refused, runs stay `accepted` until the deadline. A run that still waits is executed after a restart with a working session.
- The worker takes up a new session only at its start.

Tests: `tests/provider_session.rs`, `services/worker/tests/boot.rs`.

### Notification

- The first refusal after a working session stores `reauth_required` in `provider_status` and queues the notifications in the same transaction. A restart, a further refusal or a network failure in between queues no other one. When a connection works, `ready` is stored, and the next refusal notifies again.
- The recipient is each owner with an active subscription: one notification each, also when several owners subscribe to one channel. All of them get the same text, although only the person who runs the worker can replace the session. Without an active subscription the state is stored and nobody is notified. An owner who subscribes while the session is refused gets the same notification when their first scheduled run fails at its deadline.
- It is a `platform.notification.raised.v1` of the class `operation_failed` without an operation. The text says that no new digest is made and what to do: create a new session, replace the two session files and restart the worker.
- A scheduled run that fails while the session is refused adds no other message. An on-demand run reports its failure as always, and Platform notifies the user who started it.

Tests: `tests/provider_session.rs`, `tests/scheduled_notices.rs`, `src/envelopes.rs`.

## Subscriptions

- A subscription belongs to one owner and one username, stored in lowercase. An owner has at most 20 active subscriptions.
- A repeated enable or disable gives the same single subscription and keeps its first activation time. Disabling keeps the past runs and their evidence.
- For another owner a subscription looks the same as an absent one.

### State of the channel

The command stores a subscription without a call to Telegram, so a mistyped name is accepted like a correct one. The runs of the owner find out. Each run asks Telegram for the name of each active subscription and stores what the answer told:

| `read_state` | Meaning | Replaces |
|---|---|---|
| `not_read_yet` | no run of this owner has asked yet | nothing |
| `available` | the name belongs to a public channel | every state |
| `not_found` | the name is free or not valid, or it belongs to a user, a group or a community | every state |
| `unavailable` | the question got no answer: a time limit, a network error, a flood wait or a session refused in the run | only `not_read_yet` and `unavailable` |

- `read_state_at` is the time of the state. It is absent only for `not_read_yet`. A failure after an answer changes neither the state nor the time, so after an outage of nine days a channel is `available` with a time nine days old.
- `available` says that the channel exists, not that every page of its posts was read. The outcome of the run says that.
- While no session works, no run starts to read, and a new subscription stays `not_read_yet`.
- The state belongs to the subscription and not to the channel. Another owner who subscribes to the same channel sees `not_read_yet` until their own first run. Disabling and enabling keep it, and a disabled subscription is not read.

Tests: `tests/subscriptions.rs`, `tests/schema.rs`, `tests/channel_read_state.rs`, `src/provider.rs`.

## Commands

- The worker accepts only typed contract envelopes from Platform. The change, the inbox row and the operation report are committed together. A redelivery with the same message id or idempotency key has no second effect. The inbox keeps both for 8 days, one day more than the streams keep a message.
- The twenty-first active subscription fails: the inbox row is `rejected`, one `failed` report with `channel_digest.subscription_limit_reached` is queued, and the message is acknowledged.
- An invalid run or subscription command can be reported when its envelope tenant is a user, its payload names an operation, and its payload owner is that tenant. Then the inbox row is `rejected`, one `failed` report with `channel_digest.command_invalid`, not retryable, is queued, and the message is acknowledged.
- A command that cannot be attributed, or that has a foreign producer, is terminated without a report.

Tests: `tests/intake.rs`, `tests/worker_messages.rs`.

## Runs

| State | Meaning |
|---|---|
| `accepted` | the command is stored; nothing is read yet |
| `acquiring` | posts are read |
| `waiting_recap` | the manifest is stored and Knowledge has the request |
| `completed`, `partial`, `failed` | terminal; never left again |

- **On demand:** the run uses the window of the command, which Platform sets to the 24 hours that end at acceptance. The contract refuses a window of more than seven days.
- **Scheduled:** one occurrence creates one run for each owner with an active subscription. The window goes from the previous occurrence to the current one, covers at most seven days and never starts before the owner's first activation. All these runs carry the operation id of the occurrence and the language of `RATATOSKR__SCHEDULE__OUTPUT_LANGUAGE`, and commit together with its inbox row.
- The same owner, trigger, key and window always give the same run. A redelivered occurrence creates no run.
- Every run carries the operation id it was accepted under. The executor picks pending runs from the run table alone, so scheduled and on-demand runs execute in the same way.
- An occurrence takes its operation from the envelope correlation id and its owner from the envelope tenant. It is terminated when one is missing.

Tests: `tests/runs.rs`, `tests/schedule.rs`, `tests/executor.rs`.

### Deadline

Every 30 seconds the worker fails each run in `accepted`, `acquiring` or `waiting_recap` whose last update is older than `RATATOSKR__LIMITS__RUN_DEADLINE_SECONDS`. This works also while the provider or the bus is down. The run gets the class `deadline_exceeded`. An on-demand run queues exactly one `failed` report with `channel_digest.run_deadline_exceeded`, retryable, in the same transaction. A scheduled run queues no report, and its owner gets a [notice](#notices-about-scheduled-digests). A later fact from Knowledge changes nothing and queues no report.

Tests: `tests/run_deadline.rs`.

### Notices about scheduled digests

No operation reports the end of a scheduled run to its owner, so this service raises a `platform.notification.raised.v1` for it. The notice is queued in the transaction that ends the run, names neither an operation nor an analysis, and carries no channel name and no post text. Telegram shows its title and its detail. Preferences and quiet hours of the owner apply there.

| End of a scheduled run | Class | Notice |
|---|---|---|
| Knowledge completed the recap | `analysis_ready` | "Your channel digest is ready", with the number of posts and channels, a remark when the result is `partial`, and the link |
| no post, and nothing is missing | none | none, because nothing is new |
| `provider_unavailable`, `channels_not_found`, `manifest_invalid`, `deadline_exceeded` | `operation_failed` | "The scheduled channel digest failed", with the reason and what follows or what to do |
| Knowledge got no answer: `provider_unavailable`, `provider_timeout`, `manifest_unavailable` | `operation_failed` | the same title; a service that is needed to write the text did not answer |
| Knowledge refused with `cost_budget` | none here | Knowledge raises its own notification about the spending limit |
| Knowledge failed for another reason | `operation_failed` | the same title; no valid text could be made |
| the session is refused | `operation_failed` | the notification about the [session](#notification), once |

- The link is `<NOTIFICATIONS__WEB_BASE_URL>/digests/<result id>`. Without the key the detail names the place in Ratatoskr instead.
- A failure is told once for each owner and reason. `announced_failures` holds what the owner was told. The next scheduled run of the owner that brings a digest or finds nothing new removes these rows, so a later failure is told again. The row about the session goes only when a connection works. An on-demand run changes nothing here.
- The first active subscription after a time with none removes all rows of the owner, also the one about the session. So a failure from before that time silences nothing. The service has no erasure of an account; `announced_failures` and `unannounced_digests` hold their rows by `owner_id`.
- A ready digest waits in `unannounced_digests` while another scheduled run of the owner is open. The run that ends last, however it ends, announces the newest digest and says how many are ready. So days without power bring one message: Platform asks for every digest that was due, one each second, and all runs are accepted before the first recap ends. When a run ends before the next request arrives, it brings a message of its own. The deadline of a run bounds the wait.
- The classes are shared: `/settings notification analysis_ready off` in the bot also switches off the message about a ready digest, and `operation_failed off` the ones about failures. There is no switch for digests alone.
- One run brings at most one notice. A repeated fact, a restart or a second worker brings no second one: the run ends only once, the ids of the notice come from the run, and the row of the reason admits one transaction, and the runs of one owner end one after the other under a lock.
- An on-demand run brings no notice, because Platform tells its end to the user who started it.

Tests: `tests/scheduled_notices.rs`.

### Schedule registration

At start the worker queues one registration for the configured owner, cron and enablement. When the last registration in the outbox is the same, it queues nothing. The outbox keeps a published message for 7 days, so a later start sends the same registration again, and Platform changes nothing. Without an owner nothing is registered. The service never sends a Telegram message itself; it only raises [notices](#notices-about-scheduled-digests).

Tests: `tests/registration.rs`.

## Reading posts

- A walk reads at most 20 pages of 100 posts per channel, newest first. Each provider call has 15 seconds.
- The window includes its start and excludes its end. The walk ends after the page that holds a post from before the start. That page is stored in full, and the checkpoint is `completed`.
- The checkpoint is stored after every page, so a restart continues there.
- A flood wait of Telegram is stored, up to one hour. The run stays open and is not read again before the wait ends, also after a restart.
- A post without text is not stored. A post of the window whose text is not whole is stored with its beginning and a mark, see [Long and rich posts](#long-and-rich-posts).
- The same text of a post is stored once. Changed text adds a revision with its own SHA-256, and revisions never change. The link is `https://t.me/<username>/<message id>`.

A run is marked `acquisition_incomplete` when one of these is true:

- a subscribed channel was unavailable, or Telegram has no public channel with its name;
- a walk stopped at a provider error after it already had pages;
- a post of the window has text, and Telegram gave none of it;
- a walk reached the page limit while every page still reached into the window (checkpoint `page_limit`);
- the window held more posts than the digest takes.

An unavailable channel is never reported as empty, and it never erases what the other channels gave.

Tests: `tests/acquisition.rs`, `tests/revisions.rs`, `tests/incomplete_acquisition.rs`.

### Long and rich posts

- The text of one post is at most 16384 bytes, the limit of the contract. A longer text keeps its beginning and gets the mark `truncated`. The cut is at the last end of a line or a sentence when that keeps at least half of the limit, and otherwise between two characters. No text is ever shortened without the mark.
- A rich message holds its text in blocks. They become plain text in reading order, with an empty line between two blocks. Formatting is dropped, and a link keeps its text and loses its address.

| Part of a rich message | Becomes |
|---|---|
| title, subtitle, author, heading, paragraph, preformatted text, footer, quote with its caption, formula | its text |
| list | one line for each item, with `-`, or with the number of the item |
| table | its title, then one line for each row, with a vertical bar between the cells |
| section that can be opened, collage, slideshow, cover, embedded post | the text of the blocks inside, with the title or author |
| picture, video, audio, document, map, embedded page | only its caption; the medium is left out |
| custom emoji, date, button inside a text | its text |
| picture inside a text, divider, anchor, row of buttons, channel card, related articles, thinking mark of an AI | left out |

- Text is missing when Telegram marks the message as a part, when it holds a block that this version does not know, or when it is nested deeper than 64 levels. For such a post of the window the worker asks Telegram once for the whole message, with a limit of 15 seconds. When text is still missing after that, the post keeps the longer of the two texts and gets the mark.
- After a failed request the worker asks for no other whole message in that walk, and the posts get the mark. A flood wait defers the run as for a page.
- A marked text that is only the beginning of the latest stored text of the post adds no revision, so a failed request does not replace a text that was read before.
- A marked post does not make the run incomplete. Only a post that gave no text at all does. It is not stored, and the checkpoint keeps that, so a restart does not turn the run into a complete one.
- A post from outside the window never changes the run.

Tests: `tests/long_posts.rs`, `src/rich_text.rs`, `src/beginning.rs`.

## Deleted posts

- A stored post is withdrawn when the provider marks it deleted, or when a page proves it gone. A page proves the message ids from its own lowest id up to the lowest id of the page before it. The first page has no upper limit. A short last page also proves everything below it.
- A walk that stops at the page limit or at an error proves only the pages it read. A post without text counts as present.
- Withdrawing sets `deleted_at` and `minimized_at` and removes the `body` on every revision of the post. Later digests never select it.
- Every manifest that holds the post loses its whole text, whatever the state of its run, and keeps its digest, counts and links. Other manifests stay intact.
- A recap that Knowledge already stored is not withdrawn.

Tests: `tests/deleted_posts.rs`, `tests/manifest_sources.rs`.

## Manifest

- A digest takes the newest posts of the window by publication time, at most `RATATOSKR__LIMITS__SOURCE_COUNT`, each with its latest text. The manifest lists them in ascending order. When there were more, a WARN gives the selected count and the count seen, without content. Exactly the limit is still complete.
- The manifest is the canonical text of the contract type `ChannelDigestManifest`, with the exact window, counts, digests and links, for at most 100 posts of 20 channels. The same posts in another order give the same bytes and SHA-256.
- The canonical text is at most 1048576 bytes, because Knowledge reads no more. When it is larger, the longest posts are cut to one common length, the longest with which the text fits. The bytes of the JSON count, where one character can need six. Shorter posts stay as they are, and no post leaves the manifest because of the size.
- A source with `content_truncated` holds only a part of its post, for one of two reasons. The manifest does not say which:
  - the text was longer than 16384 bytes, or than the common length, so its end is missing;
  - Telegram did not give all of it, or it holds a block that this version cannot read. That text can also be missing in the middle.
- The `content_digest` of a source is that of its text in the manifest. The manifest row has the number of marked sources in `truncated_count`, and a WARN `digest_posts_truncated` gives it without content. The run stays complete.
- One transaction stores the manifest, the channel and message ids it holds, the change to `waiting_recap` and exactly one recap request without post text. After a restart the same request goes out again, and there is no second manifest.
- Without a selected post there is no manifest and no request. When everything was read, the run is `completed` with the stage `no_sources`. When something was not read, it is `failed` with `provider_unavailable`, or with `channels_not_found` when the only channels that were not read are `not_found`.
- When the selection cannot form a valid manifest, the run is `failed` with `manifest_invalid`.

Tests: `tests/manifest.rs`, `tests/manifest_size.rs`, `tests/manifest_sources.rs`, `tests/executor.rs`.

## Result from Knowledge

- A completion settles a run only when it waits for a recap, the owner, run, manifest digest and source count equal the stored ones, and the channel count is not above the stored one. A failure must match the owner, run and manifest digest. A foreign or mismatching fact is refused, the run stays as it is, and no result is visible. A repeated fact changes nothing, and a known result id with other values is refused.
- The outcome is `completed` when Knowledge omitted nothing and the acquisition was complete. Otherwise it is `partial`.
- The service stores the analysis id, the SHA-256 of the result and the citation count. It never stores recap text.

Tests: `tests/recap_exchange.rs`, `tests/recap_results.rs`.

## Operation reports

Each on-demand operation ends with one valid terminal `OperationReported`, queued in the transaction of the state change. A scheduled run reports nothing. The occurrence itself reports `succeeded`.

| When | Status | Stage, code or warning |
|---|---|---|
| run accepted | `queued` | stage `awaiting_acquisition` |
| reading starts | `running`, once | stage `acquiring` |
| nothing to digest, all read | `succeeded` | stage `no_sources` |
| recap complete | `succeeded` | one `channel_digest.result` reference |
| recap partial | `partially_succeeded` | the result reference, and `channel_digest.context_omitted` when Knowledge omitted sources, `channel_digest.acquisition_incomplete` when the run is marked so |
| no post, and the only channels that were not read are `not_found` | `failed` | `channel_digest.channels_not_found`, not retryable |
| no post, and a channel could not be read, or only in part, for another reason | `failed` | `channel_digest.provider_unavailable`, retryable |
| the manifest is not valid | `failed` | `channel_digest.manifest_invalid`, not retryable |
| Knowledge failed | `failed` | `channel_digest.recap.<class>`, retryable for `provider_unavailable`, `provider_timeout` and `manifest_unavailable` |

Tests: `tests/operation_reports.rs`, `tests/incomplete_acquisition.rs`, `tests/channel_read_state.rs`.

## Bus

- Messages are contract `CommandEnvelope` and `EventEnvelope` values with the operation as correlation and the owner as tenant. A schedule registration has its own command as correlation, and a notification its own event. The outbox stores the whole envelope, and its id is the `Nats-Msg-Id`, so a repeated publication is identical. The id of a recap request comes from its run, the id of an operation report from the operation and the status, and the id of a notice about a scheduled run from the run, so none is queued twice.
- The worker connects with the seed named by `RATATOSKR__BUS__NKEY_SEED_PATH` when it is set. Its inbox prefix is `_INBOX_channel_digests`, and `deploy/nats/identity.conf` lets this identity subscribe to exactly `_INBOX_channel_digests.>`.
- It uses five durable pull consumers, one of them for schedule occurrences. It checks them and never creates them. The worker is unready while one is absent or different. Each durable gives one message at a time, and the five are read side by side.
- A row that the broker does not acknowledge waits with a growing delay of up to 300 seconds and does not hold back the others. It is never given up, except a message that is larger than the broker accepts. `channel_digests_outbox_undeliverable` on `/metrics` counts those, and an operator must repair them.

Tests: `services/worker/tests/authorized_bus.rs`, `services/worker/tests/boot.rs`.

## API reads

- `GET /ready` needs only the bearer secret: `200` while the database answers, `503` otherwise, `401` without the secret. Every `/v1` route needs the secret and an owner header, and gives `401` without one of them.
- A foreign and a missing item give the same `404`. Every answer carries `Cache-Control: no-store`. No answer holds a provider credential, a raw error or unrelated post text.
- Subscriptions and results use the contract view types. A list shows only the items of the caller, newest first, and a result list has no recap text.
- Every result, in the list and alone, names the `window`, the `output_language` and the `trigger` (`on_demand` or `scheduled`) of its run.
- The result list holds only runs that got an answer from Knowledge. A run without a post, without a readable channel or past its deadline has no result. The operation of an on-demand run tells about it, and for a scheduled run a [notice](#notices-about-scheduled-digests).
- A list accepts a `page_size` from 1 to 100 and returns at most `RATATOSKR__LIMITS__PAGE_SIZE` items. Zero, more than 100 or a non-number gives `400`.
- While more items follow, a list has `next_cursor`. The same request with this value in `cursor` gives the items after it, so every item can be reached. Items that arrive in between do not move the later pages. The last page has no `next_cursor`. A cursor is opaque, and one that names no item of the caller gives `400` with an empty body, whether it is malformed, unknown or of another owner.

**Manifest.** The answer is the stored text, byte for byte. The caller must give the owner, the run id and the digest.

| Claims | Text | Answer |
|---|---|---|
| all match | stored | `200` |
| all match | removed by retention or withdrawal | `410`, empty body |
| one does not match, or no such manifest | any | `404`, empty body |

**Result.** The local row is read first, so a foreign or missing result never reaches Knowledge.

- A failed result gives only the result id, run id, outcome, safe failure class, creation time and the facts of its run, without a call to Knowledge.
- A completed or partial result is returned with the recap only when the analysis id and the SHA-256 from Knowledge equal the stored ones.
- `sources` has one entry for each cited revision, in the order of the first citation: the topics first, then the notable items. An entry has the citation as the recap writes it, the username of the channel, the publication time and the public link, and never text of the post.
- The entries come from the stored revisions of the manifest of this result. They stay when retention removes the text of the post and of the manifest. They also stay for a withdrawn post, whose link then leads nowhere.
- A citation whose revision is not stored, or belongs to no message of this manifest, has no entry. The recap keeps the citation, the answer stays `200`, and a WARN `cited_source_missing` gives the counts. No code deletes a revision, so this is only a guard. Without any entry the member `sources` is absent.
- `citation_count` is the number of posts that Knowledge put into its context. It is not the number of citations or of `sources`.
- When Knowledge is unreachable or answers a 5xx, the answer is `503`. When its answer is refused, malformed, not a recap of the contract type, larger than the configured limit (at most 65536 bytes), foreign or has another digest, the answer is `502`. Neither holds recap text, upstream detail or a secret. There is no automatic retry.

Tests: `services/api/tests/api.rs`, `services/api/tests/views.rs`, `services/api/tests/digest_page.rs`, `tests/result_projection.rs`.

## Retention and privacy

- Post text exists only in this service's database and in manifest answers. Outbox messages, logs and metrics never hold a post body, a channel name, a token or a session byte. The session never enters PostgreSQL, an event or a fixture.
- A sweep runs every `RATATOSKR__RETENTION__SWEEP_INTERVAL_SECONDS`, also while the provider or the bus is down. It handles at most 5000 bodies and 5000 manifests per pass.
- It removes each body published more than `RATATOSKR__RETENTION__BODY_DAYS` ago and keeps `content_sha256`, the origin and `published_at`.
- It removes the text of a manifest when its run is terminal and its window starts before the same cutoff. The digest, counts, owner, run, result link and creation time stay, and `minimized_at` is set. A manifest whose run still waits for its recap keeps its text.
- The sweep logs only counts. `channel_digests_bodies_minimized_total` and `channel_digests_manifests_minimized_total` count them on `/metrics` of the worker's operator port.
- Both processes write logs to stdout.

Tests: `tests/privacy.rs`, `tests/retention_worker.rs`, `tests/manifest_retention.rs`.

## Schema

The one current schema `channel_digests` holds the last answer of Telegram about the session, the failures that an owner was told, the ready digests that wait for their notice, channels, subscriptions, post revisions, runs, manifests with their sources, results, leases, and the `outbox` and the `inbox` of `ratatoskr-service-runtime`. A terminal run never changes its state.

The API and the worker apply this schema at every start, one process at a time, and in one transaction. A repetition does not wait for transactions that write.

Tests: `tests/schema.rs`, `tests/schema_application.rs`.
