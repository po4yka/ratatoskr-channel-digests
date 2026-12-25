-- Both processes apply this file at every start. `create index if not exists` locks its table against
-- writers before it sees that the index is there, so each index asks the catalogue first.
create schema if not exists channel_digests;

-- The last answer of Telegram about the session. A network failure is no answer and is not stored.
create table if not exists channel_digests.provider_status (
    singleton boolean primary key default true check (singleton),
    state text not null check (state in ('ready', 'reauth_required')),
    updated_at timestamptz not null default now()
);

-- Why the schedule of an owner fails, as far as the owner was told. A reason is told once: its row
-- goes when a scheduled run of the owner ends well, or for `session_refused` when a session works.
-- All rows of an owner go with the first active subscription after none.
create table if not exists channel_digests.announced_failures (
    owner_id uuid not null,
    reason text not null check (reason in (
        'session_refused', 'provider_unavailable', 'channels_not_found', 'manifest_invalid',
        'deadline_exceeded', 'recap_unavailable', 'recap_failed'
    )),
    announced_at timestamptz not null default now(),
    primary key (owner_id, reason)
);

-- Scheduled digests that are ready while another scheduled run of the owner is open. The run that ends
-- last announces the newest one and removes the rows. `detail` holds counts and the address only.
create table if not exists channel_digests.unannounced_digests (
    run_id uuid primary key,
    owner_id uuid not null,
    window_end timestamptz not null,
    detail text not null
);

create table if not exists channel_digests.channels (
    channel_id uuid primary key,
    username text not null unique check (username = lower(username)),
    provider_peer_id bigint unique,
    display_name text,
    resolution_state text not null default 'pending'
        check (resolution_state in ('pending', 'resolved', 'unavailable')),
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now()
);

create table if not exists channel_digests.subscriptions (
    subscription_id uuid primary key,
    owner_id uuid not null,
    channel_id uuid not null references channel_digests.channels(channel_id),
    first_activated_at timestamptz not null,
    enabled boolean not null default true,
    -- What the last read of the channel for this owner told. It belongs to the subscription and not
    -- to the channel, so that no owner sees that another one reads the same channel.
    read_state text not null default 'not_read_yet'
        check (read_state in ('not_read_yet', 'available', 'not_found', 'unavailable')),
    read_state_at timestamptz,
    updated_at timestamptz not null default now(),
    check ((read_state = 'not_read_yet') = (read_state_at is null)),
    unique (owner_id, channel_id)
);
do $$ begin if to_regclass('channel_digests.subscriptions_owner_active_idx') is null then
    create index subscriptions_owner_active_idx
        on channel_digests.subscriptions (owner_id, enabled, first_activated_at);
end if; end $$;

create or replace function channel_digests.set_subscription(
    requested_subscription_id uuid,
    requested_channel_id uuid,
    requested_owner_id uuid,
    requested_username text,
    requested_enabled boolean,
    requested_at timestamptz
) returns table(subscription_id uuid, first_activated_at timestamptz, enabled boolean)
language plpgsql
as $$
declare
    canonical_username text := lower(requested_username);
    selected_channel_id uuid;
    existing_subscription channel_digests.subscriptions%rowtype;
begin
    perform pg_advisory_xact_lock(hashtextextended(requested_owner_id::text, 0));
    insert into channel_digests.channels (channel_id, username)
    values (requested_channel_id, canonical_username)
    on conflict (username) do nothing;
    select c.channel_id into strict selected_channel_id
    from channel_digests.channels c where c.username = canonical_username;
    select s.* into existing_subscription
    from channel_digests.subscriptions s
    where s.owner_id = requested_owner_id and s.channel_id = selected_channel_id;
    -- What an owner was told before a time without subscriptions is no news of the new schedule.
    if requested_enabled and not exists (
        select 1 from channel_digests.subscriptions s
        where s.owner_id = requested_owner_id and s.enabled
    ) then
        delete from channel_digests.announced_failures f where f.owner_id = requested_owner_id;
    end if;
    -- `found` tells about the last statement, so the row itself is asked.
    if existing_subscription.subscription_id is not null then
        if requested_enabled and not existing_subscription.enabled and (
            select count(*) from channel_digests.subscriptions s
            where s.owner_id = requested_owner_id and s.enabled
        ) >= 20 then
            raise exception using errcode = 'P0001', message = 'active subscription limit reached';
        end if;
        update channel_digests.subscriptions s
        set enabled = requested_enabled, updated_at = requested_at
        where s.subscription_id = existing_subscription.subscription_id;
        return query select existing_subscription.subscription_id,
            existing_subscription.first_activated_at, requested_enabled;
        return;
    end if;
    if requested_enabled and (
        select count(*) from channel_digests.subscriptions s
        where s.owner_id = requested_owner_id and s.enabled
    ) >= 20 then
        raise exception using errcode = 'P0001', message = 'active subscription limit reached';
    end if;
    insert into channel_digests.subscriptions (
        subscription_id, owner_id, channel_id, first_activated_at, enabled, updated_at
    ) values (
        requested_subscription_id, requested_owner_id, selected_channel_id,
        requested_at, requested_enabled, requested_at
    );
    return query select requested_subscription_id, requested_at, requested_enabled;
end;
$$;

create table if not exists channel_digests.post_revisions (
    revision_id uuid primary key,
    channel_id uuid not null references channel_digests.channels(channel_id),
    provider_message_id bigint not null,
    content_sha256 text not null check (length(content_sha256) = 64),
    body text,
    -- The post has text that is not in the body.
    truncated boolean not null default false,
    published_at timestamptz not null,
    observed_at timestamptz not null,
    canonical_link text not null,
    deleted_at timestamptz,
    minimized_at timestamptz,
    unique (channel_id, provider_message_id, content_sha256, truncated)
);
do $$ begin if to_regclass('channel_digests.post_revisions_window_idx') is null then
    create index post_revisions_window_idx
        on channel_digests.post_revisions (channel_id, published_at, provider_message_id);
end if; end $$;

-- A truncated body that is only the beginning of the latest stored text adds nothing, so that text
-- stays the latest. Otherwise the revision is appended, or found when it is already there.
create or replace function channel_digests.append_revision(
    requested_revision_id uuid,
    requested_channel_id uuid,
    requested_message_id bigint,
    requested_digest text,
    requested_body text,
    requested_truncated boolean,
    requested_link text,
    requested_published_at timestamptz,
    requested_observed_at timestamptz
) returns uuid
language sql
as $$
    with fuller as (
        select latest.revision_id from (
            select r.revision_id, r.body, r.truncated
            from channel_digests.post_revisions r
            where r.channel_id = requested_channel_id
              and r.provider_message_id = requested_message_id
              and r.body is not null and r.deleted_at is null
            order by r.observed_at desc, r.revision_id desc
            limit 1
        ) latest
        where requested_truncated
          and starts_with(latest.body, requested_body)
          and (latest.truncated or latest.body <> requested_body)
    ), inserted as (
        insert into channel_digests.post_revisions (
            revision_id, channel_id, provider_message_id, content_sha256, body, truncated,
            canonical_link, published_at, observed_at
        )
        select requested_revision_id, requested_channel_id, requested_message_id,
               requested_digest, requested_body, requested_truncated, requested_link,
               requested_published_at, requested_observed_at
        where not exists (select 1 from fuller)
        on conflict (channel_id, provider_message_id, content_sha256, truncated) do nothing
        returning revision_id
    )
    select revision_id from fuller
    union all
    select revision_id from inserted
    union all
    select r.revision_id from channel_digests.post_revisions r
    where r.channel_id = requested_channel_id
      and r.provider_message_id = requested_message_id
      and r.content_sha256 = requested_digest
      and r.truncated = requested_truncated
    limit 1;
$$;

create table if not exists channel_digests.digest_runs (
    run_id uuid primary key,
    owner_id uuid not null,
    operation_id uuid not null,
    trigger text not null check (trigger in ('on_demand', 'scheduled')),
    idempotency_key text not null,
    window_start timestamptz not null,
    window_end timestamptz not null,
    output_language text not null default 'ru' check (output_language in ('ru', 'en')),
    state text not null check (state in (
        'accepted', 'acquiring', 'waiting_recap', 'completed', 'partial', 'failed'
    )),
    safe_failure_class text,
    acquisition_incomplete boolean not null default false,
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now(),
    check (window_start < window_end),
    unique (owner_id, trigger, idempotency_key, window_start, window_end)
);
do $$ begin if to_regclass('channel_digests.digest_runs_owner_created_idx') is null then
    create index digest_runs_owner_created_idx
        on channel_digests.digest_runs (owner_id, created_at desc, run_id);
end if; end $$;
do $$ begin if to_regclass('channel_digests.digest_runs_open_idx') is null then
    create index digest_runs_open_idx
        on channel_digests.digest_runs (updated_at)
        where state in ('accepted', 'acquiring', 'waiting_recap');
end if; end $$;

create or replace function channel_digests.normalized_window(
    scheduled boolean,
    activation_at timestamptz,
    prior_occurrence timestamptz,
    end_at timestamptz
) returns table(start_at timestamptz, end_at timestamptz)
language sql immutable
as $$
    select greatest(
        activation_at,
        case when scheduled
            then greatest(coalesce(prior_occurrence, end_at - interval '7 days'), end_at - interval '7 days')
            else end_at - interval '24 hours'
        end
    ), end_at;
$$;

create or replace function channel_digests.create_digest_run(
    requested_run_id uuid,
    requested_owner_id uuid,
    requested_operation_id uuid,
    requested_trigger text,
    requested_idempotency_key text,
    requested_window_start timestamptz,
    requested_window_end timestamptz
) returns uuid
language sql
as $$
    with inserted as (
        insert into channel_digests.digest_runs (
            run_id, owner_id, operation_id, trigger, idempotency_key, window_start, window_end, state
        ) values (
            requested_run_id, requested_owner_id, requested_operation_id, requested_trigger,
            requested_idempotency_key,
            requested_window_start, requested_window_end, 'accepted'
        )
        on conflict (owner_id, trigger, idempotency_key, window_start, window_end) do nothing
        returning run_id
    )
    select run_id from inserted
    union all
    select r.run_id from channel_digests.digest_runs r
    where r.owner_id = requested_owner_id
      and r.trigger = requested_trigger
      and r.idempotency_key = requested_idempotency_key
      and r.window_start = requested_window_start
      and r.window_end = requested_window_end
    limit 1;
$$;

create or replace function channel_digests.transition_run(
    requested_run_id uuid,
    expected_state text,
    target_state text,
    failure_class text
) returns boolean
language plpgsql
as $$
declare
    changed_count bigint;
begin
    update channel_digests.digest_runs r
    set state = target_state, safe_failure_class = failure_class, updated_at = now()
    where r.run_id = requested_run_id
      and r.state = expected_state
      and r.state not in ('completed', 'partial', 'failed');
    get diagnostics changed_count = row_count;
    return changed_count > 0;
end;
$$;

create table if not exists channel_digests.digest_manifests (
    manifest_id uuid primary key,
    run_id uuid not null unique references channel_digests.digest_runs(run_id),
    owner_id uuid not null,
    sha256 text not null check (length(sha256) = 64),
    source_count integer not null check (source_count between 1 and 100),
    channel_count integer not null check (channel_count between 1 and 20),
    -- Sources that carry only a part of their post.
    truncated_count integer not null default 0
        check (truncated_count between 0 and source_count),
    canonical_text text,
    minimized_at timestamptz,
    created_at timestamptz not null default now(),
    unique (owner_id, manifest_id),
    constraint digest_manifests_text_xor_minimized check (
        (canonical_text is not null and minimized_at is null)
        or (canonical_text is null and minimized_at is not null)
    )
);

-- The messages a manifest holds, so withdrawing a message can minimize the manifests that carry
-- it. There is no reference to post_revisions: withdrawal works by message, not by revision.
create table if not exists channel_digests.digest_manifest_sources (
    manifest_id uuid not null references channel_digests.digest_manifests(manifest_id),
    channel_id uuid not null,
    provider_message_id bigint not null,
    primary key (manifest_id, channel_id, provider_message_id)
);
do $$ begin if to_regclass('channel_digests.digest_manifest_sources_message_idx') is null then
    create index digest_manifest_sources_message_idx
        on channel_digests.digest_manifest_sources (channel_id, provider_message_id);
end if; end $$;

create table if not exists channel_digests.digest_results (
    result_id uuid primary key,
    run_id uuid not null unique references channel_digests.digest_runs(run_id),
    manifest_id uuid not null unique references channel_digests.digest_manifests(manifest_id),
    owner_id uuid not null,
    outcome text not null check (outcome in ('completed', 'partial', 'failed')),
    recap_id uuid,
    result_digest_hex text check (
        result_digest_hex is null or result_digest_hex ~ '^[0-9a-f]{64}$'
    ),
    citation_count integer not null default 0 check (citation_count >= 0),
    safe_failure_class text,
    created_at timestamptz not null default now(),
    check (
        (
            outcome in ('completed', 'partial')
            and recap_id is not null
            and result_digest_hex is not null
        )
        or (
            outcome = 'failed'
            and recap_id is null
            and result_digest_hex is null
        )
    ),
    unique (owner_id, result_id)
);

-- The outbox and the inbox are the tables of ratatoskr-service-runtime (crates/service-runtime/sql/
-- messaging.sql in ratatoskr-contracts). This service adds the check of its subjects, and the
-- semantic key with its constraint.
create table if not exists channel_digests.outbox (
    message_id       uuid        primary key,
    position         bigint      generated always as identity,
    subject          text        not null,
    payload          jsonb       not null,
    enqueued_at      timestamptz not null default clock_timestamp(),
    attempt_count    integer     not null default 0,
    next_attempt_at  timestamptz not null default clock_timestamp(),
    claimed_by       uuid,
    claimed_until    timestamptz,
    published_at     timestamptz,
    stream_sequence  bigint,
    last_error       text,
    undeliverable_at timestamptz,

    constraint outbox_subject_is_a_message_subject
        check (subject ~ '^(cmd|evt)(\.[a-z][a-z0-9_-]*){2,}\.v[1-9][0-9]*$'),
    constraint outbox_payload_is_an_object
        check (jsonb_typeof(payload) = 'object'),
    constraint outbox_attempt_count_is_not_negative
        check (attempt_count >= 0),
    constraint outbox_claim_is_whole
        check ((claimed_by is null) = (claimed_until is null)),
    constraint outbox_last_error_is_a_class
        check (last_error ~ '^[a-z][a-z0-9_]{0,63}$'),
    constraint outbox_has_one_final_state
        check (published_at is null or undeliverable_at is null),
    constraint outbox_subject_is_published_here
        check (subject in (
            'cmd.knowledge.channel_digest_recap.requested.v1',
            'cmd.platform.schedule.registration_requested.v1',
            'evt.platform.notification.raised.v1',
            'evt.platform.operation.reported.v1'
        ))
);

do $$ begin if to_regclass('channel_digests.outbox_unpublished_idx') is null then
    create index outbox_unpublished_idx on channel_digests.outbox (position)
        where published_at is null and undeliverable_at is null;
end if; end $$;

create table if not exists channel_digests.inbox (
    consumer    text        not null,
    message_id  uuid        not null,
    subject     text        not null,
    outcome     text        not null,
    consumed_at timestamptz not null default clock_timestamp(),
    -- What the message asks for, such as its idempotency key.
    semantic_key text,

    constraint inbox_message_is_consumed_once
        primary key (consumer, message_id),
    constraint inbox_outcome_is_known
        check (outcome in ('applied', 'skipped', 'rejected')),
    constraint inbox_semantic_key_is_consumed_once
        unique (consumer, semantic_key)
);

create table if not exists channel_digests.leases (
    resource_kind text not null,
    resource_id uuid not null,
    holder_id uuid not null,
    acquired_at timestamptz not null,
    expires_at timestamptz not null,
    checkpoint jsonb not null default '{}'::jsonb,
    primary key (resource_kind, resource_id),
    check (acquired_at < expires_at)
);

create or replace function channel_digests.acquire_lease(
    requested_kind text,
    requested_resource_id uuid,
    requested_holder_id uuid,
    requested_at timestamptz,
    requested_expires_at timestamptz
) returns boolean
language plpgsql
as $$
declare
    changed_count bigint;
begin
    insert into channel_digests.leases (
        resource_kind, resource_id, holder_id, acquired_at, expires_at
    ) values (
        requested_kind, requested_resource_id, requested_holder_id,
        requested_at, requested_expires_at
    )
    on conflict (resource_kind, resource_id) do update
    set holder_id = excluded.holder_id,
        acquired_at = excluded.acquired_at,
        expires_at = excluded.expires_at
    where channel_digests.leases.expires_at <= requested_at
       or channel_digests.leases.holder_id = requested_holder_id;
    get diagnostics changed_count = row_count;
    return changed_count > 0;
end;
$$;
