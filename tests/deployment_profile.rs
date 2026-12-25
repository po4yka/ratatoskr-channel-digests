//! The shipped operator examples load through the real configuration loader (XR-021 CONTRACTS.md
//! R2-10): an example that names a key the loader does not know, or omits one a flow needs, fails
//! here instead of silently disabling the flow in production.

use std::path::PathBuf;

use ratatoskr_channel_digest_contracts::OutputLanguage;
use ratatoskr_channel_digests::{Config, Role};

type TestResult = Result<(), Box<dyn std::error::Error>>;

/// Ports `docs/DEPLOYMENT_TARGET.md` allocates to this repository.
const ALLOCATED_PORTS: [u16; 3] = [8098, 9469, 9470];

/// The Knowledge domain API port of the same table, where `/internal/channel-digest-results/*` is
/// served after the Knowledge listener split (R2-01).
const KNOWLEDGE_API_PORT: u16 = 8091;

fn example(name: &str) -> Result<Vec<(String, String)>, Box<dyn std::error::Error>> {
    let path = PathBuf::from(std::env::var("CARGO_MANIFEST_DIR")?)
        .join("deploy/systemd")
        .join(name);
    let text = std::fs::read_to_string(&path)?;
    let mut entries = Vec::new();
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let (key, value) = line
            .split_once('=')
            .ok_or_else(|| format!("{name}: a line without a key"))?;
        entries.push((key.to_owned(), value.to_owned()));
    }
    Ok(entries)
}

fn value<'a>(entries: &'a [(String, String)], key: &str) -> Option<&'a str> {
    entries
        .iter()
        .find(|(candidate, _)| candidate == key)
        .map(|(_, value)| value.as_str())
}

/// Every secret in an example is the placeholder, so a real credential cannot be committed.
fn assert_placeholders_only(name: &str, entries: &[(String, String)]) {
    for (key, value) in entries {
        if key.contains("SECRET") || key.contains("HASH") {
            assert_eq!(value, "CHANGE-ME", "{name}: {key} must be the placeholder");
        }
        if key.ends_with("DATABASE__URL") {
            assert!(value.contains(":CHANGE-ME@"), "{name}: {key}");
        }
    }
}

#[test]
fn shipped_examples_load_through_the_config_loader() -> TestResult {
    let api_entries = example("api.conf.example")?;
    assert_placeholders_only("api.conf.example", &api_entries);
    let api = Config::from_environment(Role::Api, api_entries.clone())?;
    assert_eq!(api.api.listen_address.to_string(), "127.0.0.1:8098");
    assert_eq!(api.operator.listen_address.to_string(), "127.0.0.1:9469");
    assert_eq!(api.service_secret(), "CHANGE-ME");
    let reader = api
        .knowledge_result_reader
        .as_ref()
        .ok_or("the API example configures the Knowledge result reader")?;
    assert_eq!(reader.base_url, "http://127.0.0.1:8091");
    assert_eq!(reader.service_secret(), "CHANGE-ME");
    assert_eq!(
        reader
            .base_url
            .rsplit(':')
            .next()
            .and_then(|port| port.parse::<u16>().ok()),
        Some(KNOWLEDGE_API_PORT)
    );
    assert!(api.provider.is_none() && api.bus.is_none() && api.schedule.is_none());
    assert_eq!(api.limits.page_size, 100);

    let worker_entries = example("worker.conf.example")?;
    assert_placeholders_only("worker.conf.example", &worker_entries);
    let worker = Config::from_environment(Role::Worker, worker_entries.clone())?;
    assert_eq!(worker.operator.listen_address.to_string(), "127.0.0.1:9470");
    let bus = worker
        .bus
        .as_ref()
        .ok_or("the worker example sets the bus")?;
    assert_eq!(bus.endpoint, "nats://127.0.0.1:4222");
    assert_eq!(
        bus.nkey_seed_path,
        Some(PathBuf::from("/etc/ratatoskr/channel-digests.nkey"))
    );
    let schedule = worker
        .schedule
        .as_ref()
        .ok_or("the worker example registers the daily schedule")?;
    assert_eq!(schedule.cron_expression, "0 6 * * *");
    assert!(schedule.enabled);
    assert_eq!(schedule.output_language, OutputLanguage::Ru);
    assert!(
        worker_entries
            .iter()
            .any(|(key, _)| key == "RATATOSKR__SCHEDULE__OWNER_USER_ID"),
        "the schedule owner is spelled out in the example"
    );
    let provider = worker
        .provider
        .as_ref()
        .ok_or("the worker example sets the provider")?;
    assert_eq!(provider.api_hash(), "CHANGE-ME");
    assert_eq!(
        provider.session_file,
        PathBuf::from("/var/lib/ratatoskr-channel-digests/session.enc")
    );
    assert_eq!(
        provider.session_key_file,
        PathBuf::from("/var/lib/ratatoskr-channel-digests/session.key")
    );
    assert_eq!(worker.limits.run_deadline_seconds, 1_800);
    assert_eq!(
        value(&worker_entries, "RATATOSKR__LIMITS__RUN_DEADLINE_SECONDS"),
        Some("1800"),
        "the deadline is spelled out so an operator sees it"
    );

    for config in [&api, &worker] {
        assert!(
            ALLOCATED_PORTS.contains(&config.operator.listen_address.port()),
            "operator bind {} is not in the DEPLOYMENT_TARGET port table",
            config.operator.listen_address
        );
    }
    assert!(ALLOCATED_PORTS.contains(&api.api.listen_address.port()));
    Ok(())
}

#[test]
fn the_worker_example_pins_the_retention_keys() -> TestResult {
    let entries = example("worker.conf.example")?;
    assert_eq!(
        value(&entries, "RATATOSKR__RETENTION__BODY_DAYS"),
        Some("30")
    );
    assert_eq!(
        value(&entries, "RATATOSKR__RETENTION__SWEEP_INTERVAL_SECONDS"),
        Some("3600")
    );
    let worker = Config::from_environment(Role::Worker, entries)?;
    let retention = worker
        .retention
        .ok_or("the worker example sets the retention policy")?;
    assert_eq!(
        (retention.body_days, retention.sweep_interval_seconds),
        (30, 3_600)
    );
    assert!(
        example("api.conf.example")?
            .iter()
            .all(|(key, _)| !key.starts_with("RATATOSKR__RETENTION__")),
        "the API role refuses the retention keys"
    );
    Ok(())
}

#[test]
fn the_worker_example_names_the_web_client_for_the_link_of_a_notification() -> TestResult {
    let mut entries = example("worker.conf.example")?;
    // Not active: a placeholder that nobody replaced would put a dead link into every message.
    assert_eq!(
        Config::from_environment(Role::Worker, entries.clone())?.web_base_url,
        None
    );
    let path = PathBuf::from(std::env::var("CARGO_MANIFEST_DIR")?)
        .join("deploy/systemd/worker.conf.example");
    let text = std::fs::read_to_string(path)?;
    let (key, address) = text
        .lines()
        .filter_map(|line| line.strip_prefix('#')?.split_once('='))
        .find(|(key, _)| *key == "RATATOSKR__NOTIFICATIONS__WEB_BASE_URL")
        .ok_or("the worker example shows the key of the web client")?;
    entries.push((key.to_owned(), address.to_owned()));
    let worker = Config::from_environment(Role::Worker, entries)?;
    assert_eq!(
        worker.web_base_url.as_deref(),
        Some("https://web.example.com")
    );
    Ok(())
}

#[test]
fn the_worker_example_documents_the_schedule_owner_prerequisite() -> TestResult {
    let path = PathBuf::from(std::env::var("CARGO_MANIFEST_DIR")?)
        .join("deploy/systemd/worker.conf.example");
    let text = std::fs::read_to_string(path)?;
    assert!(
        text.contains("identity.users"),
        "the example must say the schedule owner has to exist in identity.users"
    );
    Ok(())
}

/// The word that follows `marker` in `text`, ending at the first character that is not part of a
/// SQL identifier.
fn word_after<'a>(text: &'a str, marker: &str) -> Result<&'a str, Box<dyn std::error::Error>> {
    let (_, rest) = text
        .split_once(marker)
        .ok_or_else(|| format!("the role file has no `{marker}`"))?;
    let end = rest
        .find(|character: char| !(character.is_ascii_alphanumeric() || character == '_'))
        .unwrap_or(rest.len());
    rest.get(..end)
        .ok_or_else(|| "the role file ends inside a word".into())
}

#[test]
fn the_role_file_creates_the_role_the_examples_name() -> TestResult {
    let path = PathBuf::from(std::env::var("CARGO_MANIFEST_DIR")?).join("deploy/postgres/role.sql");
    let sql = std::fs::read_to_string(path)?;
    let role = word_after(&sql, "create role ")?;
    let database = word_after(&sql, "on database ")?;
    assert_eq!(
        word_after(&sql, "\\connect ")?,
        database,
        "the schema revoke runs in the database the grant names"
    );
    assert!(
        sql.contains(&format!("revoke all on schema public from {role}")),
        "the role gets no implicit access to the public schema"
    );
    assert!(
        sql.contains("nosuperuser nocreatedb nocreaterole noreplication nobypassrls"),
        "the role is unprivileged"
    );
    assert!(
        !sql.to_ascii_lowercase().contains("password '"),
        "no credential belongs in the repository"
    );

    for name in ["api.conf.example", "worker.conf.example"] {
        let entries = example(name)?;
        let url = value(&entries, "RATATOSKR__DATABASE__URL")
            .ok_or_else(|| format!("{name} sets no database URL"))?;
        let rest = url
            .strip_prefix("postgres://")
            .ok_or_else(|| format!("{name}: not a postgres URL"))?;
        let (credentials, location) = rest
            .split_once('@')
            .ok_or_else(|| format!("{name}: no host in the URL"))?;
        assert_eq!(
            credentials.split(':').next(),
            Some(role),
            "{name}: the URL role is the one the role file creates"
        );
        assert_eq!(
            location,
            format!("127.0.0.1:5432/{database}"),
            "{name}: the shared database on the PostgreSQL port"
        );
    }
    Ok(())
}

/// The value of the only line `key=` of a unit.
fn directive<'a>(unit: &'a str, key: &str) -> Result<&'a str, Box<dyn std::error::Error>> {
    let mut values = unit
        .lines()
        .filter_map(|line| line.strip_prefix(key)?.strip_prefix('='));
    match (values.next(), values.next()) {
        (Some(value), None) => Ok(value),
        _ => Err(format!("the unit must hold exactly one {key}=").into()),
    }
}

#[test]
fn each_role_has_a_unit_that_starts_its_binary_with_its_example() -> TestResult {
    let root = PathBuf::from(std::env::var("CARGO_MANIFEST_DIR")?);
    for (role, user, example_name) in [
        ("api", "ratatoskr-channel-digests-api", "api.conf.example"),
        ("worker", "ratatoskr-channel-digests", "worker.conf.example"),
    ] {
        let name = format!("ratatoskr-channel-digests-{role}");
        let unit = std::fs::read_to_string(root.join(format!("deploy/systemd/{name}.service")))?;
        let users = std::fs::read_to_string(root.join(format!("deploy/sysusers.d/{name}.conf")))?;
        let binary = format!("/usr/local/bin/{name}");
        assert_eq!(directive(&unit, "ExecStart")?, binary);
        assert_eq!(
            directive(&unit, "ExecStartPre")?,
            format!("{binary} check-config")
        );
        assert!(user.len() <= 31, "systemd-sysusers refuses a longer name");
        assert_eq!(directive(&unit, "User")?, user);
        assert_eq!(directive(&unit, "Group")?, user);
        assert!(
            users
                .lines()
                .any(|line| line.starts_with("u ") && line.split_whitespace().nth(1) == Some(user)),
            "{name}: sysusers.d creates the user of the unit"
        );
        let environment = directive(&unit, "EnvironmentFile")?;
        let example_text = std::fs::read_to_string(root.join("deploy/systemd").join(example_name))?;
        assert!(
            example_text.starts_with(&format!("# {environment} -- root:{user} 0640\n")),
            "{example_name} is installed where the unit reads it"
        );
        let stop: u64 = directive(&unit, "TimeoutStopSec")?
            .strip_suffix('s')
            .ok_or("TimeoutStopSec is in seconds")?
            .parse()?;
        assert!(
            stop > 130,
            "systemd waits longer than the longest accepted LIMITS__SHUTDOWN_TIMEOUT_MS"
        );
        for (key, secret_path) in example(example_name)? {
            if key.ends_with("SEED_PATH") || key.ends_with("_FILE") {
                assert!(
                    directive(&unit, "ReadOnlyPaths")?
                        .split_whitespace()
                        .any(|path| path == secret_path),
                    "{name}: {secret_path} is read-only for the unit"
                );
            }
        }
    }
    let api =
        std::fs::read_to_string(root.join("deploy/systemd/ratatoskr-channel-digests-api.service"))?;
    let hidden = directive(&api, "InaccessiblePaths")?;
    for path in [
        "-/etc/ratatoskr/secrets",
        "-/var/lib/ratatoskr-channel-digests",
    ] {
        assert!(
            hidden.split_whitespace().any(|hidden| hidden == path),
            "the API role cannot open {path}"
        );
    }
    Ok(())
}
