use anyhow::{bail, ensure, Context, Result};
use chrono::Utc;
use rusqlite::{params, Connection, OptionalExtension};
use std::time::Duration;

const BATCH: i64 = 500;
const INACTIVE_ISSUES: &str = "SELECT identifier FROM native_monitoring_issues
     WHERE NOT (is_current = 1 AND state = 'open')";
const ISSUE_BATCH: i64 = 50;
pub const DEFAULT_MEMORY_LIMIT_BYTES: u64 = 128 * 1024 * 1024;
pub const DEFAULT_SIZE_LIMIT_BYTES: u64 = 256 * 1024 * 1024;
const START_ALLOWANCE: Duration = Duration::from_secs(120);

#[derive(Clone, Copy)]
pub struct Retention {
    pub age: Option<Duration>,
    pub bytes: Option<u64>,
    pub memory: bool,
}

impl Default for Retention {
    fn default() -> Self {
        Self {
            age: None,
            bytes: Some(DEFAULT_MEMORY_LIMIT_BYTES),
            memory: true,
        }
    }
}

impl Retention {
    pub fn from_configuration(configuration: &toml::Table) -> Result<Self> {
        let memory = match configuration
            .get("event_journal_storage")
            .map(toml::Value::as_str)
        {
            Some(Some("disk")) => false,
            None | Some(Some("memory")) => true,
            Some(_) => bail!("daemon.event_journal_storage must be \"disk\" or \"memory\""),
        };
        let bytes = match configuration.get("event_journal_size_limit_megabytes") {
            Some(value) => {
                let megabytes = value
                    .as_integer()
                    .and_then(|value| u64::try_from(value).ok())
                    .context(
                        "daemon.event_journal_size_limit_megabytes must be a non-negative integer",
                    )?;
                ensure!(
                    megabytes != 0 || !memory,
                    "daemon.event_journal_size_limit_megabytes must be positive when the journal is kept in memory"
                );
                (megabytes != 0).then(|| megabytes.saturating_mul(1024 * 1024))
            }
            None if memory => Some(DEFAULT_MEMORY_LIMIT_BYTES),
            None => Some(DEFAULT_SIZE_LIMIT_BYTES),
        };
        let age = configuration
            .get("event_journal_age_limit_days")
            .map(|value| {
                value
                    .as_float()
                    .or_else(|| value.as_integer().map(|value| value as f64))
                    .filter(|days| days.is_finite() && *days > 0.0)
                    .and_then(|days| Duration::try_from_secs_f64(days * 86_400.0).ok())
                    .context("daemon.event_journal_age_limit_days must be a positive number")
            })
            .transpose()?;
        Ok(Self { age, bytes, memory })
    }

    pub fn trim_at_start(&self, connection: &Connection) -> Result<usize> {
        let mut removed = 0;

        loop {
            crate::runtime::extend_start_deadline(START_ALLOWANCE);
            let batch = self.trim(connection)?;

            if batch == 0 {
                break;
            }

            removed += batch;
        }

        if removed != 0 {
            tracing::info!(
                events = removed,
                "oldest journal events removed to keep the journal within its limits"
            );
        }

        Ok(removed)
    }

    pub fn trim(&self, connection: &Connection) -> Result<usize> {
        let mut removed = 0;

        if let Some(age) = self.age {
            let oldest = Utc::now()
                .checked_sub_signed(chrono::Duration::from_std(age)?)
                .context("event journal age limit is out of range")?
                .timestamp_micros();
            removed += connection.execute(
                "DELETE FROM events WHERE sequence IN
                 (SELECT sequence FROM native_journal_event_index
                  WHERE observed_at < ?1 ORDER BY observed_at LIMIT ?2)",
                params![oldest, BATCH],
            )?;
            removed += connection.execute(
                &format!(
                    "DELETE FROM native_monitoring_issues WHERE identifier IN
                     ({INACTIVE_ISSUES} AND last_seen < ?1 ORDER BY last_seen LIMIT ?2)"
                ),
                params![oldest, ISSUE_BATCH],
            )?;
        }

        if let Some(bytes) = self.bytes
            && used_bytes(connection)? > bytes
        {
            let event: Option<i64> = connection
                .query_row(
                    "SELECT observed_at FROM native_journal_event_index ORDER BY sequence LIMIT 1",
                    [],
                    |row| row.get(0),
                )
                .optional()?;
            let issue: Option<i64> = connection
                .query_row(
                    &format!(
                        "SELECT last_seen FROM native_monitoring_issues WHERE identifier IN
                         ({INACTIVE_ISSUES} ORDER BY last_seen LIMIT 1)"
                    ),
                    [],
                    |row| row.get(0),
                )
                .optional()?;

            if issue.is_some_and(|issue| event.is_none_or(|event| issue < event)) {
                return Ok(removed
                    + connection.execute(
                        &format!(
                            "DELETE FROM native_monitoring_issues WHERE identifier IN
                             ({INACTIVE_ISSUES} ORDER BY last_seen LIMIT ?1)"
                        ),
                        [ISSUE_BATCH],
                    )?);
            }

            let through: Option<i64> = connection
                .query_row(
                    "SELECT MAX(sequence) FROM
                     (SELECT sequence FROM events ORDER BY sequence LIMIT ?1)",
                    [BATCH],
                    |row| row.get(0),
                )
                .optional()?
                .flatten();

            if let Some(through) = through {
                removed +=
                    connection.execute("DELETE FROM events WHERE sequence <= ?1", [through])?;
            }
        }

        Ok(removed)
    }
}

fn used_bytes(connection: &Connection) -> Result<u64> {
    let measure = |pragma: &str| {
        connection
            .query_row(pragma, [], |row| row.get::<_, i64>(0))
            .map(i64::unsigned_abs)
    };
    let free = measure("PRAGMA freelist_count")?;
    let pages = measure("PRAGMA page_count")?;
    let size = measure("PRAGMA page_size")?;
    Ok(pages.saturating_sub(free).saturating_mul(size))
}
