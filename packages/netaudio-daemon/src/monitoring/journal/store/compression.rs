use anyhow::{bail, ensure, Context, Result};
use rusqlite::types::ValueRef;
use rusqlite::{params, Connection, OptionalExtension};
use serde::de::DeserializeOwned;
use serde::Serialize;
use std::borrow::Cow;
use std::time::Duration;

const BATCH: i64 = 500;
pub const EVENTS: Stored = Stored {
    key: "event_storage",
    row: "sequence",
    table: "events",
    value: "event",
};
pub const ISSUES: Stored = Stored {
    key: "issue_storage",
    row: "identifier",
    table: "native_monitoring_issues",
    value: "record",
};
const LEVEL: i32 = 3;
pub const PAGE_BYTES: usize = 32 * 1024 * 1024;
const START_ALLOWANCE: Duration = Duration::from_secs(120);
const STORAGE: &str = "zstd";

pub struct Stored {
    key: &'static str,
    row: &'static str,
    table: &'static str,
    value: &'static str,
}

pub fn compressed<T: Serialize>(event: &T) -> Result<Vec<u8>> {
    Ok(zstd::bulk::compress(&serde_json::to_vec(event)?, LEVEL)?)
}

pub fn expanded(stored: ValueRef<'_>) -> Result<Cow<'_, [u8]>> {
    match stored {
        ValueRef::Blob(record) => Ok(Cow::Owned(zstd::stream::decode_all(record)?)),
        ValueRef::Text(record) => Ok(Cow::Borrowed(record)),
        _ => bail!("invalid stored monitoring record"),
    }
}

pub fn initialize(connection: &mut Connection, stored: &Stored) -> Result<bool> {
    let Stored {
        key,
        row,
        table,
        value,
    } = stored;
    let storage: Option<String> = connection
        .query_row(
            "SELECT value FROM native_journal_state WHERE key = ?1",
            [key],
            |row| row.get(0),
        )
        .optional()?;

    if let Some(storage) = storage {
        ensure!(
            storage == STORAGE,
            "unsupported saved event storage {storage}"
        );
        return Ok(false);
    }

    let mut position = 0_i64;
    let mut released = 0_usize;
    let mut rewritten = 0_usize;

    loop {
        crate::runtime::extend_start_deadline(START_ALLOWANCE);
        let transaction = connection.transaction()?;
        let batch = {
            let mut statement = transaction.prepare_cached(&format!(
                "SELECT {row}, {value} FROM {table}
                 WHERE {row} > ?1 AND typeof({value}) = 'text' ORDER BY {row} LIMIT ?2"
            ))?;
            let rows = statement.query_map(params![position, BATCH], |row| {
                Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
            })?;
            rows.collect::<Result<Vec<_>, _>>()?
        };

        if batch.is_empty() {
            transaction.execute(
                "INSERT INTO native_journal_state VALUES (?1, ?2)",
                params![key, STORAGE],
            )?;
            transaction.commit()?;
            break;
        }

        {
            let mut update = transaction
                .prepare_cached(&format!("UPDATE {table} SET {value} = ?1 WHERE {row} = ?2"))?;

            for (identifier, stored) in batch {
                position = identifier;
                let record = zstd::bulk::compress(stored.as_bytes(), LEVEL)?;
                released += stored.len().saturating_sub(record.len());
                rewritten += 1;
                update.execute(params![record, identifier])?;
            }
        }

        transaction.commit()?;
    }

    if rewritten != 0 {
        tracing::info!(
            records = rewritten,
            bytes = released,
            table,
            "stored journal records compressed"
        );
    }

    Ok(rewritten != 0)
}

pub fn restored<T: DeserializeOwned>(stored: ValueRef<'_>) -> Result<T> {
    serde_json::from_slice(&expanded(stored)?).context("invalid stored monitoring record")
}
