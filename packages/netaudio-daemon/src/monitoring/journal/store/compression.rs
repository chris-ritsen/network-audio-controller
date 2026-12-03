use anyhow::{bail, ensure, Context, Result};
use rusqlite::types::ValueRef;
use rusqlite::{params, Connection, OptionalExtension};
use serde::de::DeserializeOwned;
use serde::Serialize;
use std::time::Duration;

const BATCH: i64 = 500;
const LEVEL: i32 = 3;
const START_ALLOWANCE: Duration = Duration::from_secs(120);
const STORAGE: &str = "zstd";
const STORAGE_KEY: &str = "event_storage";

pub fn compressed<T: Serialize>(event: &T) -> Result<Vec<u8>> {
    Ok(zstd::bulk::compress(&serde_json::to_vec(event)?, LEVEL)?)
}

pub fn initialize(connection: &mut Connection) -> Result<bool> {
    let storage: Option<String> = connection
        .query_row(
            "SELECT value FROM native_journal_state WHERE key = ?1",
            [STORAGE_KEY],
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
            let mut statement = transaction.prepare_cached(
                "SELECT sequence, event FROM events
                 WHERE sequence > ?1 AND typeof(event) = 'text' ORDER BY sequence LIMIT ?2",
            )?;
            let rows = statement.query_map(params![position, BATCH], |row| {
                Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
            })?;
            rows.collect::<Result<Vec<_>, _>>()?
        };

        if batch.is_empty() {
            transaction.execute(
                "INSERT INTO native_journal_state VALUES (?1, ?2)",
                params![STORAGE_KEY, STORAGE],
            )?;
            transaction.commit()?;
            break;
        }

        {
            let mut update =
                transaction.prepare_cached("UPDATE events SET event = ?1 WHERE sequence = ?2")?;

            for (sequence, stored) in batch {
                position = sequence;
                let record = zstd::bulk::compress(stored.as_bytes(), LEVEL)?;
                released += stored.len().saturating_sub(record.len());
                rewritten += 1;
                update.execute(params![record, sequence])?;
            }
        }

        transaction.commit()?;
    }

    if rewritten != 0 {
        tracing::info!(
            events = rewritten,
            bytes = released,
            "stored journal events compressed"
        );
    }

    Ok(rewritten != 0)
}

pub fn restored<T: DeserializeOwned>(stored: ValueRef<'_>) -> Result<T> {
    match stored {
        ValueRef::Blob(record) => serde_json::from_slice(&zstd::stream::decode_all(record)?),
        ValueRef::Text(record) => serde_json::from_slice(record),
        _ => bail!("invalid stored monitoring event"),
    }
    .context("invalid stored monitoring event")
}
