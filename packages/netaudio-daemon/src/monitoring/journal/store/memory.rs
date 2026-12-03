use anyhow::{Context, Result};
use rusqlite::Connection;
use std::path::Path;
use std::time::Duration;

pub const INVENTORY: &str = "inventory";
const START_ALLOWANCE: Duration = Duration::from_secs(600);

pub fn open(path: &Path, kept: &[&str]) -> Result<Connection> {
    let connection = Connection::open_in_memory()?;
    connection.execute(
        &format!("ATTACH DATABASE ?1 AS {INVENTORY}"),
        [path
            .to_str()
            .context("event journal path must be valid UTF-8")?],
    )?;
    connection.pragma_update(None, "foreign_keys", "OFF")?;
    connection.pragma_update(None, "temp_store", "MEMORY")?;
    let stale = {
        let mut statement = connection.prepare(&format!(
            "SELECT name FROM {INVENTORY}.sqlite_master
             WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
        ))?;
        let names = statement.query_map([], |row| row.get::<_, String>(0))?;
        names
            .collect::<Result<Vec<_>, _>>()?
            .into_iter()
            .filter(|name| !kept.contains(&name.as_str()))
            .collect::<Vec<_>>()
    };

    if !stale.is_empty() {
        crate::runtime::extend_start_deadline(START_ALLOWANCE);

        for table in &stale {
            connection.execute_batch(&format!("DROP TABLE {INVENTORY}.\"{table}\""))?;
        }

        connection.execute_batch(&format!(
            "VACUUM {INVENTORY}; PRAGMA {INVENTORY}.wal_checkpoint(TRUNCATE);"
        ))?;
        tracing::info!("saved journal removed from disk; the journal is kept in memory");
    }

    Ok(connection)
}
