//! Reset engine data: delete every engine row so an import can run.
//!
//! [`reset_engine_data`] deletes every row of the sync scope's tables in one transaction, then
//! sets `engine.built_in_engine` to false. It never touches `files`, custom tags, analysis,
//! library roots, other settings or the secret file. A run that fails or stops between the two
//! writes is repaired by running it again.

use std::error::Error;
use std::fmt;
use std::sync::Arc;

use soulsync_core::app_db::{AppDb, AppDbError};
use soulsync_core::secrets::SecretStore;
use soulsync_core::settings::SettingsStore;

use super::ENGINE_TABLES;
use crate::settings::{EngineSettings, EngineSettingsError};

/// What [`reset_engine_data`] reads and writes.
pub struct ResetDeps {
    pub db: Arc<AppDb>,
    pub settings: SettingsStore,
    pub secrets: Arc<dyn SecretStore>,
}

/// Rows deleted per engine table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResetEngineDataReport {
    /// One entry per table of [`ENGINE_TABLES`], in that order.
    pub rows_deleted: [(&'static str, usize); ENGINE_TABLES.len()],
}

impl Default for ResetEngineDataReport {
    fn default() -> Self {
        Self {
            rows_deleted: ENGINE_TABLES.map(|table| (table, 0)),
        }
    }
}

impl fmt::Display for ResetEngineDataReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(f, "SoulSync reset engine data report")?;
        for (table, count) in self.rows_deleted {
            writeln!(f, "{table}: {count} rows deleted")?;
        }
        write!(f, "engine.built_in_engine: off")
    }
}

/// Every refusal and failure of [`reset_engine_data`].
#[derive(Debug)]
pub enum ResetEngineDataError {
    /// Turning off the built-in engine failed.
    Settings(EngineSettingsError),
    /// An app database operation failed.
    Db(AppDbError),
}

impl From<AppDbError> for ResetEngineDataError {
    fn from(source: AppDbError) -> Self {
        Self::Db(source)
    }
}

impl fmt::Display for ResetEngineDataError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Settings(source) => write!(f, "turning off the built-in engine failed: {source}"),
            Self::Db(source) => write!(f, "{source}"),
        }
    }
}

impl Error for ResetEngineDataError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Settings(source) => Some(source),
            Self::Db(source) => Some(source),
        }
    }
}

/// Delete every engine row and turn off the built-in engine.
pub fn reset_engine_data(deps: ResetDeps) -> Result<ResetEngineDataReport, ResetEngineDataError> {
    // [`ENGINE_TABLES`] lists parents before children, so deleting in reverse order removes no
    // row by a cascade and every count is complete.
    let report = deps.db.transaction(|tx| {
        let mut report = ResetEngineDataReport::default();
        for (table, count) in report.rows_deleted.iter_mut().rev() {
            *count = tx.execute(&format!("DELETE FROM {table}"), [])?;
        }
        Ok::<_, AppDbError>(report)
    })?;
    EngineSettings::new(deps.settings, deps.secrets)
        .set_built_in_engine(false)
        .map_err(ResetEngineDataError::Settings)?;
    Ok(report)
}
