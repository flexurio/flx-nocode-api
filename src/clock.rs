//! The clock on the wall of the business (`BUSINESS_TIMEZONE`): the date in document numbers,
//! `today()`, and the dates that triggers write. Moments (`created_at`, `now()`) stay UTC.

use chrono::{DateTime, FixedOffset, Utc};
use once_cell::sync::Lazy;

use crate::nocode::scheduler::{ScheduleTz, parse_timezone};

static ZONE: Lazy<Result<ScheduleTz, String>> = Lazy::new(|| match std::env::var("BUSINESS_TIMEZONE") {
    Ok(name) if !name.trim().is_empty() => parse_timezone(&name).map_err(|e| format!("BUSINESS_TIMEZONE: {}", e)),
    _ => Ok(ScheduleTz::Local),
});

/// Is the setting usable? Asked once at startup.
pub fn check() -> Result<(), String> {
    ZONE.clone().map(|_| ())
}

pub fn business_now() -> DateTime<FixedOffset> {
    ZONE.as_ref().unwrap_or(&ScheduleTz::Local).to_local(Utc::now())
}
