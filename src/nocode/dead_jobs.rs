//! Jobs of the Redis queues that could not be done: look at them, send them again, drop them.

use anyhow::Result;
use serde_json::{Value, json};

use crate::nocode::stream_queue::StreamQueue;

/// Most jobs that one request sends again.
const MOST: usize = 10_000;

pub fn queue(name: &str) -> Option<StreamQueue> {
    match name {
        "write" => Some(crate::nocode::consumer::WriteJob::queue()),
        "email" => Some(crate::nocode::email_queue::EmailJob::queue()),
        _ => None,
    }
}

/// How full the queues are.
pub async fn overview() -> Result<Vec<Value>> {
    let mut conn = crate::database::redis::get_connection().await?;
    let mut out = Vec::new();
    for name in ["write", "email"] {
        let q = queue(name).expect("known queue");
        out.push(json!({
            "queue": name,
            "waiting": q.len(&mut conn).await?,
            // Without a group nobody has ever worked on this queue.
            "in_progress": q.pending(&mut conn).await.unwrap_or(0),
            "dead": q.dead_len(&mut conn).await?,
        }));
    }
    Ok(out)
}

/// Dead jobs, newest first, and the `after` of the next page.
pub async fn list(q: &StreamQueue, after: Option<&str>, limit: usize) -> Result<(Vec<Value>, Option<String>)> {
    let mut conn = crate::database::redis::get_connection().await?;
    let entries = q.dead(&mut conn, after, limit).await?;
    let next = (entries.len() == limit).then(|| entries.last().map(|e| e.id.clone())).flatten();
    Ok((entries.iter().map(|e| shown(&e.id, &e.payload)).collect(), next))
}

/// A dead job without the identity it ran under and without the content of attachments.
fn shown(id: &str, payload: &str) -> Value {
    let mut record: Value = serde_json::from_str(payload).unwrap_or_else(|_| json!({ "raw": payload }));
    if let Some(job) = record.get_mut("job").and_then(Value::as_object_mut) {
        job.remove("claims");
        job.remove("headers");
        for file in job.get_mut("attachments").and_then(Value::as_array_mut).into_iter().flatten() {
            if let Some(file) = file.as_object_mut() {
                file.remove("content_base64");
            }
        }
    }
    record["id"] = id.into();
    record
}

/// Send one job again, or all. Returns how many, and how many cannot be because they were never
/// valid jobs.
pub async fn replay(q: &StreamQueue, id: Option<&str>) -> Result<(usize, usize)> {
    let mut conn = crate::database::redis::get_connection().await?;
    let (mut sent, mut unusable) = (0, 0);
    let entries = match id {
        Some(id) => q.dead_one(&mut conn, id).await?,
        None => q.dead_oldest(&mut conn, MOST).await?,
    };
    for entry in entries {
        let record: Value = serde_json::from_str(&entry.payload).unwrap_or_default();
        match record.get("job").filter(|j| j.is_object()) {
            Some(job) => {
                if q.revive(&mut conn, &entry.id, &job.to_string()).await? {
                    sent += 1;
                }
            }
            None => unusable += 1,
        }
    }
    Ok((sent, unusable))
}

/// Drop one dead job. `false` when there is none with this id.
pub async fn drop_one(q: &StreamQueue, id: &str) -> Result<bool> {
    let mut conn = crate::database::redis::get_connection().await?;
    q.forget(&mut conn, id).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_dead_job_is_shown_without_identity_and_attachments() {
        let v = shown("1-0", r#"{"error":"x","job":{"route":"r","claims":{"id":"1"},"headers":[],"attachments":[{"filename":"a.pdf","content_base64":"QQ=="}]}}"#);
        assert_eq!(v, json!({ "id": "1-0", "error": "x", "job": { "route": "r", "attachments": [{ "filename": "a.pdf" }] } }));
        assert_eq!(shown("2-0", "not json")["raw"], "not json");
    }
}
