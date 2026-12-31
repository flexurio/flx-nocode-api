use anyhow::{anyhow, Result};
use chrono::Utc;
use lettre::message::header::ContentType;
use lettre::message::{Attachment, Mailbox, Message, MultiPart, SinglePart};
use lettre::transport::smtp::authentication::Credentials;
use lettre::{AsyncSmtpTransport, AsyncTransport, Tokio1Executor};
use rand::RngExt;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::sync::Arc;

use crate::log::log_output;
use crate::metrics::METRICS;
use crate::nocode::stream_worker::{self, Gauges, Outcome, Settings};

/// A single file attached to an outgoing email.
///
/// `content_base64` holds the raw file bytes encoded as base64 so the payload
/// can be safely serialized to JSON and stored in Redis. The consumer decodes
/// it back to bytes before sending.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EmailAttachment {
    /// File name shown to the recipient, e.g. "invoice.pdf".
    pub filename: String,
    /// MIME type, e.g. "application/pdf". Defaults to octet-stream when empty.
    #[serde(default)]
    pub content_type: String,
    /// File bytes encoded as base64.
    pub content_base64: String,
}

impl EmailAttachment {
    /// Build an attachment from raw bytes, encoding them to base64.
    #[allow(dead_code)] // public producer API, called from feature code
    pub fn from_bytes(filename: impl Into<String>, content_type: impl Into<String>, bytes: &[u8]) -> Self {
        use base64::Engine;
        Self {
            filename: filename.into(),
            content_type: content_type.into(),
            content_base64: base64::engine::general_purpose::STANDARD.encode(bytes),
        }
    }
}

/// An email-send job placed on the Redis queue. A separate worker pops these
/// and performs the actual SMTP/provider delivery.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EmailJob {
    /// Primary recipients.
    pub to: Vec<String>,
    /// Carbon-copy recipients.
    #[serde(default)]
    pub cc: Vec<String>,
    pub subject: String,
    /// Email body. May be plain text or HTML depending on `is_html`.
    pub content_email: String,
    #[serde(default)]
    pub is_html: bool,
    #[serde(default)]
    pub attachments: Vec<EmailAttachment>,
    pub enqueued_at: String,
}

#[allow(dead_code)] // builder helpers are public producer API, called from feature code
impl EmailJob {
    /// Legacy Redis list key (pre-Streams); drained into the stream at boot.
    pub fn queue_key() -> String {
        std::env::var("EMAIL_QUEUE_KEY").unwrap_or_else(|_| "flx:email:default".into())
    }

    /// Redis Stream the email workers consume from (`EMAIL_QUEUE_STREAM`).
    pub fn stream_key() -> String {
        std::env::var("EMAIL_QUEUE_STREAM").unwrap_or_else(|_| "flx:email:stream".into())
    }

    pub fn group() -> String {
        "flx-mailers".into()
    }

    /// Dead-letter stream key for permanently failed email jobs.
    pub fn dlq_key() -> String {
        std::env::var("EMAIL_QUEUE_DLQ_KEY").unwrap_or_else(|_| "flx:email:dlq".into())
    }

    pub fn queue() -> crate::nocode::stream_queue::StreamQueue {
        crate::nocode::stream_queue::StreamQueue::new(Self::stream_key(), Self::group(), Self::dlq_key())
    }

    /// Convenience constructor for a simple email with no attachments.
    pub fn new(
        to: Vec<String>,
        cc: Vec<String>,
        subject: impl Into<String>,
        content_email: impl Into<String>,
    ) -> Self {
        Self {
            to,
            cc,
            subject: subject.into(),
            content_email: content_email.into(),
            is_html: false,
            attachments: Vec::new(),
            enqueued_at: Utc::now().to_rfc3339(),
        }
    }

    /// Mark the body as HTML.
    pub fn html(mut self) -> Self {
        self.is_html = true;
        self
    }

    /// Attach a file (raw bytes are base64-encoded internally).
    pub fn with_attachment(
        mut self,
        filename: impl Into<String>,
        content_type: impl Into<String>,
        bytes: &[u8],
    ) -> Self {
        self.attachments
            .push(EmailAttachment::from_bytes(filename, content_type, bytes));
        self
    }
}

/// Push an email job to the Redis list (LPUSH) and return the new queue length.
///
/// Callable from anywhere in the project — it lazily resolves the shared Redis
/// client via [`crate::database::redis::get_manager`]. Applies optional
/// backpressure (`EMAIL_QUEUE_MAX_LEN`) and retries transient push failures
/// (`EMAIL_QUEUE_ENQUEUE_RETRY`).
#[allow(dead_code)] // public producer API, called from feature code
pub async fn enqueue_email(job: &EmailJob) -> Result<i64> {
    if job.to.is_empty() {
        return Err(anyhow!("email job has no 'to' recipients"));
    }

    let max_len: i64 = std::env::var("EMAIL_QUEUE_MAX_LEN")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let retry_count: usize = std::env::var("EMAIL_QUEUE_ENQUEUE_RETRY")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(2);

    let payload = serde_json::to_string(job)?;
    let q = EmailJob::queue();
    let mut conn = crate::database::redis::get_connection().await?;

    for attempt in 0..=retry_count {
        if max_len > 0 {
            let cur_len: i64 = redis::cmd("XLEN").arg(EmailJob::stream_key()).query_async(&mut conn).await?;
            if cur_len >= max_len {
                return Err(anyhow!(
                    "Email queue backpressure: len={} reached max={}",
                    cur_len,
                    max_len
                ));
            }
        }

        let res: redis::RedisResult<String> = redis::cmd("XADD")
            .arg(&q.key)
            .arg("*")
            .arg("payload")
            .arg(&payload)
            .query_async(&mut conn)
            .await;
        match res {
            Ok(_) => {
                let len: i64 = redis::cmd("XLEN").arg(&q.key).query_async(&mut conn).await.unwrap_or(0);
                return Ok(len);
            }
            Err(e) => {
                if attempt >= retry_count {
                    return Err(anyhow!(e));
                }
                let jitter_ms: u64 = rand::rng().random_range(0..=60);
                let sleep_ms = ((attempt as u64) + 1) * 120 + jitter_ms;
                tokio::time::sleep(std::time::Duration::from_millis(sleep_ms)).await;
            }
        }
    }

    Err(anyhow!("email enqueue failed unexpectedly"))
}

/// Fire-and-forget enqueue with explicit success/error logging. Use this from
/// request handlers when you don't want to await the Redis round-trip.
#[allow(dead_code)] // public producer API, called from feature code
pub fn enqueue_email_background(job: EmailJob, source: &str) {
    let source = source.to_string();
    tokio::spawn(async move {
        let to = job.to.join(",");
        match enqueue_email(&job).await {
            Ok(queue_len) => {
                log_output(
                    "EMAIL",
                    "ENQUEUE-OK",
                    source.as_str(),
                    format!("to=[{}] subject='{}' queued (len={})", to, job.subject, queue_len),
                    true,
                );
            }
            Err(e) => {
                log_output(
                    "EMAIL",
                    "ENQUEUE-ERR",
                    source.as_str(),
                    format!("to=[{}] subject='{}' failed: {}", to, job.subject, e),
                    false,
                );
            }
        }
    });
}

// ─────────────────────────────────────────────────────────────────────────────
// Consumer side: pop EmailJob from Redis and deliver via SMTP (lettre).
// ─────────────────────────────────────────────────────────────────────────────

type SmtpTransport = AsyncSmtpTransport<Tokio1Executor>;

/// Build the shared async SMTP transport from environment configuration.
///
/// Env: `SMTP_HOST` (required), `SMTP_PORT` (default 587), `SMTP_USER`,
/// `SMTP_PASS`, `SMTP_TLS` = "starttls" (default) | "tls" | "none".
fn build_smtp_transport() -> Result<SmtpTransport> {
    let host = std::env::var("SMTP_HOST")
        .map_err(|_| anyhow!("SMTP_HOST is not set; e-mails cannot be sent"))?;
    let port: u16 = std::env::var("SMTP_PORT")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(587);
    let tls_mode = std::env::var("SMTP_TLS").unwrap_or_else(|_| "starttls".into());

    let mut builder = match tls_mode.to_lowercase().as_str() {
        // Implicit TLS (usually port 465).
        "tls" | "ssl" | "implicit" => SmtpTransport::relay(&host)
            .map_err(|e| anyhow!("SMTP relay (tls) build failed: {}", e))?,
        // Plaintext / no encryption (dev only).
        "none" | "plain" | "off" => SmtpTransport::builder_dangerous(&host),
        // STARTTLS (usually port 587) — default.
        _ => SmtpTransport::starttls_relay(&host)
            .map_err(|e| anyhow!("SMTP starttls relay build failed: {}", e))?,
    };

    builder = builder.port(port);

    if let (Ok(user), Ok(pass)) = (std::env::var("SMTP_USER"), std::env::var("SMTP_PASS"))
        && !user.is_empty()
    {
        builder = builder.credentials(Credentials::new(user, pass));
    }

    Ok(builder.build())
}

/// Convert an [`EmailJob`] into a fully-formed lettre [`Message`], decoding any
/// base64 attachments back to bytes and assembling a MIME multipart when needed.
fn build_message(job: &EmailJob) -> Result<Message> {
    use base64::Engine;

    let from_raw = std::env::var("EMAIL_FROM")
        .map_err(|_| anyhow!("EMAIL_FROM not set; required as sender address"))?;
    let from: Mailbox = from_raw
        .parse()
        .map_err(|e| anyhow!("Invalid EMAIL_FROM '{}': {}", from_raw, e))?;

    let mut builder = Message::builder().from(from).subject(&job.subject);

    for addr in &job.to {
        let mbox: Mailbox = addr
            .parse()
            .map_err(|e| anyhow!("Invalid 'to' address '{}': {}", addr, e))?;
        builder = builder.to(mbox);
    }
    for addr in &job.cc {
        let mbox: Mailbox = addr
            .parse()
            .map_err(|e| anyhow!("Invalid 'cc' address '{}': {}", addr, e))?;
        builder = builder.cc(mbox);
    }

    // Body part — HTML or plain text.
    let body_part = if job.is_html {
        SinglePart::html(job.content_email.clone())
    } else {
        SinglePart::plain(job.content_email.clone())
    };

    let message = if job.attachments.is_empty() {
        builder
            .singlepart(body_part)
            .map_err(|e| anyhow!("Build email body failed: {}", e))?
    } else {
        let mut multipart = MultiPart::mixed().singlepart(body_part);
        for att in &job.attachments {
            let bytes = base64::engine::general_purpose::STANDARD
                .decode(att.content_base64.as_bytes())
                .map_err(|e| anyhow!("Decode attachment '{}' failed: {}", att.filename, e))?;
            let ct_raw = if att.content_type.is_empty() {
                "application/octet-stream"
            } else {
                att.content_type.as_str()
            };
            let content_type = ContentType::parse(ct_raw)
                .map_err(|e| anyhow!("Invalid content-type '{}': {}", ct_raw, e))?;
            multipart = multipart
                .singlepart(Attachment::new(att.filename.clone()).body(bytes, content_type));
        }
        builder
            .multipart(multipart)
            .map_err(|e| anyhow!("Build multipart email failed: {}", e))?
    };

    Ok(message)
}

/// Why a message was not sent.
struct Failure {
    error: String,
    /// The server is away or asked for patience.
    passing: bool,
}

async fn send_once(transport: &SmtpTransport, job: &EmailJob) -> std::result::Result<(), Failure> {
    let message = build_message(job).map_err(|e| Failure { error: e.to_string(), passing: false })?;
    let sent = transport.send(message).await;
    sent.map(|_| ()).map_err(|e| Failure { passing: !e.is_permanent(), error: format!("SMTP send failed: {}", e) })
}

/// Send one message now (the outbox worker, which does its own retries). SMTP settings are read once.
pub async fn deliver(job: &EmailJob) -> Result<()> {
    static TRANSPORT: once_cell::sync::OnceCell<SmtpTransport> = once_cell::sync::OnceCell::new();
    let transport = TRANSPORT.get_or_try_init(build_smtp_transport)?;
    send_once(transport, job).await.map_err(|f| anyhow!(f.error))
}

/// Send one queued message. What the server refuses for good is not repeated.
async fn run_job(transport: Arc<SmtpTransport>, retry_max: u32, payload: String) -> Outcome {
    let job = match serde_json::from_str::<EmailJob>(&payload) {
        Ok(j) => j,
        Err(e) => return Outcome::Dead { error: format!("invalid email payload: {}", e), record: json!({ "raw": payload }) },
    };
    let mut attempt = 0;
    loop {
        let failure = match send_once(&transport, &job).await {
            Ok(()) => {
                log_output("EMAIL", "SEND-OK", "worker", format!("to=[{}] subject='{}'", job.to.join(","), job.subject), true);
                return Outcome::Done;
            }
            Err(f) => f,
        };
        if !failure.passing || attempt >= retry_max {
            log_output("EMAIL", "SEND-ERR", "worker", format!("to=[{}] subject='{}': {}", job.to.join(","), job.subject, failure.error), false);
            return Outcome::Dead { error: failure.error, record: json!({ "subject": job.subject, "to": job.to, "job": job }) };
        }
        attempt += 1;
        let jitter: u64 = rand::rng().random_range(0..=250);
        // In steps, so that a stopping process does not wait for it.
        let until = std::time::Instant::now() + std::time::Duration::from_millis((500u64 << attempt.min(7)).min(60_000) + jitter);
        while std::time::Instant::now() < until {
            if crate::shutdown::is_shutting_down() {
                return Outcome::Later;
            }
            tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        }
    }
}

/// Start the workers that send queued e-mails (`EMAIL_CONCURRENCY`, default 2; repetitions
/// `EMAIL_EXEC_RETRY_MAX`, default 8, about three minutes).
pub fn start_email_consumer() {
    // Validate SMTP config up front so misconfiguration is loud, not silent.
    let transport = match build_smtp_transport() {
        Ok(t) => Arc::new(t),
        Err(e) => {
            log_output("ERROR", "EMAIL", "email-consumer", e.to_string(), true);
            return;
        }
    };
    let number = |name: &str, default: usize| std::env::var(name).ok().and_then(|s| s.parse().ok()).unwrap_or(default);
    let retry_max = number("EMAIL_EXEC_RETRY_MAX", 8) as u32;
    let settings = Settings {
        name: "EMAIL",
        queue: EmailJob::queue(),
        workers: number("EMAIL_CONCURRENCY", 2),
        batch: 8,
        claim_idle_ms: 120_000,
        legacy: (EmailJob::queue_key(), None),
    };
    let gauges = Gauges { len: &METRICS.email_queue_len, pending: &METRICS.email_queue_pending, dead: &METRICS.email_queue_dead };
    stream_worker::start(settings, gauges, move |payload| run_job(transport.clone(), retry_max, payload));
}
