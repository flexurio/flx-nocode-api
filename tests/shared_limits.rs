//! `RATE_LIMIT_REDIS`: replicas count together. Needs `redis-server` in the PATH; skipped without.

mod common;

use std::process::{Child, Command, Stdio};

use common::{Spec, TestServer, entity, token};
use serde_json::json;

struct Redis(Child);

impl Drop for Redis {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

async fn redis(port: u16) -> Option<Redis> {
    let args = ["--port", &port.to_string(), "--bind", "127.0.0.1", "--save", "", "--appendonly", "no"];
    let child = Command::new("redis-server").args(args).stdout(Stdio::null()).stderr(Stdio::null()).spawn().ok()?;
    let redis = Redis(child);
    for _ in 0..100 {
        if tokio::net::TcpStream::connect(("127.0.0.1", port)).await.is_ok() {
            return Some(redis);
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    panic!("redis-server does not listen on {port}");
}

#[tokio::test]
async fn replicas_share_the_limits() {
    let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let Some(redis) = redis(port).await else {
        eprintln!("skipped: no redis-server");
        return;
    };
    let replica = || {
        let env = [("REDIS_HOST", "127.0.0.1".to_string()), ("REDIS_PORT", port.to_string()), ("RATE_LIMIT_REDIS", "true".into()), ("RATE_LIMIT_VERIFY_PASSWORD_PER_MIN", "4".into())];
        TestServer::start(Spec { entities: vec![("limited", entity("limited", &[("code", "varchar(20)")], json!({})))], env: env.to_vec(), routes_extra: json!({ "routes": ["limited", "flx_users", "flx_roles"] }), ..Default::default() })
    };
    let (a, b) = (replica().await, replica().await);
    let caller = token("1", "admin/127", "");
    let attempt = |srv: &'static str| {
        let (srv, caller) = (if srv == "a" { &a } else { &b }, &caller);
        async move { srv.call("POST", "/auth/verify-password", caller, Some(json!({ "password": "wrong", "meaning": "approve" }))).await.0 }
    };
    // Stay clear of the change of the minute, where counting starts again.
    let left = 60 - chrono::Utc::now().timestamp() % 60;
    if left < 15 {
        tokio::time::sleep(std::time::Duration::from_secs(left as u64 + 1)).await;
    }
    for srv in ["a", "b", "a", "b"] {
        assert_eq!(attempt(srv).await, 401, "{srv}");
    }
    assert_eq!((attempt("a").await, attempt("b").await), (429, 429));

    // Without Redis each one goes on by itself.
    drop(redis);
    assert_eq!(attempt("b").await, 401);
    assert_eq!(a.call("GET", "/limited", &caller, None).await.0, 200);
}
