//! `RATE_LIMIT_REDIS`: replicas count together. Needs `redis-server` in the PATH; skipped without.

mod common;

use common::{Spec, TestServer, entity, free_port, redis, token};
use serde_json::json;

#[tokio::test]
async fn replicas_share_the_limits() {
    let port = free_port();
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
