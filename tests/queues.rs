//! The write queue on Redis: finished jobs leave it, refused ones are set aside and can be sent
//! again, and Redis may come up after the server. Needs `redis-server` in the PATH; skipped without.

mod common;

use std::time::Duration;

use common::{Spec, TestServer, entity, free_port, redis, token};
use serde_json::{Value, json};

fn admin() -> String {
    token("1", "admin/127", "")
}

async fn server(port: u16) -> TestServer {
    let env = [("REDIS_HOST", "127.0.0.1"), ("WRITE_QUEUE_ENABLED", "true"), ("WRITE_CONCURRENCY", "2"), ("WRITE_CLAIM_IDLE_MS", "1000")];
    let mut env: Vec<(&'static str, String)> = env.map(|(k, v)| (k, v.to_string())).to_vec();
    env.push(("REDIS_PORT", port.to_string()));
    TestServer::start(Spec { entities: vec![("q_item", entity("q_item", &[("code", "varchar(20)")], json!({})))], env, ..Default::default() }).await
}

/// Ask until `good`, for ten seconds.
async fn until(srv: &TestServer, path: &str, good: impl Fn(&Value) -> bool) -> Value {
    let mut last = Value::Null;
    for _ in 0..100 {
        last = srv.call("GET", path, &admin(), None).await.1;
        if good(&last["data"]) || good(&last) {
            return last;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("{path}: {last}");
}

fn write_queue(data: &Value) -> Option<(i64, i64, i64)> {
    let q = data.as_array()?.iter().find(|q| q["queue"] == "write")?;
    Some((q["waiting"].as_i64()?, q["in_progress"].as_i64()?, q["dead"].as_i64()?))
}

#[tokio::test]
async fn jobs_are_applied_or_set_aside() {
    let port = free_port();
    let Some(_redis) = redis(port).await else {
        eprintln!("skipped: no redis-server");
        return;
    };
    let srv = server(port).await;
    for i in 0..5 {
        let (code, v) = srv.call("POST", "/q_item?isqueue=true", &admin(), Some(json!({ "code": format!("c{i}") }))).await;
        assert!(code < 300, "{code} {v}");
    }
    until(&srv, "/q_item", |d| d.as_array().is_some_and(|a| a.len() == 5)).await;
    until(&srv, "/admin/queues", |d| write_queue(d) == Some((0, 0, 0))).await;

    // A refusal is final: it is set aside at once, with the reason and without the caller's token.
    srv.call("PUT", "/q_item/999?isqueue=true", &admin(), Some(json!({ "code": "x" }))).await;
    // Something that is no job at all.
    let mut conn = redis_connection(port).await;
    let _: String = ::redis::cmd("XADD").arg("flx:wq:stream").arg("*").arg("payload").arg("nonsense").query_async(&mut conn).await.unwrap();
    until(&srv, "/admin/queues", |d| write_queue(d) == Some((0, 0, 2))).await;
    let dead = srv.ok("GET", "/admin/queues/write/dead", &admin(), None).await;
    let refused = dead.as_array().unwrap().iter().find(|j| j["op"] == "PUT").unwrap();
    assert!(refused["error"].as_str().unwrap().contains("404"), "{refused}");
    assert!(refused["job"].get("claims").is_none() && refused["job"]["body"]["code"] == "x", "{refused}");
    assert_eq!(srv.call("GET", "/admin/queues/write/dead", &token("2", "clerk/1", ""), None).await.0, 403);
    let page = srv.ok("GET", &format!("/admin/queues/write/dead?limit=1&after={}", dead[0]["id"].as_str().unwrap()), &admin(), None).await;
    assert_eq!(page[0]["id"], dead[1]["id"]);

    // Once the reason is gone, the job goes through.
    common::exec_sql(&srv.db, "INSERT INTO q_item (id, code) VALUES (999, 'old')").await;
    let (_, v) = srv.call("POST", "/admin/queues/write/dead/replay", &admin(), None).await;
    assert_eq!(v["total_data"], 1, "{v}");
    until(&srv, "/q_item/999?nocache=1", |d| d[0]["code"] == "x").await;
    let left = srv.ok("GET", "/admin/queues/write/dead", &admin(), None).await;
    assert_eq!(left[0]["raw"], "nonsense", "{left}");
    let one = format!("/admin/queues/write/dead/{}", left[0]["id"].as_str().unwrap());
    srv.ok("DELETE", &one, &admin(), None).await;
    assert_eq!(srv.call("DELETE", &one, &admin(), None).await.0, 404);
    assert_eq!(srv.call("GET", "/admin/queues/none/dead", &admin(), None).await.0, 404);
    let metrics = srv.call("GET", "/metrics", &admin(), None).await.1;
    assert!(metrics.as_str().unwrap().contains("flx_worker_up{worker=\"queue-0\"} 1"), "{metrics}");
}

async fn redis_connection(port: u16) -> ::redis::aio::MultiplexedConnection {
    ::redis::Client::open(format!("redis://127.0.0.1:{port}")).unwrap().get_multiplexed_async_connection().await.unwrap()
}

#[tokio::test]
async fn a_job_of_a_dead_worker_is_taken_over_but_not_forever() {
    let port = free_port();
    let Some(_redis) = redis(port).await else { return };
    let mut conn = redis_connection(port).await;
    let job = |code: &str| json!({ "route": "q_item", "op": "Post", "body": { "code": code }, "headers": [], "enqueued_at": "t", "actor_id": "1", "claims": { "id": "1", "nm": "A", "rl": "admin/127", "cs": "", "at": 0, "exp": 0 } }).to_string();
    // Two jobs that another process took and never finished; the second one several times.
    let mut run = async |args: &[&str]| -> ::redis::Value { ::redis::cmd(args[0]).arg(&args[1..]).query_async(&mut conn).await.unwrap() };
    run(&["XGROUP", "CREATE", "flx:wq:stream", "flx-writers", "0", "MKSTREAM"]).await;
    run(&["XADD", "flx:wq:stream", "1-1", "payload", &job("once")]).await;
    run(&["XADD", "flx:wq:stream", "1-2", "payload", &job("deadly")]).await;
    run(&["XREADGROUP", "GROUP", "flx-writers", "gone", "STREAMS", "flx:wq:stream", ">"]).await;
    run(&["XCLAIM", "flx:wq:stream", "flx-writers", "gone", "0", "1-2", "RETRYCOUNT", "9"]).await;

    let srv = server(port).await;
    until(&srv, "/admin/queues", |d| write_queue(d) == Some((0, 0, 1))).await;
    let dead = srv.ok("GET", "/admin/queues/write/dead", &admin(), None).await;
    assert_eq!(dead[0]["job"]["body"]["code"], "deadly", "{dead}");
    let rows = srv.ok("GET", "/q_item", &admin(), None).await;
    assert_eq!((rows.as_array().unwrap().len(), rows[0]["code"].as_str()), (1, Some("once")), "{rows}");
}

#[tokio::test]
async fn redis_may_come_up_later() {
    let port = free_port();
    let srv = server(port).await;
    let (code, v) = srv.call("GET", "/readyz", "", None).await;
    assert_eq!((code, v["status"].as_str(), v["redis"].as_str()), (200, Some("degraded"), Some("down")), "{v}");
    srv.ok("POST", "/q_item", &admin(), Some(json!({ "code": "direct" }))).await;
    assert_eq!(srv.ok("GET", "/q_item", &admin(), None).await.as_array().unwrap().len(), 1);

    let Some(_redis) = redis(port).await else { return };
    until(&srv, "/readyz", |v| v["redis"] == "up").await;
    let (code, v) = srv.call("POST", "/q_item?isqueue=true", &admin(), Some(json!({ "code": "queued" }))).await;
    assert!(code < 300, "{code} {v}");
    until(&srv, "/q_item", |d| d.as_array().is_some_and(|a| a.len() == 2)).await;
}
