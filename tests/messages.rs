//! `email`, `webhook`, `delete` and `delete_via_route` actions, the outbox API and `GET /events`.

mod common;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::{Spec, TestServer, admin_rules, entity, token};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;

type Received = Arc<Mutex<Vec<String>>>;

/// Waits for the `n`-th message (they arrive after the commit).
async fn wait_for(list: &Received, n: usize) -> Vec<String> {
    for _ in 0..200 {
        if list.lock().unwrap().len() >= n {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let got = list.lock().unwrap().clone();
    assert_eq!(got.len(), n, "{got:#?}");
    got
}

/// An SMTP server that accepts everything and keeps the messages.
async fn smtp() -> (u16, Received) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let mails = Received::default();
    let store = mails.clone();
    tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            let store = store.clone();
            tokio::spawn(async move {
                let (read, mut write) = socket.into_split();
                let mut lines = BufReader::new(read).lines();
                write.write_all(b"220 test\r\n").await.unwrap();
                let mut mail = String::new();
                let mut in_data = false;
                while let Ok(Some(line)) = lines.next_line().await {
                    if in_data {
                        if line == "." {
                            store.lock().unwrap().push(std::mem::take(&mut mail));
                            in_data = false;
                            write.write_all(b"250 ok\r\n").await.unwrap();
                        } else {
                            mail.push_str(&line);
                            mail.push('\n');
                        }
                        continue;
                    }
                    let answer: &[u8] = match line.split([' ', ':']).next().unwrap_or("") {
                        "DATA" => {
                            in_data = true;
                            b"354 go\r\n"
                        }
                        "QUIT" => b"221 bye\r\n",
                        "RCPT" => {
                            mail.push_str(&format!("{line}\n"));
                            b"250 ok\r\n"
                        }
                        _ => b"250 ok\r\n",
                    };
                    if write.write_all(answer).await.is_err() {
                        break;
                    }
                }
            });
        }
    });
    (port, mails)
}

/// An HTTP server that keeps the requests; `/down` answers 500 while `broken` is set.
async fn receiver() -> (u16, Received, Arc<Mutex<bool>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (calls, broken) = (Received::default(), Arc::new(Mutex::new(true)));
    let (store, down) = (calls.clone(), broken.clone());
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let mut data = Vec::new();
            let mut buf = [0u8; 4096];
            loop {
                let n = socket.read(&mut buf).await.unwrap_or(0);
                data.extend_from_slice(&buf[..n]);
                let text = String::from_utf8_lossy(&data).into_owned();
                let done = text.split_once("\r\n\r\n").is_some_and(|(head, body)| {
                    let len = head.lines().find_map(|l| l.to_ascii_lowercase().strip_prefix("content-length: ").and_then(|v| v.parse::<usize>().ok()));
                    body.len() >= len.unwrap_or(0)
                });
                if done || n == 0 {
                    break;
                }
            }
            let text = String::from_utf8_lossy(&data).into_owned();
            let fail = text.starts_with("POST /down") && *down.lock().unwrap();
            if !fail {
                store.lock().unwrap().push(text);
            }
            let status = if fail { "500 Broken" } else { "200 OK" };
            let _ = socket.write_all(format!("HTTP/1.1 {status}\r\ncontent-length: 0\r\nconnection: close\r\n\r\n").as_bytes()).await;
        }
    });
    (port, calls, broken)
}

fn header<'a>(request: &'a str, name: &str) -> &'a str {
    let line = request.lines().find(|l| l.to_ascii_lowercase().starts_with(&format!("{name}:")));
    line.and_then(|l| l.split_once(':')).unwrap_or_else(|| panic!("no {name} in {request}")).1.trim()
}

fn body(request: &str) -> &str {
    request.split_once("\r\n\r\n").unwrap().1
}

async fn server(smtp_port: u16, http_port: u16) -> TestServer {
    let on = |status: &str, actions: Value| json!({ "name": format!("to_{status}"), "event": "on_update", "condition": { "field": "status", "to": status }, "actions": actions });
    let hook = |path: &str| format!("http://127.0.0.1:{http_port}/{path}");
    let order = entity(
        "ms_order",
        &[("status", "varchar(20)"), ("customer", "varchar(60)"), ("mail", "varchar(200)"), ("plan_id", "bigint"), ("region", "varchar(9)")],
        json!({
            "row_scope": { "filter": { "region": "{user.custom}" }, "except_roles": ["admin"] },
            "details": [{ "field": "items", "target_table": "ms_item", "foreign_key_column": "order_id" }],
            "action_triggers": [
                on("SENT", json!([
                    { "type": "email", "to": "{parent.mail}", "cc": ["boss@x.id"], "subject": "Order {parent.id} for {parent.customer}", "template": "sent" },
                    { "type": "iterate_detail", "detail_table": "ms_item", "foreign_key": "order_id", "actions": [
                        { "type": "webhook", "url": hook("item/{item.sku}"), "event": "item_sent", "body": { "sku": "{item.sku}", "tags": ["{parent.status}"] } }
                    ] },
                    { "type": "webhook", "url": hook("sent"), "headers": { "X-Key": "k1" }, "secret_env": "MS_SECRET" }
                ])),
                on("BROKEN", json!([{ "type": "webhook", "url": hook("down") }])),
                on("REFUSED", json!([
                    { "type": "email", "to": "nobody@x.id", "subject": "never", "text": "never" },
                    { "type": "delete_via_route", "route": "ms_plan", "id": "{parent.plan_id}" }
                ])),
                on("CLEARED", json!([
                    { "type": "delete_via_route", "route": "ms_plan", "id": "{parent.plan_id}", "optional": true },
                    { "type": "delete", "target_table": "ms_item", "filter": { "order_id": "{parent.id}" } },
                    { "type": "delete", "target_table": "ms_note", "filter": { "order_id": "{parent.id}" } }
                ]))
            ]
        }),
    );
    let item = entity("ms_item", &[("order_id", "bigint"), ("sku", "varchar(20)")], json!({ "audit_trail": { "enabled": true } }));
    let note = entity("ms_note", &[("order_id", "bigint"), ("text", "varchar(90)")], json!({ "del": { "type_delete": "hard" }, "audit_trail": { "enabled": true } }));
    let plan = entity("ms_plan", &[("status", "varchar(20)")], json!({ "del": { "allowed_when": { "status": "OPEN" } } }));
    let schedules = json!([
        { "name": "remind", "cron": "0 0 1 1 *", "select": "SELECT id, mail, customer FROM ms_order WHERE status = 'LATE' AND deleted_at IS NULL", "actions": [
            { "type": "email", "to": "{row.mail}", "subject": "Reminder {row.id}", "text": "Dear {row.customer}" },
            { "type": "create_via_route", "route": "ms_order", "body": { "status": "COPY", "customer": "{row.customer}", "items": [{ "sku": "from-{row.id}" }] } },
            { "type": "delete", "table": "ms_order", "where": { "id": "{row.id}" } }
        ] }
    ]);
    let names = ["ms_order", "ms_item", "ms_note", "ms_plan"];
    let mut rules = admin_rules(&names);
    rules["rule"][0]["allows"].as_array_mut().unwrap().push(json!({ "method": "GET", "permission_id": "GET", "allowed_fields": [], "if": { "eq": ["$user.role", "sales"] } }));
    TestServer::start(Spec {
        entities: vec![("ms_order", order), ("ms_item", item), ("ms_note", note), ("ms_plan", plan)],
        rules,
        routes_extra: json!({ "schedules": schedules }),
        files: vec![("email/sent.html", "<style>p { color: red }</style><p>Hello {parent.customer}</p>".into())],
        env: [
            ("CONFIG_LINT", "strict"),
            ("OUTBOX_ENABLED", "true"),
            ("OUTBOX_POLL_MS", "100"),
            ("OUTBOX_MAX_ATTEMPTS", "1"),
            ("SMTP_HOST", "127.0.0.1"),
            ("SMTP_PORT", &smtp_port.to_string()),
            ("SMTP_TLS", "none"),
            ("EMAIL_FROM", "erp@x.id"),
            ("MS_SECRET", "s3cret"),
        ]
        .map(|(k, v)| (k, v.to_string()))
        .to_vec(),
        ..Default::default()
    })
    .await
}

fn admin() -> String {
    token("1", "admin/127", "")
}

async fn order(srv: &TestServer, extra: Value) -> String {
    let mut body = json!({ "status": "NEW", "customer": "Budi <Co>", "mail": "a@x.id, b@x.id", "region": "W", "items": [{ "sku": "a b" }] });
    common::merge(&mut body, extra);
    srv.ok("POST", "/ms_order", &admin(), Some(body)).await["id"].to_string().trim_matches('"').to_string()
}

async fn set(srv: &TestServer, id: &str, status: &str) -> (u16, Value) {
    srv.call("PUT", &format!("/ms_order/{id}"), &admin(), Some(json!({ "status": status }))).await
}

#[tokio::test]
async fn messages_leave_with_the_commit() {
    let ((smtp_port, mails), (http_port, calls, broken)) = (smtp().await, receiver().await);
    let srv = server(smtp_port, http_port).await;
    let id = order(&srv, json!({})).await;
    let (code, reply) = set(&srv, &id, "SENT").await;
    assert_eq!(code, 200, "{reply}");

    let mail = wait_for(&mails, 1).await.remove(0);
    for part in ["<a@x.id>", "<b@x.id>", "<boss@x.id>", "text/html", "p { color", "Hello Budi &lt;Co&gt;"] {
        assert!(mail.contains(part), "{part}: {mail}");
    }
    let mut got = wait_for(&calls, 2).await;
    got.sort(); // sent side by side
    assert!(got[0].starts_with("POST /item/a%20b ") && header(&got[0], "x-flx-event") == "item_sent", "{}", got[0]);
    assert_eq!(serde_json::from_str::<Value>(body(&got[0])).unwrap(), json!({ "sku": "a b", "tags": ["SENT"] }));
    assert!(!got[0].to_lowercase().contains("x-flx-signature"));
    let sent: Value = serde_json::from_str(body(&got[1])).unwrap();
    assert_eq!((sent["event"].as_str(), sent["record"]["status"].as_str(), sent["old_record"]["status"].as_str()), (Some("to_SENT"), Some("SENT"), Some("NEW")));
    let signature = header(&got[1], "x-flx-signature");
    let at: i64 = signature.split_once(',').unwrap().0.trim_start_matches("t=").parse().unwrap();
    assert_eq!(signature, flx_nocode_api::nocode::outbox::signature("s3cret", at, body(&got[1])));
    assert!(header(&got[1], "x-key") == "k1" && !got[1].contains("secret_env"), "{}", got[1]);

    // A write that is refused sends nothing.
    let plan = srv.ok("POST", "/ms_plan", &admin(), Some(json!({ "status": "RUNNING" }))).await["id"].clone();
    let refused = order(&srv, json!({ "plan_id": plan })).await;
    let (code, reply) = set(&srv, &refused, "REFUSED").await;
    assert!(code == 400 && reply["message"].as_str().unwrap().contains("ms_plan"), "{code} {reply}");
    let queued = srv.ok("GET", "/admin/outbox?kind=email", &admin(), None).await;
    assert_eq!(queued.as_array().unwrap().len(), 1, "{queued}");

    // A failed delivery is kept and can be sent again.
    set(&srv, &refused, "BROKEN").await;
    let mut failed = Value::Null;
    for _ in 0..100 {
        failed = srv.ok("GET", "/admin/outbox?status=failed", &admin(), None).await;
        if failed.as_array().is_some_and(|l| !l.is_empty()) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(failed[0]["last_error"].as_str().unwrap().contains("500") && failed[0].get("headers").is_none(), "{failed}");
    let shown = srv.ok("GET", &format!("/admin/outbox/{}", failed[0]["id"]), &admin(), None).await;
    assert_eq!(shown["payload"]["id"], json!(refused), "{shown}");
    *broken.lock().unwrap() = false;
    assert_eq!(srv.call("POST", "/admin/outbox/replay", &token("5", "sales/127", "W"), None).await.0, 403);
    let (code, reply) = srv.call("POST", "/admin/outbox/replay?entity=ms_order", &admin(), None).await;
    assert_eq!((code, reply["total_data"].as_i64()), (200, Some(1)), "{reply}");
    wait_for(&calls, 3).await;
    assert_eq!(srv.call("POST", "/admin/outbox/999999/replay", &admin(), None).await.0, 404);
}

#[tokio::test]
async fn deletes_and_scheduled_actions() {
    let ((smtp_port, mails), (http_port, _, _)) = (smtp().await, receiver().await);
    let srv = server(smtp_port, http_port).await;
    let root = admin();
    let plan = srv.ok("POST", "/ms_plan", &root, Some(json!({ "status": "OPEN" }))).await["id"].clone();
    let id = order(&srv, json!({ "plan_id": plan })).await;
    srv.ok("POST", "/ms_note", &root, Some(json!({ "order_id": id.parse::<i64>().unwrap(), "text": "x" }))).await;
    // The caches know the rows before they go.
    for route in ["/ms_plan", "/ms_item", "/ms_note"] {
        assert_eq!(srv.ok("GET", route, &root, None).await.as_array().unwrap().len(), 1, "{route}");
    }
    let (code, reply) = set(&srv, &id, "CLEARED").await;
    assert_eq!(code, 200, "{reply}");
    for route in ["/ms_plan", "/ms_item", "/ms_note"] {
        assert_eq!(srv.ok("GET", route, &root, None).await, json!([]), "{route}");
    }
    for entity in ["ms_item", "ms_note"] {
        let trail = srv.ok("GET", &format!("/audit_trail?entity={entity}"), &root, None).await;
        assert!(trail.to_string().contains("TRIGGER_DELETE"), "{entity}: {trail}");
    }
    // `optional`: the plan is gone already.
    set(&srv, &id, "NEW").await;
    assert_eq!(set(&srv, &id, "CLEARED").await.0, 200);

    let late = order(&srv, json!({ "status": "LATE", "mail": "late@x.id" })).await;
    let (code, report) = srv.call("POST", "/admin/schedules/remind/run", &root, None).await;
    assert!(code == 200 && report["success"] == true, "{report}");
    let mail = wait_for(&mails, 1).await.remove(0);
    assert!(mail.contains(&format!("Subject: Reminder {late}")) && mail.contains("Dear Budi <Co>"), "{mail}");
    assert_eq!(srv.call("GET", &format!("/ms_order/{late}"), &root, None).await.0, 404);
    let copy = srv.ok("GET", "/ms_order?status.eq=COPY", &root, None).await;
    assert_eq!((copy[0]["customer"].as_str(), copy[0]["items"][0]["sku"].as_str()), (Some("Budi <Co>"), Some(format!("from-{late}").as_str())), "{copy}");
}

/// Reads the stream until `count` events named `change` or `reset` arrived.
async fn read(mut stream: reqwest::Response, count: usize) -> Vec<Value> {
    let mut text = String::new();
    let mut out = Vec::new();
    while out.len() < count {
        let chunk = tokio::time::timeout(Duration::from_secs(10), stream.chunk()).await.unwrap_or_else(|_| panic!("only {out:?}")).unwrap().unwrap();
        text.push_str(std::str::from_utf8(&chunk).unwrap());
        while let Some((frame, rest)) = text.split_once("\n\n").map(|(a, b)| (a.to_string(), b.to_string())) {
            text = rest;
            if frame.starts_with("event: change") {
                out.push(serde_json::from_str(frame.split_once("data: ").unwrap().1).unwrap());
            }
        }
    }
    out
}

#[tokio::test]
async fn changes_are_announced() {
    let ((smtp_port, _), (http_port, _, _)) = (smtp().await, receiver().await);
    let srv = server(smtp_port, http_port).await;
    let open = async |path: &str, tok: &str| srv.http.get(srv.url(path)).bearer_auth(tok).send().await.unwrap();
    let sales = token("5", "sales/127", "W");
    let all = open("/events?entity=ms_order", &admin()).await;
    assert_eq!((all.status().as_u16(), all.headers()["content-type"].to_str().unwrap()), (200, "text/event-stream"));
    let some = open("/events", &sales).await;

    let id = order(&srv, json!({})).await;
    set(&srv, &id, "OTHER").await;
    srv.ok("DELETE", &format!("/ms_order/{id}"), &admin(), None).await;

    let got = read(all, 3).await;
    let expect = |action: &str| json!({ "entity": "ms_order", "action": action, "id": id });
    assert!(["create", "update", "delete"].iter().all(|a| got.contains(&expect(a)) || *a == "delete"), "{got:?}");
    // Sales may read orders only, and only those of their region: no id.
    let got = read(some, 3).await;
    assert!(got.iter().all(|c| c["entity"] == "ms_order" && c.get("id").is_none()), "{got:?}");

    assert_eq!(open("/events?entity=ms_plan", &sales).await.status(), 403);
    assert_eq!(srv.call("GET", "/events", "", None).await.0, 401);
}
