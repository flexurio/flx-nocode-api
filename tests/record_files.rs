//! Columns with `file`: upload, use by a record, download with the rights of the record.

mod common;

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use common::{Spec, TestServer, admin_rules, entity, exec_sql, token};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

const PDF: &[u8] = b"%PDF-1.7\nthe contract";

fn admin() -> String {
    token("1", "admin/127", "")
}

fn clerk(branch: i64) -> String {
    common::token_with("7", "clerk/7", "", json!({ "branch_id": branch }))
}

/// Contracts with a scan, and lines with a drawing. Clerks work on the rows of their branch, and
/// `reader` does not see the scan.
fn spec(env: Vec<(&'static str, String)>) -> Spec {
    let file = |mut e: Value, column: &str, rule: Value| {
        e["columns"].as_array_mut().unwrap().iter_mut().find(|c| c["name"] == column).unwrap()["file"] = rule;
        e
    };
    let doc = entity("contract", &[("code", "varchar(20)"), ("branch_id", "bigint"), ("scan", "varchar(200)")], json!({
        "details": [{ "field": "lines", "target_table": "contract_line", "foreign_key_column": "contract_id", "update_strategy": "upsert" }]
    }));
    let line = entity("contract_line", &[("contract_id", "bigint"), ("drawing", "varchar(200)")], json!({}));
    let mut rules = admin_rules(&["contract", "contract_line"]);
    for rule in rules["rule"].as_array_mut().unwrap().iter_mut().filter(|r| r["match"].as_str().unwrap().starts_with("/contract") && !r["match"].as_str().unwrap().contains("line")) {
        for method in ["GET", "POST", "PUT"] {
            rule["allows"].as_array_mut().unwrap().push(json!({ "method": method, "permission_id": method, "allowed_fields": [], "if": { "eq": ["$user.role", "clerk"] }, "row_scope": { "branch_id": "{user.branch_id}" } }));
        }
        rule["allows"].as_array_mut().unwrap().push(json!({ "method": "GET", "permission_id": "GET", "allowed_fields": ["code"], "if": { "eq": ["$user.role", "reader"] } }));
    }
    let mut all = vec![("CONFIG_LINT", "strict".to_string())];
    all.extend(env);
    Spec {
        entities: vec![("contract", file(doc, "scan", json!({ "accept": ["pdf"] }))), ("contract_line", file(line, "drawing", json!({})))],
        rules,
        env: all,
        ..Default::default()
    }
}

fn form(parts: &[(&str, Option<&str>, &[u8])]) -> Vec<u8> {
    let mut body = Vec::new();
    for (name, file, content) in parts {
        let file = file.map(|f| format!("; filename=\"{f}\"")).unwrap_or_default();
        body.extend(format!("--flxb\r\nContent-Disposition: form-data; name=\"{name}\"{file}\r\nContent-Type: application/octet-stream\r\n\r\n").bytes());
        body.extend(*content);
        body.extend(b"\r\n");
    }
    body.extend(b"--flxb--\r\n");
    body
}

async fn send(srv: &TestServer, path: &str, tok: &str, parts: &[(&str, Option<&str>, &[u8])]) -> (u16, Value) {
    let rb = srv.http.post(srv.url(path)).bearer_auth(tok).header("content-type", "multipart/form-data; boundary=flxb").body(form(parts));
    srv.send(rb).await
}

async fn get(srv: &TestServer, path: &str, tok: &str) -> reqwest::Response {
    srv.http.get(srv.url(path)).bearer_auth(tok).send().await.unwrap()
}

#[tokio::test]
async fn files_follow_their_record() {
    let srv = TestServer::start(spec(vec![])).await;

    // First the file, then the record.
    let (code, made) = send(&srv, "/files/contract/scan", &clerk(3), &[("file", Some("Vertrag Müller.pdf"), PDF)]).await;
    assert_eq!(code, 200, "{made}");
    let key = made["data"]["key"].as_str().unwrap().to_string();
    let doc = srv.ok("POST", "/contract", &clerk(3), Some(json!({ "code": "C1", "branch_id": 3, "scan": key }))).await;
    let path = format!("/contract/{}/files/scan", doc["id"]);
    let r = get(&srv, &path, &clerk(3)).await;
    let header = |name: &str| r.headers().get(name).map(|v| v.to_str().unwrap().to_string()).unwrap_or_default();
    assert_eq!((r.status().as_u16(), header("content-type"), header("x-content-type-options")), (200, "application/pdf".into(), "nosniff".into()));
    let disposition = header("content-disposition");
    assert!(disposition.starts_with("attachment") && disposition.contains("M%C3%BCller.pdf"), "{disposition}");
    let etag = header("etag");
    assert_eq!(r.bytes().await.unwrap(), PDF);
    let again = srv.http.get(srv.url(&path)).bearer_auth(admin()).header("if-none-match", etag).send().await.unwrap();
    assert_eq!(again.status(), 304);
    let inline = get(&srv, &format!("{path}?inline=true"), &admin()).await;
    assert!(inline.headers()["content-disposition"].to_str().unwrap().starts_with("inline"));
    assert_eq!(srv.ok("GET", &format!("{path}?info=true"), &admin(), None).await["size"], PDF.len());

    // Who does not see the record or the column does not get the file.
    assert_eq!(get(&srv, &path, &clerk(4)).await.status(), 404);
    assert_eq!(get(&srv, &path, &token("8", "reader/1", "")).await.status(), 404);
    assert!(matches!(get(&srv, &path, &token("9", "nobody/1", "")).await.status().as_u16(), 401 | 403));
    assert_eq!(srv.http.get(srv.url(&path)).send().await.unwrap().status(), 401);
    assert_eq!(get(&srv, &format!("/static/{key}"), &admin()).await.status(), 404);

    // In one step, together with the other fields.
    let (code, one) = send(&srv, "/contract", &admin(), &[("code", None, b"C2"), ("branch_id", None, b"4"), ("scan", Some("a.pdf"), PDF)]).await;
    assert_eq!(code, 200, "{one}");
    assert_eq!(get(&srv, &format!("/contract/{}/files/scan", one["data"]["id"]), &clerk(4)).await.status(), 200);

    // On a line, whose right to write comes from the document.
    let (code, drawing) = send(&srv, "/files/contract_line/drawing", &clerk(3), &[("file", Some("d.png"), b"\x89PNG\r\n\x1a\n0000")]).await;
    assert_eq!(code, 200, "{drawing}");
    let lines = json!({ "lines": [{ "drawing": drawing["data"]["key"] }] });
    srv.ok("PUT", &format!("/contract/{}", doc["id"]), &clerk(3), Some(lines)).await;
    let line = srv.ok("GET", "/contract_line", &admin(), None).await[0].clone();
    assert_eq!(get(&srv, &format!("/contract_line/{}/files/drawing", line["id"]), &admin()).await.status(), 200);

    // Keys that were not uploaded for this column.
    for (path, body) in [
        ("/contract".to_string(), json!({ "code": "X", "branch_id": 3, "scan": "../../etc/passwd" })),
        ("/contract".to_string(), json!({ "code": "X", "branch_id": 3, "scan": drawing["data"]["key"] })),
        ("/contract".to_string(), json!({ "code": "X", "branch_id": 3, "lines": [{ "drawing": key }] })),
    ] {
        let (code, e) = srv.call("POST", &path, &clerk(3), Some(body)).await;
        assert!(code == 400 && e["message"].as_str().unwrap().contains("uploaded for it"), "{code} {e}");
    }
    let (code, e) = srv.import_csv("contract", &admin(), "code,branch_id,scan\nX,3,made-up").await;
    assert!(code == 400 && e["message"].as_str().unwrap().contains("Row 1"), "{code} {e}");
    // Sending back what is there is fine, and `null` takes the file away.
    srv.ok("PUT", &format!("/contract/{}", doc["id"]), &clerk(3), Some(json!({ "scan": key }))).await;
    srv.ok("PUT", &format!("/contract/{}", doc["id"]), &clerk(3), Some(json!({ "scan": null }))).await;
    assert_eq!(get(&srv, &path, &clerk(3)).await.status(), 404);

    // Refused uploads: type, content, right.
    for (path, tok, name, content, expected) in [
        ("/files/contract/scan", admin(), "a.png", &b"\x89PNG\r\n\x1a\n0000"[..], 400),
        ("/files/contract/scan", admin(), "a.pdf", b"not a pdf", 400),
        ("/files/contract/scan", admin(), "a.pdf", b"", 400),
        ("/files/contract/code", admin(), "a.pdf", PDF, 404),
        ("/files/contract/scan", token("8", "reader/1", ""), "a.pdf", PDF, 403),
    ] {
        let (code, e) = send(&srv, path, &tok, &[("file", Some(name), content)]).await;
        assert_eq!(code, expected, "{path} {name}: {e}");
    }

    let meta = srv.ok("GET", "/meta/contract", &admin(), None).await;
    let scan = meta["columns"].as_array().unwrap().iter().find(|c| c["name"] == "scan").unwrap().clone();
    assert!(scan["file"]["accept"] == json!(["pdf"]) && scan["ui"]["widget"] == "file", "{scan}");
    let api = srv.call("GET", "/openapi.json", &admin(), None).await.1;
    assert!(api["paths"]["/files/contract/scan"]["post"].is_object() && api["paths"]["/contract/{id}/files/scan"]["get"].is_object());
}

/// An S3 server with one bucket, `docs`; answers 403 to unsigned requests.
async fn s3() -> (String, Arc<Mutex<HashMap<String, Vec<u8>>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let objects: Arc<Mutex<HashMap<String, Vec<u8>>>> = Arc::default();
    let shared = objects.clone();
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let shared = shared.clone();
            tokio::spawn(async move {
                let mut data = Vec::new();
                let head_end = loop {
                    if let Some(at) = data.windows(4).position(|w| w == b"\r\n\r\n") {
                        break at + 4;
                    }
                    if socket.read_buf(&mut data).await.unwrap_or(0) == 0 {
                        return;
                    }
                };
                let head = String::from_utf8_lossy(&data[..head_end]).to_string();
                let header = |name: &str| head.lines().find_map(|l| l.split_once(':').filter(|(k, _)| k.eq_ignore_ascii_case(name)).map(|(_, v)| v.trim().to_string())).unwrap_or_default();
                let length: usize = header("content-length").parse().unwrap_or(0);
                while data.len() < head_end + length {
                    if socket.read_buf(&mut data).await.unwrap_or(0) == 0 {
                        return;
                    }
                }
                let mut first = head.split(' ');
                let (method, path) = (first.next().unwrap().to_string(), first.next().unwrap().to_string());
                let signed = header("authorization").starts_with("AWS4-HMAC-SHA256 Credential=key/") && header("x-amz-content-sha256").len() == 64;
                let (status, body) = match method.as_str() {
                    _ if !signed || !path.starts_with("/docs/erp/") => ("403 Forbidden", Vec::new()),
                    "PUT" => {
                        shared.lock().unwrap().insert(path, data[head_end..].to_vec());
                        ("200 OK", Vec::new())
                    }
                    "DELETE" => {
                        shared.lock().unwrap().remove(&path);
                        ("204 No Content", Vec::new())
                    }
                    _ => shared.lock().unwrap().get(&path).map_or(("404 Not Found", Vec::new()), |o| ("200 OK", o.clone())),
                };
                let _ = socket.write_all(format!("HTTP/1.1 {status}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n", body.len()).as_bytes()).await;
                let _ = socket.write_all(&body).await;
            });
        }
    });
    (origin, objects)
}

fn s3_env(origin: &str) -> Vec<(&'static str, String)> {
    [("FILE_STORE", "s3"), ("S3_ENDPOINT", origin), ("S3_BUCKET", "docs"), ("S3_PREFIX", "erp"), ("S3_ACCESS_KEY_ID", "key"), ("S3_SECRET_ACCESS_KEY", "for-tests")]
        .map(|(k, v)| (k, v.to_string()))
        .to_vec()
}

#[tokio::test]
async fn files_in_a_bucket() {
    let (origin, objects) = s3().await;
    let mut srv = TestServer::start(spec(s3_env(&origin))).await;
    let key = |answer: (u16, Value)| answer.1["data"]["key"].as_str().unwrap_or_else(|| panic!("{answer:?}")).to_string();
    let upload = |srv: &TestServer| {
        let (url, http) = (srv.url("/files/contract/scan"), srv.http.clone());
        async move {
            let r = http.post(url).bearer_auth(admin()).header("content-type", "multipart/form-data; boundary=flxb").body(form(&[("file", Some("a.pdf"), PDF)])).send().await.unwrap();
            (r.status().as_u16(), r.json::<Value>().await.unwrap())
        }
    };
    let (used, unused) = (key(upload(&srv).await), key(upload(&srv).await));
    let doc = srv.ok("POST", "/contract", &admin(), Some(json!({ "code": "C1", "branch_id": 3, "scan": used }))).await;
    let path = format!("/contract/{}/files/scan", doc["id"]);
    assert_eq!(get(&srv, &path, &admin()).await.bytes().await.unwrap(), PDF);
    assert_eq!(objects.lock().unwrap().len(), 2);

    // A day later the upload that nobody used is gone, the other one is not.
    exec_sql(&srv.db, "UPDATE flx_files SET created_at = '2020-01-01T00:00:00.000Z'").await;
    srv.restart().await;
    for _ in 0..100 {
        if objects.lock().unwrap().len() == 1 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    assert_eq!(objects.lock().unwrap().keys().cloned().collect::<Vec<_>>(), [format!("/docs/erp/{used}")]);
    let (code, e) = srv.call("POST", "/contract", &admin(), Some(json!({ "code": "C2", "branch_id": 3, "scan": unused }))).await;
    assert_eq!(code, 400, "{e}");
    assert_eq!(get(&srv, &path, &admin()).await.status(), 200);

    // A missing object is an error of the server, without the details.
    objects.lock().unwrap().clear();
    let r = get(&srv, &path, &admin()).await;
    assert_eq!(r.status(), 500);
    assert!(!r.text().await.unwrap().contains("S3"));
}

#[tokio::test]
async fn wrong_settings_stop_the_start() {
    let log = TestServer::try_start(spec(vec![("FILE_STORE", "s3".into())])).await.err().expect("must not start");
    assert!(log.contains("S3_BUCKET"), "{log}");
    let mut spec = spec(vec![]);
    spec.entities[0].1["columns"][3]["type_data"] = json!("varchar(20)");
    let log = TestServer::try_start(spec).await.err().expect("must not start");
    assert!(log.contains("varchar(190)"), "{log}");
}
