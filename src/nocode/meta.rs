//! What a client needs to build a screen for an entity: `GET /meta`, `GET /meta/<route>`, and the
//! same as an OpenAPI document. Only what the caller may use is described.

use serde_json::{Map, Value, json};

use crate::auth::Claims;
use crate::database::state::AppState;
use crate::model::{Column, TableSchema};

/// `order_date` → `Order date`.
fn humanize(name: &str) -> String {
    let words = name.trim_end_matches("_id").replace('_', " ");
    let mut chars = words.chars();
    chars.next().map(|c| c.to_uppercase().chain(chars).collect()).unwrap_or_default()
}

/// Type of the value in JSON, whatever the database calls it.
fn kind(type_data: &str) -> &'static str {
    let t = type_data.trim().to_ascii_lowercase();
    let is = |names: &[&str]| names.iter().any(|n| t.starts_with(n));
    match () {
        _ if crate::nocode::pk_utils::is_bool_type(&t) => "boolean",
        _ if is(&["json"]) => "json",
        _ if is(&["timestamp", "datetime"]) => "datetime",
        _ if is(&["date"]) => "date",
        _ if is(&["time"]) => "time",
        _ if is(&["interval"]) => "string",
        _ if t.contains("int") || is(&["serial", "bigserial", "smallserial"]) => "integer",
        _ if is(&["decimal", "numeric", "float", "double", "real", "money"]) => "decimal",
        _ if t.contains("text") || t.contains("(max)") => "text",
        _ => "string",
    }
}

fn length(type_data: &str) -> Option<usize> {
    let t = type_data.to_ascii_lowercase();
    t.contains("char").then(|| t.split_once('(')?.1.trim_end_matches(')').trim().parse().ok()).flatten()
}

/// `Some(fields)` when the caller may use `method` on `path`; `fields` = `None` means every field.
fn access(state: &AppState, claims: Option<&Claims>, route: &str, path: &str, method: &str) -> Option<Option<Vec<String>>> {
    if state.is_anonymous(route, method) {
        return Some(None);
    }
    crate::auth::check_path_access(claims?, path, method).ok()
}

/// What the caller may do with a route.
struct Rights {
    list: Option<Option<Vec<String>>>,
    create: Option<Option<Vec<String>>>,
    update: Option<Option<Vec<String>>>,
    delete: bool,
    restore: bool,
    export: bool,
    import: bool,
}

impl Rights {
    fn of(state: &AppState, claims: Option<&Claims>, route: &str, schema: &TableSchema) -> Rights {
        let (all, one) = (format!("/{}", route), format!("/{}/0", route));
        let may = |on: bool, path: &str, method: &str| access(state, claims, route, path, method).filter(|_| on);
        Rights {
            list: may(schema.get.enable_method, &all, "GET"),
            create: may(schema.post.enable_method, &all, "POST"),
            update: may(schema.put.enable_method, &one, "PUT"),
            delete: may(schema.del.enable_method, &one, "DELETE").is_some(),
            restore: may(schema.del.enable_method && schema.del.type_delete == "soft", &format!("{}/restore", one), "POST").is_some(),
            export: may(schema.get.enable_method, &format!("/export/{}", route), "GET").is_some(),
            import: may(schema.post.enable_method, &format!("/import/{}", route), "POST").is_some(),
        }
    }

    fn names(&self) -> Vec<&'static str> {
        [
            ("list", self.list.is_some()),
            ("create", self.create.is_some()),
            ("update", self.update.is_some()),
            ("delete", self.delete),
            ("restore", self.restore),
            ("export", self.export),
            ("import", self.import),
        ]
        .into_iter()
        .filter_map(|(name, on)| on.then_some(name))
        .collect()
    }
}

/// Is `column` in a list of `columns` (`name` or `name*`), and does it have to be sent?
fn listed(columns: &[String], column: &str) -> Option<bool> {
    columns.iter().find(|c| c.trim_end_matches('*') == column).map(|c| c.ends_with('*'))
}

fn describe_column(schema: &TableSchema, c: &Column, rights: &Rights) -> Option<Value> {
    let granted = |fields: &Option<Option<Vec<String>>>| match fields {
        None => false,
        Some(None) => true,
        Some(Some(list)) => c.name == "id" || list.iter().any(|f| f == &c.name),
    };
    let shown = schema.get.columns.is_empty() || schema.get.columns.iter().any(|g| g.rsplit('.').next() == Some(c.name.as_str()));
    let writable = c.compute.is_empty() && !c.auto_increment;
    let create = listed(&schema.post.columns, &c.name).filter(|_| writable && granted(&rights.create));
    let update = listed(&schema.put.columns, &c.name).filter(|_| writable && granted(&rights.update));
    let read = shown && granted(&rights.list);
    if !read && create.is_none() && update.is_none() {
        return None;
    }
    let kind = kind(&c.type_data);
    let mut out = json!({
        "name": c.name,
        "label": if c.label.is_empty() { humanize(&c.name) } else { c.label.clone() },
        "type": kind,
        "read": read,
        "create": create.is_some(),
        "update": update.is_some(),
        "required": create.or(update).unwrap_or(false) || (create.is_some() && !c.nullable && c.default.is_none() && c.function.is_empty()),
    });
    let o = out.as_object_mut()?;
    let mut put = |key: &str, value: Value| {
        if !matches!(&value, Value::Null) {
            o.insert(key.into(), value);
        }
    };
    let text = |s: &str| if s.is_empty() { Value::Null } else { s.into() };
    put("required_when", text(&c.required_when));
    put("compute", text(&c.compute));
    put("default", json!(c.default));
    put("max_length", json!(c.rules.max_length.or(length(&c.type_data))));
    put("generated", if c.function.is_empty() && !c.auto_increment { Value::Null } else { true.into() });
    put("encrypted", if c.encrypt { true.into() } else { Value::Null });
    if let Ok(Value::Object(rules)) = serde_json::to_value(&c.rules) {
        rules.into_iter().filter(|(k, _)| k != "max_length").for_each(|(k, v)| put(&k, v));
    }
    let reference = schema.foreign_keys.iter().find(|f| f.column == c.name);
    if let Some(f) = reference {
        let route = crate::registry::route_of_table(&f.reference_table).map(|(route, _)| route);
        put("reference", json!({ "route": route, "column": f.reference_column }));
    }
    if let Some(rule) = &c.file {
        put("file", json!({ "accept": rule.extensions(), "max_bytes": rule.max_bytes() }));
    }
    let widget = match kind {
        _ if c.file.is_some() => "file",
        _ if c.rules.enum_values.is_some() => "select",
        _ if reference.is_some() => "lookup",
        _ if c.rules.email == Some(true) => "email",
        _ if c.rules.url == Some(true) => "url",
        "boolean" => "checkbox",
        "integer" | "decimal" => "number",
        "text" => "textarea",
        "string" => "text",
        other => other,
    };
    let mut ui = c.ui.as_object().cloned().unwrap_or_default();
    ui.entry("widget").or_insert_with(|| widget.into());
    put("ui", Value::Object(ui));
    Some(out)
}

fn heading(route: &str, schema: &TableSchema, rights: &Rights) -> Map<String, Value> {
    let mut out = Map::new();
    out.insert("route".into(), route.into());
    out.insert("label".into(), if schema.label.is_empty() { humanize(route) } else { schema.label.clone() }.into());
    if !schema.description.is_empty() {
        out.insert("description".into(), schema.description.clone().into());
    }
    out.insert("kind".into(), if schema.report.is_some() { "report" } else { "entity" }.into());
    out.insert("operations".into(), json!(rights.names()));
    if schema.ui.is_object() {
        out.insert("ui".into(), schema.ui.clone());
    }
    out
}

/// `GET /meta`: the routes the caller can use, in the order of `routes.json`.
pub fn list(state: &AppState, claims: Option<&Claims>) -> Vec<Value> {
    let registry = crate::registry::snapshot();
    let visible = registry.routes.iter().filter_map(|route| {
        let schema = registry.schemas.get(route)?;
        let rights = Rights::of(state, claims, route, schema);
        (!rights.names().is_empty()).then(|| Value::Object(heading(route, schema, &rights)))
    });
    visible.collect()
}

/// `GET /meta/<route>`; `None` when the route does not exist or the caller may not use it.
pub fn describe(state: &AppState, claims: Option<&Claims>, route: &str) -> Option<Value> {
    let schema = crate::registry::schema(route)?;
    let rights = Rights::of(state, claims, route, &schema);
    if rights.names().is_empty() {
        return None;
    }
    let mut out = heading(route, &schema, &rights);
    let key = if schema.primary_key.columns.is_empty() { vec!["id".to_string()] } else { schema.primary_key.columns.clone() };
    out.insert("primary_key".into(), json!(key));
    out.insert("columns".into(), schema.columns.iter().filter_map(|c| describe_column(&schema, c, &rights)).collect());
    if rights.list.is_some() {
        let known: Vec<&str> = schema.columns.iter().map(|c| c.name.as_str()).collect();
        let shown: Vec<Value> = out["columns"].as_array().into_iter().flatten().filter(|c| c["read"] != false).map(|c| c["name"].clone()).collect();
        let visible = |p: &&String| {
            p.trim_start_matches('*').split('|').all(|part| {
                let column = part.split("->").next().unwrap_or_default();
                let column = known.iter().find(|k| column == **k || column.strip_prefix(**k).is_some_and(|r| r.starts_with('.')));
                column.is_none_or(|c| shown.iter().any(|s| s == c))
            })
        };
        let filters = schema.get.parameters.iter().filter(visible).map(|p| {
            let key = p.trim_start_matches('*');
            let (column, operator) = key.rsplit_once('.').unwrap_or((key, "eq"));
            json!({ "key": key, "column": column, "operator": operator, "required": p.starts_with('*') })
        });
        out.insert("filters".into(), filters.collect());
        if let Some(report) = &schema.report {
            out.insert("parameters".into(), json!(report.parameters));
        }
        if let Some(aggregate) = &schema.get.aggregate {
            out.insert("aggregate".into(), json!(aggregate));
        }
    }
    let details = schema.details.iter().map(|d| {
        let route = crate::registry::route_of_table(&d.target_table).map(|(route, _)| route);
        json!({ "field": d.field, "route": route, "foreign_key": d.foreign_key_column, "update_strategy": d.update_strategy.as_deref().unwrap_or("replace") })
    });
    out.insert("details".into(), details.collect());
    if let Some(sm) = schema.state_machine.as_ref().filter(|s| !s.field.is_empty()) {
        let transitions = sm.transitions.iter().map(|t| {
            let t = serde_json::to_value(t).unwrap_or_default();
            json!({
                "from": t["from"],
                "to": t["to"],
                "require_columns": t["require_columns"],
                "require_reason": !matches!(t["require_reason"], Value::Null | Value::Bool(false)),
                "require_signature": !matches!(t["require_signature"], Value::Null | Value::Bool(false)),
                "approval": !t["approval"].is_null(),
            })
        });
        out.insert("state_machine".into(), json!({ "field": sm.field, "initial": sm.initial, "transitions": transitions.collect::<Vec<_>>() }));
    }
    if !schema.validations.is_empty() {
        out.insert("validations".into(), json!(schema.validations));
    }
    out.insert("versioned".into(), schema.columns.iter().any(|c| c.name.eq_ignore_ascii_case("version")).into());
    Some(Value::Object(out))
}

// ── OpenAPI ───────────────────────────────────────────────────────────────────

fn json_schema(column: &Value) -> Value {
    let mut out = match column["type"].as_str().unwrap_or("") {
        "boolean" => json!({ "type": "boolean" }),
        "integer" => json!({ "type": "integer" }),
        "decimal" => json!({ "type": ["number", "string"], "format": "decimal" }),
        "date" => json!({ "type": "string", "format": "date" }),
        "datetime" => json!({ "type": "string", "format": "date-time" }),
        "json" => json!({}),
        _ => json!({ "type": "string" }),
    };
    for (from, to) in [("enum", "enum"), ("pattern", "pattern"), ("min", "minimum"), ("max", "maximum"), ("min_length", "minLength"), ("max_length", "maxLength"), ("label", "title")] {
        if let Some(v) = column.get(from) {
            out[to] = v.clone();
        }
    }
    out
}

fn object(columns: &[Value], flag: &str, details: Map<String, Value>) -> Value {
    let mut properties = Map::new();
    let mut required = Vec::new();
    for c in columns.iter().filter(|c| c[flag] == true) {
        let name = c["name"].as_str().unwrap_or_default();
        properties.insert(name.into(), json_schema(c));
        if flag == "create" && c["required"] == true {
            required.push(name.to_string());
        }
    }
    properties.extend(details);
    let mut out = json!({ "type": "object", "properties": properties });
    if !required.is_empty() {
        out["required"] = json!(required);
    }
    out
}

/// The API as the caller sees it, OpenAPI 3.1.
pub fn openapi(state: &AppState, claims: Option<&Claims>) -> Value {
    let reference = |name: &str| json!({ "$ref": format!("#/components/schemas/{}", name) });
    let answer = |data: Value| {
        json!({
            "200": { "description": "OK", "content": { "application/json": { "schema": { "type": "object", "properties": {
                "success": { "type": "boolean" }, "message": { "type": "string" }, "total_data": { "type": "integer" }, "data": data
            } } } } },
            "default": { "$ref": "#/components/responses/Error" }
        })
    };
    let content = |schema: Value| json!({ "required": true, "content": { "application/json": { "schema": schema } } });
    let query = |name: &str, schema: Value, required: bool| json!({ "name": name, "in": "query", "required": required, "schema": schema });
    let mut paths = Map::new();
    let mut schemas = json!({
        "Error": { "type": "object", "required": ["success", "code", "message"], "properties": {
            "success": { "const": false }, "code": { "type": "string" }, "message": { "type": "string" }, "request_id": { "type": "string" }, "data": {}
        } }
    });
    for item in list(state, claims) {
        let route = item["route"].as_str().unwrap_or_default().to_string();
        let Some(meta) = describe(state, claims, &route) else { continue };
        let columns = meta["columns"].as_array().cloned().unwrap_or_default();
        let may = |name: &str| meta["operations"].as_array().is_some_and(|o| o.iter().any(|v| v == name));
        let lines = |suffix: &str| -> Map<String, Value> {
            let details = meta["details"].as_array().into_iter().flatten();
            details
                .filter_map(|d| Some((d["field"].as_str()?.to_string(), d["route"].as_str()?)))
                .map(|(field, child)| (field, json!({ "type": "array", "items": if describe(state, claims, child).is_some() { reference(&format!("{}{}", child, suffix)) } else { json!({ "type": "object" }) } })))
                .collect()
        };
        schemas[&route] = object(&columns, "read", lines(""));
        schemas[format!("{}.create", route)] = object(&columns, "create", lines(".create"));
        schemas[format!("{}.update", route)] = object(&columns, "update", lines(".create"));
        let operation = |verb: &str, responses: Value| {
            let mut op = json!({ "tags": [route], "operationId": format!("{}_{}", verb, route), "summary": format!("{} {}", verb, meta["label"].as_str().unwrap_or(&route)), "responses": responses });
            if let Some(text) = meta["description"].as_str().filter(|_| verb == "list") {
                op["description"] = text.into();
            }
            op
        };
        let (mut all, mut one) = (Map::new(), Map::new());
        if may("list") {
            let mut parameters = vec![
                query("page", json!({ "type": "integer", "minimum": 1 }), false),
                query("limit", json!({ "type": "integer", "minimum": 1 }), false),
                query("sort", json!({ "type": "string" }), false),
                query("with_count", json!({ "type": "boolean" }), false),
            ];
            for f in meta["filters"].as_array().into_iter().flatten() {
                parameters.push(query(f["key"].as_str().unwrap_or_default(), json!({ "type": "string" }), f["required"] == true));
            }
            for p in meta["parameters"].as_array().into_iter().flatten() {
                let schema = json_schema(&json!({ "type": kind(p["type"].as_str().unwrap_or("")) }));
                parameters.push(query(p["name"].as_str().unwrap_or_default(), schema, p["required"] == true));
            }
            let mut op = operation("list", answer(json!({ "type": "array", "items": reference(&route) })));
            op["parameters"] = parameters.into();
            all.insert("get".into(), op);
            if meta["kind"] == "entity" {
                one.insert("get".into(), operation("get", answer(json!({ "type": "array", "items": reference(&route) }))));
            }
        }
        if may("create") {
            let mut op = operation("create", answer(reference(&route)));
            op["requestBody"] = content(reference(&format!("{}.create", route)));
            all.insert("post".into(), op);
        }
        if may("update") {
            let mut op = operation("update", answer(reference(&route)));
            op["requestBody"] = content(reference(&format!("{}.update", route)));
            one.insert("put".into(), op);
        }
        if may("delete") {
            one.insert("delete".into(), operation("delete", answer(json!({ "type": "null" }))));
        }
        for column in columns.iter().filter(|c| c["file"].is_object()) {
            let name = column["name"].as_str().unwrap_or_default();
            let verb = |what: &str| format!("{}_{}_{}", what, route, name);
            if column["create"] == true || column["update"] == true {
                let form = json!({ "type": "object", "required": ["file"], "properties": { "file": { "type": "string", "format": "binary" } } });
                let mut op = operation("upload", answer(json!({ "type": "object", "properties": {
                    "key": { "type": "string" }, "name": { "type": "string" }, "type": { "type": "string" }, "size": { "type": "integer" }
                } })));
                op["operationId"] = verb("upload").into();
                op["requestBody"] = json!({ "required": true, "content": { "multipart/form-data": { "schema": form } } });
                paths.insert(format!("/files/{}/{}", route, name), json!({ "post": op }));
            }
            if column["read"] == true && may("list") {
                let mut op = operation("download", json!({
                    "200": { "description": "The file", "content": { "application/octet-stream": { "schema": { "type": "string", "format": "binary" } } } },
                    "default": { "$ref": "#/components/responses/Error" }
                }));
                op["operationId"] = verb("download").into();
                op["parameters"] = json!([query("inline", json!({ "type": "boolean" }), false), query("info", json!({ "type": "boolean" }), false)]);
                let id = json!([{ "name": "id", "in": "path", "required": true, "schema": { "type": "string" } }]);
                paths.insert(format!("/{}/{{id}}/files/{}", route, name), json!({ "get": op, "parameters": id }));
            }
        }
        if !all.is_empty() {
            paths.insert(format!("/{}", route), Value::Object(all));
        }
        if !one.is_empty() {
            one.insert("parameters".into(), json!([{ "name": "id", "in": "path", "required": true, "schema": { "type": "string" } }]));
            paths.insert(format!("/{}/{{id}}", route), Value::Object(one));
        }
    }
    json!({
        "openapi": "3.1.0",
        "info": { "title": std::env::var("API_TITLE").unwrap_or_else(|_| "Flexurio API".into()), "version": format!("{}", crate::registry::current().generation) },
        "security": [{ "bearer": [] }],
        "paths": paths,
        "components": {
            "securitySchemes": { "bearer": { "type": "http", "scheme": "bearer", "bearerFormat": "JWT" } },
            "responses": { "Error": { "description": "Error", "content": { "application/json": { "schema": reference("Error") } } } },
            "schemas": schemas
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_and_types_for_people() {
        assert_eq!(humanize("order_date"), "Order date");
        assert_eq!(humanize("customer_id"), "Customer");
        for (db, want) in [("bigint", "integer"), ("tinyint(1)", "boolean"), ("decimal(18,2)", "decimal"), ("timestamptz", "datetime"), ("date", "date"), ("varchar(20)", "string"), ("longtext", "text"), ("jsonb", "json"), ("interval", "string"), ("double precision", "decimal")] {
            assert_eq!(kind(db), want, "{db}");
        }
        assert_eq!((length("varchar(20)"), length("decimal(18,2)"), length("text")), (Some(20), None, None));
    }
}
