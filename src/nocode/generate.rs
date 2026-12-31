use actix_web::{
    web::{self},
    HttpResponse, Responder,
};
use serde_json::Value;

use crate::{
    AppState,
    auth::{check_access, get_user_info_from_token},

    log::log_output,
    model::{TableSchema, WebResponse},
    storage::prelude::{CreateTable as DdlCreateTable, TableConstraint, ColumnDef, ColumnType, ForeignAction, Ddl, DefaultExpr},
    storage::sql_store::SqlStore,
};
use std::sync::Arc;

/// Column type of an entity file in the spelling of `db_type`, so that one entity
/// works on every database. Unknown types are passed through.
fn dialect_type(type_data: &str, db_type: &str) -> String {
    if !matches!(db_type, "postgres" | "mssql" | "mysql") {
        return type_data.to_string();
    }
    let lower = type_data.trim().to_ascii_lowercase();
    let unsigned = lower.contains(" unsigned") || lower.contains(" zerofill");
    let plain = lower.replace(" unsigned", "").replace(" zerofill", "");
    let (base, args) = match plain.split_once('(') {
        Some((b, a)) => (b.trim(), format!("({}", a)),
        None => (plain.trim(), String::new()),
    };
    let mapped = match (db_type, base) {
        // Display widths exist only in MySQL.
        ("postgres", "tinyint" | "smallint" | "bit") => "smallint",
        ("postgres", "mediumint" | "int" | "integer") => "integer",
        ("postgres", "bigint") => "bigint",
        ("postgres", "datetime" | "datetime2" | "smalldatetime") => "timestamp",
        ("postgres", "tinytext" | "mediumtext" | "longtext" | "ntext") => "text",
        ("postgres", "nvarchar") if args == "(max)" => "text",
        ("postgres", "nvarchar") => return format!("varchar{}", args),
        ("postgres", "double") => "double precision",
        ("postgres", "tinyblob" | "blob" | "mediumblob" | "longblob" | "varbinary") => "bytea",
        ("mssql", "bool" | "boolean") => "bit",
        ("mssql", "tinyint") if args == "(1)" => "bit",
        ("mssql", "tinyint" | "smallint") => "smallint",
        ("mssql", "mediumint" | "int" | "integer") => "int",
        ("mssql", "bigint") => "bigint",
        // `timestamp` is a row version there, not a date.
        ("mssql", "datetime" | "timestamp" | "timestamptz") => "datetime2",
        ("mssql", "tinytext" | "text" | "mediumtext" | "longtext" | "json" | "jsonb") => "nvarchar(max)",
        ("mssql", "double" | "double precision") => "float",
        ("mssql", "tinyblob" | "blob" | "mediumblob" | "longblob" | "bytea") => "varbinary(max)",
        ("mssql", "uuid") => "uniqueidentifier",
        ("mysql", "timestamptz" | "datetime2" | "smalldatetime") => "datetime",
        ("mysql", "bytea") => "longblob",
        ("mysql", "jsonb") => "json",
        ("mysql", "uuid" | "uniqueidentifier") => "char(36)",
        ("mysql", "nvarchar" | "varchar") if args == "(max)" => "longtext",
        _ if unsigned && db_type != "mysql" => return plain,
        _ => return type_data.to_string(),
    };
    mapped.to_string()
}

#[cfg(test)]
mod dialect_type_tests {
    use super::dialect_type;

    #[test]
    fn mysql_spelling_works_elsewhere() {
        for (ty, pg, ms) in [
            ("bigint unsigned", "bigint", "bigint"),
            ("int(11)", "integer", "int"),
            ("tinyint(1)", "smallint", "bit"),
            ("datetime", "timestamp", "datetime2"),
            ("timestamp", "timestamp", "datetime2"),
            ("longtext", "text", "nvarchar(max)"),
            ("double", "double precision", "float"),
            ("decimal(18,2) unsigned", "decimal(18,2)", "decimal(18,2)"),
            ("varchar(50)", "varchar(50)", "varchar(50)"),
            ("nvarchar(max)", "text", "nvarchar(max)"),
            ("boolean", "boolean", "bit"),
        ] {
            assert_eq!(dialect_type(ty, "postgres"), pg, "{ty}");
            assert_eq!(dialect_type(ty, "mssql"), ms, "{ty}");
        }
        assert_eq!(dialect_type("bigint unsigned", "mysql"), "bigint unsigned");
        assert_eq!(dialect_type("uuid", "mysql"), "char(36)");
        assert_eq!(dialect_type("datetime", "sqlite"), "datetime");
    }
}

// Helper function to add standard audit trail columns
fn add_audit_columns(cols: &mut Vec<ColumnDef>, db_type: &str) {
    // Check if audit columns already exist to avoid duplicates
    let existing_cols: Vec<String> = cols.iter().map(|c| c.name.clone()).collect();
    
    let audit_columns = [
        ("created_at", "datetime"),
        ("updated_at", "datetime"), 
        ("deleted_at", "datetime"),
        ("created_by_id", "bigint unsigned"),
        ("updated_by_id", "bigint unsigned"),
        ("deleted_by_id", "bigint unsigned"),
    ];

    for (col_name, col_type) in audit_columns.iter() {
        if !existing_cols.contains(&col_name.to_string()) {
            let mut type_data = col_type.to_string();
            
            // Adjust type based on database dialect
            match db_type {
                "postgres" => {
                    if type_data == "datetime" {
                        type_data = "timestamp".to_string();
                    } else if type_data == "bigint unsigned" {
                        type_data = "bigint".to_string();
                    }
                }
                "sqlite" => {
                    if type_data == "datetime" {
                        type_data = "text".to_string(); // SQLite stores datetime as text
                    } else if type_data == "bigint unsigned" {
                        type_data = "integer".to_string();
                    }
                }
                "mssql" => {
                    if type_data == "datetime" {
                        type_data = "datetime2".to_string();
                    } else if type_data == "bigint unsigned" {
                        type_data = "bigint".to_string();
                    }
                }
                // "mysql" keeps the original types
                _ => {}
            }

            cols.push(ColumnDef {
                name: col_name.to_string(),
                col_type: ColumnType::Raw(type_data),
                nullable: true, // Audit columns are typically nullable
                default: None,
                auto_increment: false,
                primary_key_inline: false,
                collate: None,
            });
        }
    }
}

// NCO-GENERATE-TABLE
pub async fn create_table(
    state: web::Data<AppState>,
    route: String,
    table_schema: Arc<TableSchema>,
    req: actix_web::HttpRequest,
) -> impl Responder {
    if state.require_auth {
        let claims = match get_user_info_from_token(&req, state.clone()) {
            Ok(c) => c,
            Err(_) => {
                return HttpResponse::Unauthorized().json(WebResponse {
                    success: false,
                    message: "Invalid token".to_string(),
                    total_data: 0,
                    data: Value::Null,
                });
            }
        };

        if let Err(e) = check_access(&claims, &req) {
            return HttpResponse::Unauthorized().json(WebResponse {
                success: false,
                message: format!("Unauthorized: {}", e),
                total_data: 0,
                data: Value::Null,
            });
        }
    }

    // let table_schema = filter_table_schema(&table_schemas, route.clone()).await; -- use passed schema
    if table_schema.table.is_empty() {
        let message_error = format!("Entity {} on folder config/{}.json not found", route, route);
        return HttpResponse::FailedDependency().json(WebResponse {
            success: false,
            message: message_error,
            total_data: 0,
            data: Value::Null,
        });
    }

    let ds = SqlStore::new(state.db.clone(), state.db_type.as_str().to_string());
    
    // Create a mutable copy of table_schema with default collate applied if not set
    let mut table_schema_with_collate = table_schema.as_ref().clone();
    if table_schema_with_collate.collate.trim().is_empty() && state.db_type == crate::model::DbType::Mysql {
        table_schema_with_collate.collate = state.default_collate.clone();
    }
    
    let (sql_create_table, sql_create_index) = generate_table(&ds, &table_schema_with_collate);
    
    log_output(
        "INFO",
        "GENERATE TABLE",
        route.as_str(),
        format!("Starting table generation for: {}", table_schema.table),
        true,
    );
    
    let mut err_message = String::new();

    // Run DDL statements inside a TxStore transaction for consistency
    let mut tx = match state.store.begin_tx().await {
        Ok(t) => t,
        Err(err) => {
            return HttpResponse::InternalServerError().json(WebResponse {
                success: false,
                message: format!("Error starting transaction: {}", err),
                total_data: 0,
                data: Value::Null,
            });
        }
    };

    // execute create table
    log_output(
        "QUERY",
        "GENERATE TABLE",
        route.clone().as_str(),
        format!("Executing CREATE TABLE: {}", sql_create_table),
        true,
    );
    
    if let Err(err) = tx.raw_sql(&sql_create_table, vec![]).await {
        let error_message = format!(
            "Failed to create table {} with error : {}",
            table_schema.table, err
        );
        log_output(
            "QUERY",
            "GENERATE TABLE",
            route.clone().as_str(),
            sql_create_table.clone() + " ~ ERROR : " + &error_message,
            true,
        );
        err_message = error_message;
    }

    // execute each create index
    for sql_idx in sql_create_index.iter() {
        log_output(
            "QUERY",
            "GENERATE INDEX", 
            route.clone().as_str(),
            format!("Executing CREATE INDEX: {}", sql_idx),
            true,
        );
        
        if let Err(err) = tx.raw_sql(sql_idx, vec![]).await {
            let err_str = err.to_string();
            // Skip error if index already exists or column doesn't exist
            if err_str.contains("Duplicate key name") 
                || err_str.contains("already exists")
                || err_str.contains("doesn't exist")
                || err_str.contains("Key column") {
                log_output(
                    "QUERY",
                    "GENERATE INDEX",
                    route.clone().as_str(),
                    format!("Skipping index ({}): {}", if err_str.contains("Duplicate") { "duplicate" } else { "column not found" }, sql_idx),
                    true,
                );
            } else {
                err_message = format!(
                    "{} \nFailed to create index {} with error : {}",
                    err_message, table_schema.table, err
                );
                log_output(
                    "QUERY",
                    "GENERATE INDEX",
                    route.clone().as_str(),
                    sql_idx.clone() + " ~ ERROR : " + &err_message,
                    true,
                );
            }
        }
    }

    if err_message.is_empty() {
        let _ = tx.commit().await;
        log_output(
            "INFO",
            "GENERATE TABLE",
            route.as_str(),
            format!("Successfully created table: {}", table_schema.table),
            true,
        );
    } else {
        let _ = tx.rollback().await;
    }

    if !err_message.is_empty() {
        HttpResponse::InternalServerError().json(WebResponse {
            success: false,
            message: err_message,
            total_data: 0,
            data: Value::Null,
        })
    } else {
        HttpResponse::Ok().json(WebResponse {
            success: true,
            message: "Table created".to_string(),
            total_data: 1,
            data: Value::Null,
        })
    }
}



pub async fn execute_generate_table(stable: String, state: &AppState, sql_create_table:String, sql_create_index: Vec<String>) -> (bool, String) {
    // Run DDL statements inside a TxStore transaction for consistency
    let mut tx = match state.store.begin_tx().await {
        Ok(t) => t,
        Err(err) => {
            return (false, format!("Error starting transaction: {}", err));
        }
    };

    let mut err_message = String::new();

    // execute create table
    log_output(
        "INFO",
        "GENERATE TABLE",
        stable.as_str(),
        format!("Starting table generation for: {}", stable),
        true,
    );
    
    if let Err(err) = tx.raw_sql(&sql_create_table, vec![]).await {
        err_message = format!(
            "Failed to create table {} with error : {}",
            stable, err
        );
    }

    // execute each create index
    for sql_idx in sql_create_index.iter() {
        log_output(
            "QUERY",
            "GENERATE INDEX",
            stable.clone().as_str(),
            format!("Executing CREATE INDEX: {}", sql_idx),
            true,
        );
        
        if let Err(err) = tx.raw_sql(sql_idx, vec![]).await {
            let err_str = err.to_string();
            // Skip error if index already exists or column doesn't exist
            if err_str.contains("Duplicate key name") 
                || err_str.contains("already exists")
                || err_str.contains("doesn't exist")
                || err_str.contains("Key column") {
                log_output(
                    "QUERY",
                    "GENERATE INDEX",
                    stable.clone().as_str(),
                    format!("Skipping index ({}): {}", if err_str.contains("Duplicate") { "duplicate" } else { "column not found" }, sql_idx),
                    true,
                );
            } else {
                err_message = format!(
                    "{} \nFailed to create index {} with error : {}",
                    err_message, stable, err
                );
                log_output(
                    "QUERY",
                    "GENERATE INDEX",
                    stable.clone().as_str(),
                    sql_idx.clone() + " ~ ERROR : " + &err_message,
                    true,
                );
            }
        }
    }

    if err_message.is_empty() {
        let _ = tx.commit().await;
        log_output(
            "INFO",
            "GENERATE TABLE",
            stable.as_str(),
            format!("Successfully created table: {}", stable),
            true,
        );
        (true, "success".to_string())
    } else {
        let _ = tx.rollback().await;
        (false, err_message)
    }
}

/// Map a TableSchema to its DDL AST.
pub fn table_ddl(data: &TableSchema, db_type: &str) -> DdlCreateTable {
    let pk_cols = data.primary_key.columns.clone();
    let pk_single = pk_cols.len() == 1;

    // Helper: map action string to ForeignAction
    fn map_action(s: &str) -> Option<ForeignAction> {
        match s.to_lowercase().as_str() {
            "cascade" => Some(ForeignAction::Cascade),
            "set null" => Some(ForeignAction::SetNull),
            "restrict" => Some(ForeignAction::Restrict),
            "no action" => Some(ForeignAction::NoAction),
            _ => None,
        }
    }

    // ColumnDefs with per-dialect type mapping for auto-increment PK
    let mut cols: Vec<ColumnDef> = Vec::with_capacity(data.columns.len());
    let mut any_inline_pk = false;
    for c in &data.columns {
        let is_pk_col = pk_cols.contains(&c.name);
        let mut ty = dialect_type(&c.type_data, db_type);

    // Not mutated later; no need for mut
    let primary_key_inline = false;
        let mut auto_increment = false;
        match db_type {
            "postgres" if pk_single && is_pk_col && c.auto_increment => {
                ty = "BIGSERIAL".into();
            }
            "mssql" if pk_single && is_pk_col && c.auto_increment => {
                // best-effort: append IDENTITY(1,1)
                if !ty.to_lowercase().contains("identity") {
                    ty = format!("{} IDENTITY(1,1)", ty);
                }
            }
            "sqlite" if pk_single && is_pk_col && c.auto_increment => {
                // For SQLite autoincrement single-column PK we embed
                // the full "INTEGER PRIMARY KEY AUTOINCREMENT" in the type.
                // Do NOT also mark primary_key_inline = true because the
                // compiler would append an extra "PRIMARY KEY" producing
                // invalid DDL: "INTEGER PRIMARY KEY AUTOINCREMENT PRIMARY KEY".
                ty = "INTEGER PRIMARY KEY AUTOINCREMENT".into();
                any_inline_pk = true; // signal to skip table-level PK constraint
            }
            "mysql" if pk_single && is_pk_col && c.auto_increment => {
                auto_increment = true; // compiler will append AUTO_INCREMENT
            }
            _ => {}
        }

        cols.push(ColumnDef {
            name: c.name.clone(),
            col_type: ColumnType::Raw(ty),
            nullable: c.nullable,
            default: c.default.clone().map(DefaultExpr::Raw),
            auto_increment,
            primary_key_inline,
            collate: if c.collate.trim().is_empty() { None } else { Some(c.collate.trim().to_string()) },
        });
    }

    // Add standard audit trail columns
    let initial_col_count = cols.len();
    add_audit_columns(&mut cols, db_type);
    let added_col_count = cols.len() - initial_col_count;
    
    if added_col_count > 0 {
        log_output(
            "INFO",
            "GENERATE TABLE",
            &data.table,
            format!("Added {} audit trail columns to table {}", added_col_count, data.table),
            true,
        );
    }

    // Constraints: PK (unless inline used), Unique/Indexes, Foreign Keys
    let mut constraints: Vec<TableConstraint> = Vec::new();
    if !any_inline_pk && !pk_cols.is_empty() {
        constraints.push(TableConstraint::PrimaryKey { columns: pk_cols.clone() });
    }

    // Indexes
    for ix in &data.indexes {
        if ix.columns.is_empty() { continue; }
        // Skip pure PK duplicate index (single col equal pk first col)
        if pk_single && ix.columns.len() == 1 && ix.columns[0] == pk_cols[0] { continue; }
        let raw_name = if ix.name.contains(&data.table) { ix.name.clone() } else { format!("{}_{}", data.table, ix.name) };
        let name = Some(crate::storage::sql_store::shorten_identifier(&raw_name, 63));
        constraints.push(TableConstraint::Index { name, columns: ix.columns.clone(), unique: ix.unique });
    }

    // Foreign keys
    for fk in &data.foreign_keys {
        let on_del = map_action(&fk.on_delete);
        let on_upd = map_action(&fk.on_update);
        let raw_fk_name = format!("fk_{}_{}_{}", data.table, fk.column, fk.reference_table);
        let fk_name = crate::storage::sql_store::shorten_identifier(&raw_fk_name, 63);
        constraints.push(TableConstraint::ForeignKey {
            name: Some(fk_name),
            columns: vec![fk.column.clone()],
            ref_table: fk.reference_table.clone(),
            ref_columns: vec![fk.reference_column.clone()],
            on_delete: on_del,
            on_update: on_upd,
        });
    }

    DdlCreateTable {
        if_not_exists: true,
        name: data.table.clone(),
        columns: cols,
        constraints,
        collate: if data.collate.trim().is_empty() { None } else { Some(data.collate.trim().to_string()) },
    }
}

/// `CREATE TABLE` and the `CREATE INDEX` statements of an entity.
/// `routes` in an order that creates a referenced table before the tables that refer to it.
pub fn creation_order<'a>(
    routes: impl IntoIterator<Item = &'a String>,
    schemas: &std::collections::HashMap<String, std::sync::Arc<TableSchema>>,
) -> Vec<&'a String> {
    fn visit<'a>(
        route: &'a String,
        routes: &[&'a String],
        schemas: &std::collections::HashMap<String, std::sync::Arc<TableSchema>>,
        seen: &mut std::collections::HashSet<&'a String>,
        out: &mut Vec<&'a String>,
    ) {
        // A table in a circle of references comes after those reached first.
        if !seen.insert(route) {
            return;
        }
        for fk in schemas.get(route).map(|s| s.foreign_keys.as_slice()).unwrap_or_default() {
            let target = routes.iter().find(|r| schemas.get(**r).is_some_and(|s| s.table.eq_ignore_ascii_case(&fk.reference_table)));
            if let Some(target) = target {
                visit(target, routes, schemas, seen, out);
            }
        }
        out.push(route);
    }
    let routes: Vec<&'a String> = routes.into_iter().collect();
    let (mut seen, mut out) = (std::collections::HashSet::new(), Vec::with_capacity(routes.len()));
    for route in &routes {
        visit(route, &routes, schemas, &mut seen, &mut out);
    }
    out
}

pub fn generate_table(ds: &SqlStore, data: &TableSchema) -> (String, Vec<String>) {
    let db_type = ds.dialect();
    let ddl = Ddl::CreateTable(table_ddl(data, db_type));
    let (table_sql, mut index_sqls) = ds.preview_ddl_separate(&ddl);

    // `?search=` columns: a trigram GIN index lets `ILIKE '%term%'` use an index
    // on PostgreSQL. Other dialects have no transparent equivalent (the linter
    // warns); the plain LIKE path still works there.
    if db_type == "postgres" && !data.search_columns.is_empty() {
        index_sqls.insert(0, "CREATE EXTENSION IF NOT EXISTS pg_trgm;".to_string());
        for col in &data.search_columns {
            let raw = format!("idx_{}_{}_trgm", data.table, col);
            let name = crate::storage::sql_store::shorten_identifier(&raw, 63);
            index_sqls.push(format!(
                "CREATE INDEX IF NOT EXISTS {} ON {} USING GIN ({} gin_trgm_ops);",
                name, data.table, col
            ));
        }
    }
    (table_sql, index_sqls)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::database::state::{DbRepository, DbTransaction, DbParam};
    use serde_json::Value;
    use anyhow::Result;
    use std::sync::Arc;
    use crate::model::{Column, PrimaryKey, TableSchema};

    struct MockDbRepo;
    struct MockDbTx;

    #[async_trait::async_trait]
    impl DbTransaction for MockDbTx {
         async fn query_with_params(
            &mut self,
            _sql: &str,
            _params: Vec<DbParam>,
        ) -> Result<Vec<Value>, anyhow::Error> {
            Ok(vec![])
        }
        async fn execute(
            &mut self,
            _sql: &str,
            _params: Vec<DbParam>,
        ) -> Result<u64, anyhow::Error> {
            Ok(0)
        }
        async fn commit(self: Box<Self>) -> Result<(), anyhow::Error> { Ok(()) }
        async fn rollback(self: Box<Self>) -> Result<(), anyhow::Error> { Ok(()) }
    }

    #[async_trait::async_trait]
    impl DbRepository for MockDbRepo {
        async fn query(&self, _sql: &str) -> Result<Vec<Value>, anyhow::Error> {
             Ok(vec![])
        }

        async fn query_with_params(
            &self,
            _sql: &str,
            _params: Vec<DbParam>,
        ) -> Result<Vec<Value>, anyhow::Error> {
            Ok(vec![])
        }
        
        async fn begin_transaction(&self) -> Result<Box<dyn DbTransaction>, anyhow::Error> {
            Ok(Box::new(MockDbTx))
        }
    }

    #[test]
    fn referenced_tables_come_first() {
        let entity = |table: &str, refs: &[&str]| {
            let fks: Vec<_> = refs.iter().map(|r| serde_json::json!({ "column": "x", "reference_table": r, "reference_column": "id" })).collect();
            let schema: TableSchema = serde_json::from_value(serde_json::json!({ "table": table, "foreign_keys": fks })).unwrap();
            (format!("r_{table}"), std::sync::Arc::new(schema))
        };
        let schemas = std::collections::HashMap::from([entity("a", &["b", "a", "elsewhere"]), entity("b", &["c"]), entity("c", &["a"]), entity("d", &[])]);
        let routes: Vec<String> = ["r_d", "r_a", "r_b", "r_c"].map(String::from).to_vec();
        assert_eq!(creation_order(&routes, &schemas), ["r_d", "r_c", "r_b", "r_a"]);
    }

    #[test]
    fn test_generate_table_with_default() {
        let repo = Arc::new(MockDbRepo);
        // Use "mysql" dialect for testing as it was the context of the issue
        let store = SqlStore::new(repo, "mysql".to_string());

        let mut schema = TableSchema {
            table: "test_table".to_string(),
            ..Default::default()
        };
        schema.columns.push(Column {
            decrypt_roles: Vec::new(),
            compute: String::new(),
            required_when: String::new(),
            name: "col_default".to_string(),
            type_data: "tinyint".to_string(),
            nullable: false,
            default: Some("0".to_string()),
            auto_increment: false,
            function: "".to_string(),
            function_endpoint: "".to_string(),
            function_endpoint_path: "".to_string(),
            encrypt: false,
            collate: "".to_string(),
            ..Default::default()
        });
        schema.primary_key = PrimaryKey { columns: vec![] }; // No PK for simple test

        let (sql, _) = generate_table(&store, &schema);
        
        println!("Generated SQL: {}", sql);
        assert!(sql.contains("DEFAULT 0"), "SQL should contain DEFAULT 0");
    }
}

