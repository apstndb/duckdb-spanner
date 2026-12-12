mod omni_tls;
mod read_requests;
mod spanemuboost;
mod table_sql;
mod tls_support;

use std::ops::Deref;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use duckdb::Connection;
use duckdb_spanner::register_static_extension;
use google_cloud_auth::credentials::anonymous::Builder as Anonymous;
use google_cloud_spanner::client::{DatabaseClient, Spanner};
use google_cloud_spanner::result::Row as SpannerRow;
use google_cloud_spanner::statement::Statement;
use google_cloud_spanner::value::FromValue;
use google_cloud_spanner_admin_database_v1::model::DatabaseDialect;
use tokio::runtime::Runtime;

// ═══════════════════════════════════════════════════════════════════════════
// Shared test infrastructure
// ═══════════════════════════════════════════════════════════════════════════

#[allow(deprecated)] // Same MinGW-compatible provider as the extension.
fn ensure_rustls_provider() {
    static PROVIDER: OnceLock<()> = OnceLock::new();
    PROVIDER.get_or_init(|| {
        // The library builds the official Google Cloud clients without their
        // default aws-lc provider so MinGW artifacts link cleanly. Tests install
        // the same process-wide provider before either testcontainers or the
        // Spanner clients build TLS configuration.
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}

/// Dedicated tokio runtime for test setup and Spanner client calls.
/// Separate from the library's TOKIO_RUNTIME to avoid any interaction.
fn test_runtime() -> &'static Runtime {
    static RT: OnceLock<Runtime> = OnceLock::new();
    RT.get_or_init(|| {
        ensure_rustls_provider();
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap()
    })
}

/// Start the Spanner emulator (once) — container + instance only.
/// Databases are created separately via [`SpanEmuBoost::create_database`].
fn get_emulator() -> &'static spanemuboost::SpanEmuBoost {
    static EMU: OnceLock<spanemuboost::SpanEmuBoost> = OnceLock::new();
    EMU.get_or_init(|| {
        test_runtime().block_on(async {
            spanemuboost::SpanEmuBoost::builder()
                .start()
                .await
                .expect("Failed to start emulator")
        })
    })
}

/// GoogleSQL database with read-only test tables and seed data.
fn get_gsql_db() -> &'static spanemuboost::SpanEmuDatabase {
    static DB: OnceLock<spanemuboost::SpanEmuDatabase> = OnceLock::new();
    DB.get_or_init(|| {
        let emu = get_emulator();
        test_runtime().block_on(async {
            emu.create_database(
                "gsql-read",
                DatabaseDialect::GoogleStandardSql,
                vec![
                    "CREATE TABLE ScalarTypes (\
                        Id INT64 NOT NULL, BoolCol BOOL, Int64Col INT64, Float64Col FLOAT64, \
                        StringCol STRING(MAX), BytesCol BYTES(MAX), DateCol DATE, \
                        TimestampCol TIMESTAMP\
                    ) PRIMARY KEY (Id)".into(),
                    "CREATE TABLE NullableKey (Id INT64, Label STRING(12)) PRIMARY KEY (Id)".into(),
                    "CREATE TABLE SelectKeys (Label STRING(16) NOT NULL, Tenant INT64 NOT NULL)
                     PRIMARY KEY (Tenant, Label)".into(),
                    "CREATE TABLE EmptyTable (Id INT64 NOT NULL, Name STRING(MAX)) PRIMARY KEY (Id)".into(),
                    "CREATE TABLE NumericTypes (\
                        Id INT64 NOT NULL, NumCol NUMERIC, JsonCol JSON\
                    ) PRIMARY KEY (Id)".into(),
                    "CREATE TABLE ArrayTypes (\
                        Id INT64 NOT NULL, IntArray ARRAY<INT64>, StrArray ARRAY<STRING(MAX)>\
                    ) PRIMARY KEY (Id)".into(),
                    "CREATE TABLE UuidTypes (\
                        Id INT64 NOT NULL, UuidCol UUID\
                    ) PRIMARY KEY (Id)".into(),
                    "CREATE TABLE CopyTarget (\
                        Id INT64 NOT NULL, Name STRING(MAX), Value FLOAT64\
                    ) PRIMARY KEY (Id)".into(),
                    "CREATE TABLE CopyTypes (\
                        Id INT64 NOT NULL, BoolCol BOOL, Int64Col INT64, Float64Col FLOAT64, \
                        StringCol STRING(MAX), DateCol DATE, TimestampCol TIMESTAMP\
                    ) PRIMARY KEY (Id)".into(),
                    // Doubled is a generated column between the writable columns; COPY
                    // must skip it and map source columns onto Id/Amount/Label.
                    "CREATE TABLE CopyGenerated (\
                        Id INT64 NOT NULL, Amount INT64, \
                        Doubled INT64 AS (Amount * 2) STORED, Label STRING(MAX)\
                    ) PRIMARY KEY (Id)".into(),
                    "CREATE TABLE InterleavedParent (Id INT64 NOT NULL) PRIMARY KEY (Id)".into(),
                    "CREATE TABLE InterleavedChild (\
                        Id INT64 NOT NULL, ChildId INT64 NOT NULL\
                    ) PRIMARY KEY (Id, ChildId), INTERLEAVE IN PARENT InterleavedParent ON DELETE CASCADE".into(),
                    "CREATE VIEW ScalarTypesView SQL SECURITY INVOKER AS \
                     SELECT ScalarTypes.Id AS Id, ScalarTypes.StringCol AS StringCol FROM ScalarTypes".into(),
                ],
                vec![
                    "INSERT INTO ScalarTypes (Id, BoolCol, Int64Col, Float64Col, StringCol, BytesCol, DateCol, TimestampCol) \
                     VALUES (1, true, 42, 3.125, 'hello', b'hello', DATE '2024-01-15', TIMESTAMP '2024-06-15T10:30:00Z')".into(),
                    "INSERT INTO ScalarTypes (Id, BoolCol, Int64Col, Float64Col, StringCol, BytesCol, DateCol, TimestampCol) \
                     VALUES (2, false, -100, 2.625, 'world', b'world', DATE '1999-12-31', TIMESTAMP '2000-01-01T00:00:00Z')".into(),
                    "INSERT INTO ScalarTypes (Id, BoolCol, Int64Col, Float64Col, StringCol, BytesCol, DateCol, TimestampCol) \
                     VALUES (3, NULL, NULL, NULL, NULL, NULL, NULL, NULL)".into(),
                    "INSERT INTO NullableKey (Id, Label) VALUES (NULL,'null-key'),(10,'ten')".into(),
                    "INSERT INTO SelectKeys (Tenant, Label) VALUES (1,'a'),(1,'b'),(2,'a')".into(),
                    "INSERT INTO NumericTypes (Id, NumCol, JsonCol) VALUES (1, 123.456789, JSON '{\"key\": \"value\"}')".into(),
                    "INSERT INTO NumericTypes (Id, NumCol, JsonCol) VALUES (2, -99999.999999999, NULL)".into(),
                    "INSERT INTO ArrayTypes (Id, IntArray, StrArray) VALUES (1, [10, 20, 30], ['a', 'b', 'c'])".into(),
                    "INSERT INTO ArrayTypes (Id, IntArray, StrArray) VALUES (2, [], [])".into(),
                    "INSERT INTO ArrayTypes (Id, IntArray, StrArray) VALUES (3, NULL, NULL)".into(),
                    "INSERT INTO UuidTypes (Id, UuidCol) VALUES (1, '550e8400-e29b-41d4-a716-446655440000')".into(),
                    "INSERT INTO UuidTypes (Id, UuidCol) VALUES (2, NULL)".into(),
                ],
            ).await.expect("Failed to create GoogleSQL read database")
        })
    })
}

/// Isolated GoogleSQL database for DDL tests (no tables pre-created).
fn get_gsql_ddl_db() -> &'static spanemuboost::SpanEmuDatabase {
    static DB: OnceLock<spanemuboost::SpanEmuDatabase> = OnceLock::new();
    DB.get_or_init(|| {
        let emu = get_emulator();
        test_runtime().block_on(async {
            emu.create_database(
                "gsql-ddl",
                DatabaseDialect::GoogleStandardSql,
                vec![],
                vec![],
            )
            .await
            .expect("Failed to create GoogleSQL DDL database")
        })
    })
}

async fn database_client_for(db: &spanemuboost::SpanEmuDatabase) -> DatabaseClient {
    let spanner = Spanner::builder()
        .with_endpoint(format!("http://{}", db.emulator_host()))
        .with_credentials(Anonymous::new().build())
        .build()
        .await
        .unwrap();
    spanner
        .database_client(db.database_path())
        .build()
        .await
        .unwrap()
}

trait RowColumnExt {
    fn column<T: FromValue>(&self, idx: usize) -> google_cloud_spanner::Result<T>;
}

impl RowColumnExt for SpannerRow {
    fn column<T: FromValue>(&self, idx: usize) -> google_cloud_spanner::Result<T> {
        self.get(idx)
    }
}

fn numeric_column(row: &SpannerRow, idx: usize) -> bigdecimal::BigDecimal {
    row.raw_values()
        .get(idx)
        .and_then(|value| value.as_str())
        .expect("NUMERIC value should be encoded as string")
        .parse()
        .expect("valid NUMERIC decimal")
}

/// Get a shared Spanner data client connected to the GoogleSQL read database.
fn spanner_client() -> Arc<DatabaseClient> {
    static CLIENT: OnceLock<Arc<DatabaseClient>> = OnceLock::new();
    CLIENT
        .get_or_init(|| {
            let db = get_gsql_db();
            test_runtime().block_on(async { Arc::new(database_client_for(db).await) })
        })
        .clone()
}

/// Execute a Spanner SQL query and return all rows.
fn exec_spanner(sql: &str) -> Vec<SpannerRow> {
    let client = spanner_client();
    test_runtime().block_on(async {
        let tx = client.single_use().build();
        let stmt = Statement::builder(sql).build();
        let mut iter = tx.execute_query(stmt).await.unwrap();
        let mut rows = Vec::new();
        while let Some(row) = iter.next().await.transpose().unwrap() {
            rows.push(row);
        }
        rows
    })
}

/// Execute a Spanner SQL query expecting exactly one row.
fn exec_spanner_one(sql: &str) -> SpannerRow {
    let rows = exec_spanner(sql);
    assert_eq!(
        rows.len(),
        1,
        "Expected 1 row for SQL: {sql}, got {}",
        rows.len()
    );
    rows.into_iter().next().unwrap()
}

fn exec_spanner_on(db: &spanemuboost::SpanEmuDatabase, sql: &str) -> Vec<SpannerRow> {
    test_runtime().block_on(async {
        let client = database_client_for(db).await;
        let tx = client.single_use().build();
        let stmt = Statement::builder(sql).build();
        let mut iter = tx.execute_query(stmt).await.unwrap();
        let mut rows = Vec::new();
        while let Some(row) = iter.next().await.transpose().unwrap() {
            rows.push(row);
        }
        rows
    })
}

// DuckDB extension helpers

struct OwnedTestDatabase(duckdb::ffi::duckdb_database);

impl Drop for OwnedTestDatabase {
    fn drop(&mut self) {
        if !self.0.is_null() {
            unsafe { duckdb::ffi::duckdb_close(&mut self.0) };
        }
    }
}

struct OwnedTestConnection(duckdb::ffi::duckdb_connection);

impl Drop for OwnedTestConnection {
    fn drop(&mut self) {
        if !self.0.is_null() {
            unsafe { duckdb::ffi::duckdb_disconnect(&mut self.0) };
        }
    }
}

struct ExtensionTestConnection {
    connection: Option<Connection>,
    raw_connection: Option<OwnedTestConnection>,
    database: Option<OwnedTestDatabase>,
}

impl ExtensionTestConnection {
    fn raw_connection(&self) -> duckdb::ffi::duckdb_connection {
        self.raw_connection.as_ref().unwrap().0
    }
}

impl Deref for ExtensionTestConnection {
    type Target = Connection;

    fn deref(&self) -> &Self::Target {
        self.connection.as_ref().unwrap()
    }
}

impl Drop for ExtensionTestConnection {
    fn drop(&mut self) {
        drop(self.connection.take());
        drop(self.raw_connection.take());
        drop(self.database.take());
    }
}

/// Open an in-memory DuckDB database with the same one-shot registration path
/// as the loadable extension.
fn create_duckdb_connection() -> ExtensionTestConnection {
    let _ = get_gsql_db(); // ensure emulator + database are ready
    open_extension_connection()
}

fn open_extension_connection() -> ExtensionTestConnection {
    register_static_extension().expect("register v2 static descriptor");
    unsafe {
        let mut db: duckdb::ffi::duckdb_database = std::ptr::null_mut();
        let mut error = std::ptr::null_mut();
        let status = duckdb::ffi::duckdb_open_ext(
            c":memory:".as_ptr(),
            &mut db,
            std::ptr::null_mut(),
            &mut error,
        );
        let detail = if error.is_null() {
            String::new()
        } else {
            let detail = std::ffi::CStr::from_ptr(error)
                .to_string_lossy()
                .into_owned();
            duckdb::ffi::duckdb_free(error.cast());
            detail
        };
        let database = OwnedTestDatabase(db);
        assert_eq!(
            status,
            duckdb::ffi::DuckDBSuccess,
            "duckdb_open failed: {detail}"
        );
        assert!(!database.0.is_null());

        let mut raw_con: duckdb::ffi::duckdb_connection = std::ptr::null_mut();
        let status = duckdb::ffi::duckdb_connect(db, &mut raw_con);
        let raw_connection = OwnedTestConnection(raw_con);
        assert_eq!(status, duckdb::ffi::DuckDBSuccess, "duckdb_connect failed");
        assert!(!raw_connection.0.is_null());

        let conn = Connection::open_from_raw(db).unwrap();
        ExtensionTestConnection {
            connection: Some(conn),
            raw_connection: Some(raw_connection),
            database: Some(database),
        }
    }
}

#[test]
fn test_config_option_registration_survives_builder_cleanup() {
    let conn = open_extension_connection();
    conn.execute_batch(
        "SET spanner_project = 'config-lifetime-test'; SET spanner_endpoint_mode = 'omni'",
    )
    .unwrap();
    let value: String = conn
        .query_row("SELECT current_setting('spanner_project')", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(value, "config-lifetime-test");
    let endpoint_mode: String = conn
        .query_row(
            "SELECT current_setting('spanner_endpoint_mode')",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(endpoint_mode, "omni");
}

#[test]
fn test_endpoint_mode_is_enforced_on_every_connection_surface() {
    let conn = open_extension_connection();
    let database = "projects/p/instances/i/databases/d";
    let cases = [
        format!(
            "SELECT * FROM spanner_query_plan('SELECT 1', database_path := '{database}', \
             endpoint := 'http://custom.example', endpoint_mode := 'custom')"
        ),
        format!(
            "SELECT * FROM spanner_table_sql('T', database_path := '{database}', \
             endpoint := 'http://custom.example', endpoint_mode := 'custom')"
        ),
        format!(
            "SELECT * FROM spanner_query('SELECT 1', database_path := '{database}', \
             endpoint := 'http://custom.example', endpoint_mode := 'custom')"
        ),
        format!(
            "SELECT * FROM spanner_scan('T', database_path := '{database}', \
             endpoint := 'http://custom.example', endpoint_mode := 'custom')"
        ),
        format!(
            "SELECT * FROM spanner_tables(database_path := '{database}', \
             endpoint := 'http://custom.example', endpoint_mode := 'custom')"
        ),
        format!(
            "SELECT * FROM spanner_ddl('CREATE TABLE T (Id INT64) PRIMARY KEY (Id)', \
             database_path := '{database}', endpoint := 'http://custom.example', \
             endpoint_mode := 'custom')"
        ),
        format!(
            "SELECT * FROM spanner_ddl_async('CREATE TABLE T (Id INT64) PRIMARY KEY (Id)', \
             database_path := '{database}', endpoint := 'http://custom.example', \
             endpoint_mode := 'custom')"
        ),
        format!(
            "SELECT * FROM spanner_operations(database_path := '{database}', \
             endpoint := 'http://custom.example', endpoint_mode := 'custom')"
        ),
        format!(
            "COPY (SELECT 1::BIGINT AS Id) TO 'T' (FORMAT spanner, \
             database_path '{database}', endpoint 'http://custom.example', \
             endpoint_mode 'custom')"
        ),
    ];

    for sql in cases {
        let error = conn.execute_batch(&sql).unwrap_err().to_string();
        assert!(
            error.contains("endpoint_mode 'custom' requires an https endpoint"),
            "unexpected error for {sql}: {error}"
        );
    }
}

fn vtab_query_sql(spanner_sql: &str) -> String {
    let db = get_gsql_db();
    format!(
        "SELECT * FROM spanner_query('{}', database_path := '{}', endpoint := '{}')",
        spanner_sql,
        db.database_path(),
        db.emulator_host()
    )
}

fn vtab_query_sql_with(spanner_sql: &str, extra_params: &str) -> String {
    let db = get_gsql_db();
    format!(
        "SELECT * FROM spanner_query('{}', database_path := '{}', endpoint := '{}', {})",
        spanner_sql,
        db.database_path(),
        db.emulator_host(),
        extra_params
    )
}

fn vtab_scan_sql_with(table: &str, extra_params: &str) -> String {
    let db = get_gsql_db();
    format!(
        "SELECT * FROM spanner_scan('{}', database_path := '{}', endpoint := '{}', {})",
        table,
        db.database_path(),
        db.emulator_host(),
        extra_params
    )
}

fn vtab_scan_sql(table: &str) -> String {
    let db = get_gsql_db();
    format!(
        "SELECT * FROM spanner_scan('{}', database_path := '{}', endpoint := '{}')",
        table,
        db.database_path(),
        db.emulator_host()
    )
}

const NESTED_RUNTIME_CHILD: &str = "DUCKDB_SPANNER_NESTED_RUNTIME_CHILD";
const NESTED_RUNTIME_DATABASE: &str = "DUCKDB_SPANNER_NESTED_RUNTIME_DATABASE";
const NESTED_RUNTIME_ENDPOINT: &str = "DUCKDB_SPANNER_NESTED_RUNTIME_ENDPOINT";
const NESTED_RUNTIME_ADMIN_ENDPOINT: &str = "DUCKDB_SPANNER_NESTED_RUNTIME_ADMIN_ENDPOINT";
const NESTED_RUNTIME_MARKER: &str = "DUCKDB_SPANNER_NESTED_RUNTIME_MARKER";
const NESTED_RUNTIME_SUBPROCESS_TIMEOUT: Duration = Duration::from_secs(120);

fn run_nested_runtime_subprocess(test_name: &str) {
    let db = get_gsql_db();
    let marker = std::env::temp_dir().join(format!(
        "duckdb-spanner-runtime-bridge-{}-{test_name}",
        std::process::id()
    ));
    let _ = std::fs::remove_file(&marker);

    let mut child = std::process::Command::new(std::env::current_exe().unwrap())
        .arg("--exact")
        .arg(test_name)
        .arg("--nocapture")
        .env(NESTED_RUNTIME_CHILD, "1")
        .env(NESTED_RUNTIME_DATABASE, db.database_path())
        .env(NESTED_RUNTIME_ENDPOINT, db.emulator_host())
        .env(NESTED_RUNTIME_ADMIN_ENDPOINT, db.admin_host())
        .env(NESTED_RUNTIME_MARKER, &marker)
        .spawn()
        .expect("failed to start nested-runtime regression subprocess");

    let deadline = Instant::now() + NESTED_RUNTIME_SUBPROCESS_TIMEOUT;
    let status = loop {
        if let Some(status) = child
            .try_wait()
            .expect("failed to poll nested-runtime regression subprocess")
        {
            break status;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("nested-runtime regression subprocess timed out: {test_name}");
        }
        std::thread::sleep(Duration::from_millis(20));
    };

    assert!(
        status.success(),
        "nested-runtime regression subprocess failed: {test_name} ({status})"
    );
    let marker_contents =
        std::fs::read_to_string(&marker).expect("child test did not write its completion marker");
    let _ = std::fs::remove_file(marker);
    assert_eq!(marker_contents, "ok");
}

fn nested_runtime_duckdb_regression() {
    let database = std::env::var(NESTED_RUNTIME_DATABASE).unwrap();
    let endpoint = std::env::var(NESTED_RUNTIME_ENDPOINT).unwrap();
    let admin_endpoint = std::env::var(NESTED_RUNTIME_ADMIN_ENDPOINT).unwrap();
    let conn = open_extension_connection();

    let query_sql = format!(
        "SELECT Id FROM spanner_query(\
         'SELECT Id FROM ScalarTypes ORDER BY Id', \
         database_path := '{database}', endpoint := '{endpoint}')"
    );
    let query_ids: Vec<i64> = conn
        .prepare(&query_sql)
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(query_ids, vec![1, 2, 3]);

    let scan_sql = format!(
        "SELECT Id FROM spanner_scan('ScalarTypes', \
         database_path := '{database}', endpoint := '{endpoint}') ORDER BY Id"
    );
    let scan_ids: Vec<i64> = conn
        .prepare(&scan_sql)
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(scan_ids, vec![1, 2, 3]);

    let table_count: i64 = conn
        .query_row(
            &format!(
                "SELECT COUNT(*) FROM spanner_tables(\
                 database_path := '{database}', endpoint := '{endpoint}')"
            ),
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert!(table_count > 0);

    let copy_error = conn
        .execute_batch(&format!(
            "COPY (SELECT CAST(1 AS BIGINT) AS Id) \
             TO 'RuntimeOwnerMissingTable' (FORMAT spanner, \
             database_path '{database}', endpoint '{endpoint}')"
        ))
        .unwrap_err()
        .to_string();
    assert!(
        copy_error.contains("Schema discovery failed"),
        "unexpected COPY/schema error: {copy_error}"
    );

    let ddl_error = conn
        .query_row(
            &format!(
                "SELECT operation_name FROM spanner_ddl(\
                 'THIS IS NOT VALID DDL', database_path := '{database}', \
                 endpoint := '{endpoint}', admin_endpoint := '{admin_endpoint}')"
            ),
            [],
            |row| row.get::<_, String>(0),
        )
        .unwrap_err()
        .to_string();
    assert!(!ddl_error.is_empty(), "invalid DDL returned an empty error");

    std::fs::write(std::env::var(NESTED_RUNTIME_MARKER).unwrap(), "ok").unwrap();
}

#[test]
fn test_runtime_bridge_current_thread_subprocess() {
    run_nested_runtime_subprocess("test_runtime_bridge_current_thread_child");
}

#[test]
fn test_runtime_bridge_multithread_subprocess() {
    run_nested_runtime_subprocess("test_runtime_bridge_multithread_child");
}

#[tokio::test(flavor = "current_thread")]
async fn test_runtime_bridge_current_thread_child() {
    if std::env::var_os(NESTED_RUNTIME_CHILD).is_none() {
        return;
    }
    tokio::task::yield_now().await;
    nested_runtime_duckdb_regression();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_runtime_bridge_multithread_child() {
    if std::env::var_os(NESTED_RUNTIME_CHILD).is_none() {
        return;
    }
    tokio::task::yield_now().await;
    nested_runtime_duckdb_regression();
}

// ═══════════════════════════════════════════════════════════════════════════
// Spanner client direct tests — type verification via query expressions
// ═══════════════════════════════════════════════════════════════════════════

#[test]
fn test_spanner_bool() {
    let row = exec_spanner_one("SELECT TRUE AS col");
    assert!(row.column::<bool>(0).unwrap());

    let row = exec_spanner_one("SELECT FALSE AS col");
    assert!(!row.column::<bool>(0).unwrap());
}

#[test]
fn test_spanner_int64() {
    let row = exec_spanner_one("SELECT 42 AS col");
    assert_eq!(row.column::<i64>(0).unwrap(), 42);

    let row = exec_spanner_one("SELECT -100 AS col");
    assert_eq!(row.column::<i64>(0).unwrap(), -100);

    let row = exec_spanner_one("SELECT 9223372036854775807 AS col");
    assert_eq!(row.column::<i64>(0).unwrap(), i64::MAX);
}

#[test]
fn test_spanner_float64() {
    let row = exec_spanner_one("SELECT 3.125 AS col");
    let val = row.column::<f64>(0).unwrap();
    assert!((val - 3.125).abs() < 0.001, "expected ~3.125, got {val}");

    let row = exec_spanner_one("SELECT -2.625 AS col");
    let val = row.column::<f64>(0).unwrap();
    assert!((val + 2.625).abs() < 0.001, "expected ~-2.625, got {val}");
}

#[test]
fn test_spanner_float32() {
    let row = exec_spanner_one("SELECT CAST(1.5 AS FLOAT32) AS col");
    let val = row.column::<f64>(0).unwrap();
    assert!((val - 1.5).abs() < 0.001, "expected ~1.5, got {val}");

    let row = exec_spanner_one("SELECT CAST(-0.25 AS FLOAT32) AS col");
    let val = row.column::<f64>(0).unwrap();
    assert!((val + 0.25).abs() < 0.001, "expected ~-0.25, got {val}");
}

#[test]
fn test_spanner_string() {
    let row = exec_spanner_one("SELECT 'hello' AS col");
    assert_eq!(row.column::<String>(0).unwrap(), "hello");

    let row = exec_spanner_one("SELECT '' AS col");
    assert_eq!(row.column::<String>(0).unwrap(), "");
}

#[test]
fn test_spanner_bytes() {
    let row = exec_spanner_one("SELECT b'hello' AS col");
    assert_eq!(row.column::<Vec<u8>>(0).unwrap(), b"hello");

    let row = exec_spanner_one("SELECT b'' AS col");
    assert_eq!(row.column::<Vec<u8>>(0).unwrap(), b"");
}

#[test]
fn test_spanner_date() {
    let row = exec_spanner_one("SELECT DATE '2024-01-15' AS col");
    let date = row.column::<time::Date>(0).unwrap();
    assert_eq!(date.year(), 2024);
    assert_eq!(date.month(), time::Month::January);
    assert_eq!(date.day(), 15);

    let row = exec_spanner_one("SELECT DATE '1999-12-31' AS col");
    let date = row.column::<time::Date>(0).unwrap();
    assert_eq!(date.year(), 1999);
    assert_eq!(date.month(), time::Month::December);
    assert_eq!(date.day(), 31);
}

#[test]
fn test_spanner_timestamp() {
    let row = exec_spanner_one("SELECT TIMESTAMP '2024-06-15T10:30:00Z' AS col");
    let ts = row.column::<time::OffsetDateTime>(0).unwrap();
    assert_eq!(ts.year(), 2024);
    assert_eq!(ts.month(), time::Month::June);
    assert_eq!(ts.day(), 15);
    assert_eq!(ts.hour(), 10);
    assert_eq!(ts.minute(), 30);
}

#[test]
fn test_spanner_numeric() {
    let row = exec_spanner_one("SELECT NUMERIC '123.456789' AS col");
    let bd = numeric_column(&row, 0);
    let expected: bigdecimal::BigDecimal = "123.456789".parse().unwrap();
    assert_eq!(bd, expected);

    let row = exec_spanner_one("SELECT NUMERIC '-99999.999999999' AS col");
    let bd = numeric_column(&row, 0);
    let expected: bigdecimal::BigDecimal = "-99999.999999999".parse().unwrap();
    assert_eq!(bd, expected);
}

#[test]
fn test_spanner_json() {
    let row = exec_spanner_one("SELECT JSON '{\"key\": \"value\"}' AS col");
    let val = row.column::<String>(0).unwrap();
    assert!(val.contains("key"), "expected JSON with 'key', got {val}");
    assert!(
        val.contains("value"),
        "expected JSON with 'value', got {val}"
    );
}

#[test]
fn test_spanner_uuid() {
    // UUID requires a table column (no UUID literal support in queries)
    let row = exec_spanner_one("SELECT CAST(UuidCol AS STRING) FROM UuidTypes WHERE Id = 1");
    assert_eq!(
        row.column::<String>(0).unwrap(),
        "550e8400-e29b-41d4-a716-446655440000"
    );

    let row = exec_spanner_one("SELECT UuidCol IS NULL FROM UuidTypes WHERE Id = 2");
    assert!(row.column::<bool>(0).unwrap());
}

#[test]
fn test_spanner_interval() {
    let row = exec_spanner_one("SELECT INTERVAL 1 DAY AS col");
    let val = row.column::<String>(0).unwrap();
    assert!(!val.is_empty(), "expected non-empty interval string");

    let row = exec_spanner_one("SELECT INTERVAL 3 HOUR + INTERVAL 30 MINUTE AS col");
    let val = row.column::<String>(0).unwrap();
    assert!(!val.is_empty(), "expected non-empty interval string");

    let row = exec_spanner_one("SELECT INTERVAL 1 YEAR + INTERVAL 6 MONTH AS col");
    let val = row.column::<String>(0).unwrap();
    assert!(!val.is_empty(), "expected non-empty interval string");
}

#[test]
fn test_spanner_array_int64() {
    let row = exec_spanner_one("SELECT [10, 20, 30] AS col");
    assert_eq!(row.column::<Vec<i64>>(0).unwrap(), vec![10, 20, 30]);
}

#[test]
fn test_spanner_array_string() {
    let row = exec_spanner_one("SELECT ['a', 'b', 'c'] AS col");
    assert_eq!(row.column::<Vec<String>>(0).unwrap(), vec!["a", "b", "c"]);
}

#[test]
fn test_spanner_array_empty() {
    let row = exec_spanner_one("SELECT ARRAY<INT64>[] AS col");
    let val = row.column::<Vec<i64>>(0).unwrap();
    assert!(val.is_empty());
}

#[test]
fn test_spanner_null_scalar() {
    let row = exec_spanner_one("SELECT CAST(NULL AS STRING) AS col");
    assert!(row.column::<Option<String>>(0).unwrap().is_none());

    let row = exec_spanner_one("SELECT CAST(NULL AS INT64) AS col");
    assert!(row.column::<Option<i64>>(0).unwrap().is_none());

    let row = exec_spanner_one("SELECT CAST(NULL AS BOOL) AS col");
    assert!(row.column::<Option<bool>>(0).unwrap().is_none());

    let row = exec_spanner_one("SELECT CAST(NULL AS FLOAT64) AS col");
    assert!(row.column::<Option<f64>>(0).unwrap().is_none());

    let row = exec_spanner_one("SELECT CAST(NULL AS DATE) AS col");
    assert!(row.column::<Option<time::Date>>(0).unwrap().is_none());

    let row = exec_spanner_one("SELECT CAST(NULL AS TIMESTAMP) AS col");
    assert!(
        row.column::<Option<time::OffsetDateTime>>(0)
            .unwrap()
            .is_none()
    );
}

#[test]
fn test_spanner_null_array() {
    let row = exec_spanner_one("SELECT CAST(NULL AS ARRAY<INT64>) AS col");
    assert!(row.column::<Option<Vec<i64>>>(0).unwrap().is_none());
}

#[test]
fn test_spanner_struct_expression() {
    // STRUCT via query expression (not a column type)
    let rows = exec_spanner("SELECT ARRAY(SELECT AS STRUCT 'hello' AS name, 42 AS age) AS col");
    assert_eq!(rows.len(), 1);
}

// ═══════════════════════════════════════════════════════════════════════════
// Spanner client tests — table-backed queries
// ═══════════════════════════════════════════════════════════════════════════

#[test]
fn test_spanner_table_row_count() {
    let rows = exec_spanner("SELECT Id FROM ScalarTypes ORDER BY Id");
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0].column::<i64>(0).unwrap(), 1);
    assert_eq!(rows[1].column::<i64>(0).unwrap(), 2);
    assert_eq!(rows[2].column::<i64>(0).unwrap(), 3);
}

#[test]
fn test_spanner_table_mixed_types() {
    let row = exec_spanner_one(
        "SELECT BoolCol, Int64Col, Float64Col, StringCol FROM ScalarTypes WHERE Id = 1",
    );
    assert!(row.column::<bool>(0).unwrap());
    assert_eq!(row.column::<i64>(1).unwrap(), 42);
    let f = row.column::<f64>(2).unwrap();
    assert!((f - 3.125).abs() < 0.001);
    assert_eq!(row.column::<String>(3).unwrap(), "hello");
}

#[test]
fn test_spanner_table_null_row() {
    let row = exec_spanner_one("SELECT BoolCol, Int64Col, StringCol FROM ScalarTypes WHERE Id = 3");
    assert!(row.column::<Option<bool>>(0).unwrap().is_none());
    assert!(row.column::<Option<i64>>(1).unwrap().is_none());
    assert!(row.column::<Option<String>>(2).unwrap().is_none());
}

#[test]
fn test_spanner_table_bytes() {
    let row = exec_spanner_one("SELECT BytesCol FROM ScalarTypes WHERE Id = 1");
    assert_eq!(row.column::<Vec<u8>>(0).unwrap(), b"hello");
}

#[test]
fn test_spanner_table_date_timestamp() {
    let row = exec_spanner_one("SELECT DateCol, TimestampCol FROM ScalarTypes WHERE Id = 1");
    let date = row.column::<time::Date>(0).unwrap();
    assert_eq!(date.year(), 2024);
    assert_eq!(date.month(), time::Month::January);
    assert_eq!(date.day(), 15);
    let ts = row.column::<time::OffsetDateTime>(1).unwrap();
    assert_eq!(ts.year(), 2024);
    assert_eq!(ts.month(), time::Month::June);
}

#[test]
fn test_spanner_table_numeric_json() {
    let row = exec_spanner_one("SELECT NumCol, JsonCol FROM NumericTypes WHERE Id = 1");
    let bd = numeric_column(&row, 0);
    let expected: bigdecimal::BigDecimal = "123.456789".parse().unwrap();
    assert_eq!(bd, expected);
    let json = row.column::<String>(1).unwrap();
    assert!(json.contains("key"));
}

#[test]
fn test_spanner_table_array() {
    let row = exec_spanner_one("SELECT IntArray, StrArray FROM ArrayTypes WHERE Id = 1");
    assert_eq!(row.column::<Vec<i64>>(0).unwrap(), vec![10, 20, 30]);
    assert_eq!(row.column::<Vec<String>>(1).unwrap(), vec!["a", "b", "c"]);
}

#[test]
fn test_spanner_table_array_empty() {
    let row = exec_spanner_one("SELECT IntArray, StrArray FROM ArrayTypes WHERE Id = 2");
    assert!(row.column::<Vec<i64>>(0).unwrap().is_empty());
    assert!(row.column::<Vec<String>>(1).unwrap().is_empty());
}

#[test]
fn test_spanner_table_array_null() {
    let row = exec_spanner_one("SELECT IntArray, StrArray FROM ArrayTypes WHERE Id = 3");
    assert!(row.column::<Option<Vec<i64>>>(0).unwrap().is_none());
    assert!(row.column::<Option<Vec<String>>>(1).unwrap().is_none());
}

#[test]
fn test_spanner_empty_table() {
    let rows = exec_spanner("SELECT * FROM EmptyTable");
    assert!(rows.is_empty());
}

#[test]
fn test_spanner_filtering() {
    let rows = exec_spanner("SELECT StringCol FROM ScalarTypes WHERE Id = 2");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].column::<String>(0).unwrap(), "world");

    let rows = exec_spanner("SELECT * FROM ScalarTypes WHERE Id = 999");
    assert!(rows.is_empty());
}

// ═══════════════════════════════════════════════════════════════════════════
// DuckDB VTab E2E tests — spanner_query
// ═══════════════════════════════════════════════════════════════════════════

#[test]
fn test_variant_query_null_contract_and_exact_values() {
    let conn = create_duckdb_connection();
    let db = get_gsql_db();
    conn.execute_batch(&format!(
        "SET spanner_database_path = '{}'; SET spanner_endpoint = '{}'",
        db.database_path(),
        db.emulator_host()
    ))
    .unwrap();

    let native_distinction: bool = conn
        .query_row(
            "SELECT J IS NOT NULL AND N IS NULL FROM spanner_query(\
         'SELECT JSON ''null'' AS J, CAST(NULL AS JSON) AS N', parallelism_mode := 'off')",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert!(native_distinction);

    // Cast back in SQL: duckdb-rs does not decode VARIANT directly. Exercise
    // the extension functions, including nested JSON, rather than local casts.
    let contract: bool = conn.query_row(
        "SELECT J IS NULL AND N IS NULL AND A[1] IS NULL AND A[2] IS NULL \
         AND variant_typeof(A) = 'ARRAY(2)' AND O::JSON::VARCHAR = '{\"present\":null}' \
         AND variant_typeof(S) = 'VARCHAR' AND S::VARCHAR = '{\"type\":\"INT64\",\"value\":\"42\"}' \
         AND I::BIGINT = 9007199254740993 \
         AND D::DECIMAL(38,9) = 9007199254740993.123456789 \
         FROM spanner_query_variant('SELECT JSON ''null'' AS J, CAST(NULL AS JSON) AS N, \
         [JSON ''null'', CAST(NULL AS JSON)] AS A, JSON ''{\"present\":null}'' AS O, \
         ''{\"type\":\"INT64\",\"value\":\"42\"}'' AS S, \
         CAST(9007199254740993 AS INT64) AS I, NUMERIC ''9007199254740993.123456789'' AS D', \
         parallelism_mode := 'off')",
        [], |row| row.get(0),
    ).unwrap();
    assert!(contract);
}

#[test]
fn test_variant_query_params_and_scan_projection() {
    let conn = create_duckdb_connection();
    let db = get_gsql_db();
    conn.execute_batch(&format!(
        "SET spanner_database_path = '{}'; SET spanner_endpoint = '{}'",
        db.database_path(),
        db.emulator_host()
    ))
    .unwrap();
    let id: i64 = conn
        .query_row(
            "SELECT Id::BIGINT FROM spanner_query_variant(\
         'SELECT Id FROM ScalarTypes WHERE Id > @minimum', \
         params := {'minimum': 2::BIGINT}, parallelism_mode := 'off')",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(id, 3);

    // Rebinding a different native parameter must not reuse the previous
    // query's value or change the wrapper's result shape.
    for (minimum, expected) in [(0, 3), (2, 1), (3, 0), (0, 3)] {
        let count: i64 = conn
            .query_row(
                &format!(
                    "SELECT count(*) FROM spanner_query_variant(\
                     'SELECT Id FROM ScalarTypes WHERE Id > @minimum', \
                     params := {{'minimum': {minimum}::BIGINT}}, parallelism_mode := 'off')"
                ),
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(count, expected);
    }

    let scan = "spanner_scan_variant('ScalarTypes', dialect := 'googlesql', \
                parallelism_mode := 'off', priority := 'low')";
    let projected: (i64, i64, String) = conn
        .query_row(
            &format!(
                "SELECT Id::BIGINT, Id::BIGINT, StringCol::VARCHAR FROM {scan} WHERE Id::BIGINT = 2"
            ),
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!(projected, (2, 2, "world".into()));
    let count: i64 = conn
        .query_row(&format!("SELECT count(*) FROM {scan}"), [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(count, 3);

    let count: i64 = conn
        .query_row(
            "SELECT count(*) FROM spanner_scan_variant('ScalarTypes', parallelism_mode := 'auto')",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(count, 3);

    let error = conn
        .prepare(
            "SELECT * FROM spanner_query_variant(\
                            'SELECT Id FROM MissingVariantTable', parallelism_mode := 'off')",
        )
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("MissingVariantTable"),
        "unexpected error: {error}"
    );
    let alive: i64 = conn.query_row("SELECT 42", [], |row| row.get(0)).unwrap();
    assert_eq!(alive, 42);

    for source in [
        "spanner_scan_variant('EmptyTable', parallelism_mode := 'off')",
        "spanner_query_variant('SELECT Id, Name FROM EmptyTable', parallelism_mode := 'off')",
    ] {
        let columns: Vec<(String, String)> = conn
            .prepare(&format!("DESCRIBE SELECT * FROM {source}"))
            .unwrap()
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(
            columns,
            vec![
                ("Id".into(), "VARIANT".into()),
                ("Name".into(), "VARIANT".into())
            ]
        );
        let count: i64 = conn
            .query_row(&format!("SELECT count(*) FROM {source}"), [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(count, 0);
    }
}

#[test]
fn test_variant_postgresql_query_and_scan() {
    let conn = create_pg_duckdb_connection();
    let db = get_pg_db();
    conn.execute_batch(&format!(
        "SET spanner_database_path = '{}'; SET spanner_endpoint = '{}'",
        db.database_path(),
        db.emulator_host()
    ))
    .unwrap();
    let name: String = conn.query_row(
        "SELECT name::VARCHAR FROM spanner_query_variant(\
         'SELECT name FROM users WHERE id = $1', params := {'p1': 2::BIGINT}, parallelism_mode := 'off')",
        [], |row| row.get(0),
    ).unwrap();
    assert_eq!(name, "Bob");
    // PostgreSQL NUMERIC is deliberately a native VARCHAR (its domain exceeds
    // DECIMAL(38,9)); the wrapper preserves that existing representation.
    let values: (bool, String, String) = conn
        .query_row(
            "SELECT bool_col::BOOLEAN, num_col::VARCHAR, json_col::JSON::VARCHAR \
         FROM spanner_scan_variant('pgsql_types', dialect := 'postgresql', \
         parallelism_mode := 'off') WHERE id::BIGINT = 1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert!(values.0);
    assert_eq!(values.1, "123.456789");
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&values.2).unwrap(),
        serde_json::json!({"key": "value"})
    );
}

#[test]
fn test_vtab_query_basic() {
    let conn = create_duckdb_connection();
    let sql = vtab_query_sql("SELECT Id FROM ScalarTypes ORDER BY Id");
    let count: i64 = conn
        .query_row(&format!("SELECT COUNT(*) FROM ({sql})"), [], |r| r.get(0))
        .unwrap();
    assert_eq!(count, 3);
}

#[test]
fn test_vtab_query_projection_pushdown() {
    let conn = create_duckdb_connection();
    let base = vtab_query_sql("SELECT Id, StringCol, Int64Col FROM ScalarTypes WHERE Id = 1");
    let projected: (i64, i64) = conn
        .query_row(&format!("SELECT Int64Col, Id FROM ({base})"), [], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })
        .unwrap();
    assert_eq!(projected, (42, 1));

    let duplicated: (i64, i64) = conn
        .query_row(&format!("SELECT Id, Id FROM ({base})"), [], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })
        .unwrap();
    assert_eq!(duplicated, (1, 1));

    let count: i64 = conn
        .query_row(&format!("SELECT COUNT(*) FROM ({base})"), [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(count, 1);
}

#[test]
fn test_vtab_query_types() {
    let conn = create_duckdb_connection();
    let sql = vtab_query_sql(
        "SELECT BoolCol, Int64Col, Float64Col, StringCol FROM ScalarTypes WHERE Id = 1",
    );
    let (b, i, f, s): (bool, i64, f64, String) = conn
        .query_row(&sql, [], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
        })
        .unwrap();
    assert!(b);
    assert_eq!(i, 42);
    assert!((f - 3.125).abs() < 0.001);
    assert_eq!(s, "hello");
}

#[test]
fn test_vtab_query_date_timestamp() {
    let conn = create_duckdb_connection();
    let sql = vtab_query_sql(
        "SELECT CAST(DateCol AS STRING), CAST(TimestampCol AS STRING) FROM ScalarTypes WHERE Id = 1",
    );
    let (date_str, ts_str): (String, String) = conn
        .query_row(&sql, [], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap();
    assert_eq!(date_str, "2024-01-15");
    assert!(
        ts_str.contains("2024-06-15"),
        "expected timestamp containing '2024-06-15', got {ts_str}"
    );
}

#[test]
fn test_vtab_query_numeric_json() {
    let conn = create_duckdb_connection();
    let sql =
        vtab_query_sql("SELECT CAST(NumCol AS STRING), JsonCol FROM NumericTypes WHERE Id = 1");
    let (num, json): (String, String) = conn
        .query_row(&sql, [], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap();
    assert!(
        num.contains("123.456789"),
        "expected numeric containing '123.456789', got {num}"
    );
    assert!(
        json.contains("key"),
        "expected JSON containing 'key', got {json}"
    );
}

#[test]
fn test_vtab_query_empty_table() {
    let conn = create_duckdb_connection();
    let sql = vtab_query_sql("SELECT * FROM EmptyTable");
    let count: i64 = conn
        .query_row(&format!("SELECT COUNT(*) FROM ({sql})"), [], |r| r.get(0))
        .unwrap();
    assert_eq!(count, 0);
}

#[test]
fn test_vtab_query_null() {
    let conn = create_duckdb_connection();
    let sql = vtab_query_sql("SELECT StringCol IS NULL FROM ScalarTypes WHERE Id = 3");
    let is_null: bool = conn.query_row(&sql, [], |r| r.get(0)).unwrap();
    assert!(is_null);
}

#[test]
fn test_vtab_query_duckdb_filtering() {
    let conn = create_duckdb_connection();
    let inner = vtab_query_sql("SELECT Id, StringCol FROM ScalarTypes");
    let count: i64 = conn
        .query_row(
            &format!("SELECT COUNT(*) FROM ({inner}) WHERE Id > 1"),
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(count, 2);
}

#[test]
fn test_vtab_query_duckdb_aggregate() {
    let conn = create_duckdb_connection();
    let inner = vtab_query_sql("SELECT Int64Col FROM ScalarTypes");
    let sum: i64 = conn
        .query_row(&format!("SELECT SUM(Int64Col) FROM ({inner})"), [], |r| {
            r.get(0)
        })
        .unwrap();
    // 42 + (-100) + NULL = -58
    assert_eq!(sum, -58);
}

// ═══════════════════════════════════════════════════════════════════════════
// DuckDB VTab E2E tests — spanner_scan
// ═══════════════════════════════════════════════════════════════════════════

#[test]
fn test_vtab_scan_basic() {
    let conn = create_duckdb_connection();
    let sql = vtab_scan_sql("ScalarTypes");
    let count: i64 = conn
        .query_row(&format!("SELECT COUNT(*) FROM ({sql})"), [], |r| r.get(0))
        .unwrap();
    assert_eq!(count, 3);
}

#[test]
fn explicit_primary_key_selectors() {
    let conn = create_duckdb_connection();
    for (args, expected) in [
        ("keys := [1,3,3]::INTEGER[3]", vec![1, 3]),
        ("keys := []", vec![]),
        ("key_ranges := []", vec![]),
        ("keys := NULL", vec![1, 2, 3]),
        ("key_ranges := [{'start':1,'end':3}]", vec![1, 2]),
        (
            "key_ranges := [{'start':1,'end':3,'start_closed':false,'end_closed':true}]",
            vec![2, 3],
        ),
        (
            "key_ranges := [{'start':1,'end':3,'start_closed':false}]",
            vec![2],
        ),
        (
            "keys := [2], key_ranges := [{'start':1,'end':3,'end_closed':true}]",
            vec![1, 2, 3],
        ),
    ] {
        let sql = vtab_scan_sql_with("ScalarTypes", args);
        let ids = conn
            .prepare(&format!("SELECT Id FROM ({sql}) ORDER BY Id"))
            .unwrap()
            .query_map([], |r| r.get::<_, i64>(0))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(ids, expected, "{args}");
    }
    for (args, expected) in [
        ("keys := [{'Label':'a','Tenant':2}]", "2a"),
        (
            "key_ranges := [{'start':{'Label':'b','Tenant':1},'end':{'Tenant':2,'Label':'a'},'end_closed':true}]",
            "1b,2a",
        ),
    ] {
        let sql = vtab_scan_sql_with("SelectKeys", args);
        let got: String = conn
            .query_row(
                &format!(
                    "SELECT string_agg(Tenant || Label, ',' ORDER BY Tenant, Label) FROM ({sql})"
                ),
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(got, expected);
    }
    let sql = vtab_scan_sql_with("NullableKey", "keys := [NULL::BIGINT]");
    let label: String = conn
        .query_row(&format!("SELECT Label FROM ({sql})"), [], |r| r.get(0))
        .unwrap();
    assert_eq!(label, "null-key");
    let prepared = vtab_scan_sql_with("ScalarTypes", "keys := $1");
    conn.execute_batch(&format!(
        "PREPARE key_lookup AS SELECT sum(Id)::BIGINT FROM ({prepared})"
    ))
    .unwrap();
    for (args, expected) in [
        ("[1,2]", Some(3)),
        ("[2,3]", Some(5)),
        ("[]::BIGINT[]", None),
    ] {
        let got: Option<i64> = conn
            .query_row(&format!("EXECUTE key_lookup({args})"), [], |r| r.get(0))
            .unwrap();
        assert_eq!(got, expected);
    }
    for (table, args, error) in [
        ("ScalarTypes", "keys := 1", "LIST"),
        ("ScalarTypes", "keys := ['2']", "expects"),
        (
            "ScalarTypes",
            "keys := [18446744073709551615::UBIGINT]",
            "exceeds INT64",
        ),
        ("ScalarTypes", "keys := [], index := 'Secondary'", "index"),
        ("ScalarTypes", "key_ranges := [{'start':1}]", "requires end"),
        (
            "ScalarTypes",
            "key_ranges := [{'start':1,'end':3,'start_closed':1}]",
            "BOOLEAN",
        ),
        ("SelectKeys", "keys := [1]", "Composite"),
        (
            "SelectKeys",
            "keys := [{'Label':'a','Wrong':1}]",
            "Missing primary-key",
        ),
    ] {
        let err = conn
            .prepare(&vtab_scan_sql_with(table, args))
            .expect_err("invalid selector accepted")
            .to_string();
        assert!(err.contains(error), "{args}: {err}");
    }
}

#[test]
fn postgres_primary_key_selection() {
    let conn = create_pg_duckdb_connection();
    let sql = pg_vtab_scan_sql_with(
        "public.users",
        "keys := [2], rpc_attempt_timeout_ms := 5000",
    );
    let name: String = conn
        .query_row(&format!("SELECT name FROM ({sql})"), [], |r| r.get(0))
        .unwrap();
    assert_eq!(name, "Bob");
}

#[test]
fn test_vtab_scan_empty_table() {
    let conn = create_duckdb_connection();
    let sql = vtab_scan_sql("EmptyTable");
    let count: i64 = conn
        .query_row(&format!("SELECT COUNT(*) FROM ({sql})"), [], |r| r.get(0))
        .unwrap();
    assert_eq!(count, 0);
}

#[test]
fn test_vtab_scan_projection() {
    let conn = create_duckdb_connection();
    let base = vtab_scan_sql("ScalarTypes");
    let val: String = conn
        .query_row(
            &format!("SELECT StringCol FROM ({base}) WHERE Id = 1"),
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(val, "hello");
}

#[test]
fn test_replacement_scan_spanner_prefix() {
    let conn = create_duckdb_connection();
    let db = get_gsql_db();

    conn.execute_batch(&format!(
        "SET spanner_database_path = '{}'; SET spanner_endpoint = '{}';",
        db.database_path(),
        db.emulator_host()
    ))
    .unwrap();

    let count: i64 = conn
        .query_row("SELECT COUNT(*) FROM \"spanner:ScalarTypes\"", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(count, 3);

    let val: String = conn
        .query_row(
            "SELECT StringCol FROM \"spanner:ScalarTypes\" WHERE Id = 1",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(val, "hello");
}

#[test]
fn test_spanner_tables() {
    let conn = create_duckdb_connection();
    let db = get_gsql_db();
    let tables = format!(
        "spanner_tables(database_path := '{}', endpoint := '{}')",
        db.database_path(),
        db.emulator_host()
    );

    let (table_type, parent_table_name): (String, Option<String>) = conn
        .query_row(
            &format!(
                "SELECT table_type, parent_table_name FROM {tables} WHERE table_name = 'ScalarTypes'"
            ),
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(table_type, "BASE TABLE");
    assert_eq!(parent_table_name, None);

    let default_view_count: i64 = conn
        .query_row(
            &format!("SELECT COUNT(*) FROM {tables} WHERE table_type = 'VIEW'"),
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(default_view_count, 0);

    let (table_name, table_type): (String, String) = conn
        .query_row(
            &format!(
                "SELECT table_name, table_type FROM spanner_tables(\
                 database_path := '{}', endpoint := '{}', table_type := 'VIEW', \
                 table_name := 'ScalarTypesView')",
                db.database_path(),
                db.emulator_host()
            ),
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(table_name, "ScalarTypesView");
    assert_eq!(table_type, "VIEW");

    let parent_table_name: String = conn
        .query_row(
            &format!(
                "SELECT parent_table_name FROM spanner_tables(\
                 database_path := '{}', endpoint := '{}', table_name := 'InterleavedChild')",
                db.database_path(),
                db.emulator_host()
            ),
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(parent_table_name, "InterleavedParent");
}

#[test]
fn test_vtab_scan_types() {
    let conn = create_duckdb_connection();
    let base = vtab_scan_sql("ScalarTypes");

    let b: bool = conn
        .query_row(
            &format!("SELECT BoolCol FROM ({base}) WHERE Id = 1"),
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert!(b);

    let f: f64 = conn
        .query_row(
            &format!("SELECT Float64Col FROM ({base}) WHERE Id = 1"),
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert!((f - 3.125).abs() < 0.001);
}

#[test]
fn test_vtab_endpoint_parameter() {
    let db = get_gsql_db();
    let conn = create_duckdb_connection();
    let sql = format!(
        "SELECT COUNT(*) FROM spanner_query('SELECT 1', database_path := '{}', endpoint := '{}')",
        db.database_path(),
        db.emulator_host(),
    );
    let count: i64 = conn.query_row(&sql, [], |r| r.get(0)).unwrap();
    assert_eq!(count, 1);
}

#[test]
fn test_vtab_query_float32() {
    let conn = create_duckdb_connection();
    let sql = vtab_query_sql("SELECT CAST(1.5 AS FLOAT32) AS col");
    let val: f64 = conn.query_row(&sql, [], |r| r.get(0)).unwrap();
    assert!((val - 1.5).abs() < 0.001, "expected ~1.5, got {val}");
}

#[test]
fn test_vtab_query_bytes() {
    let conn = create_duckdb_connection();
    let sql = vtab_query_sql("SELECT BytesCol FROM ScalarTypes WHERE Id = 1");
    let encoded: String = conn
        .query_row(&format!("SELECT base64(BytesCol) FROM ({sql})"), [], |r| {
            r.get(0)
        })
        .unwrap();
    // b'hello' = base64 'aGVsbG8='
    assert_eq!(encoded, "aGVsbG8=");
}

#[test]
fn test_vtab_query_uuid() {
    let conn = create_duckdb_connection();
    let sql = vtab_query_sql("SELECT UuidCol FROM UuidTypes WHERE Id = 1");
    let val: String = conn
        .query_row(
            &format!("SELECT CAST(UuidCol AS VARCHAR) FROM ({sql})"),
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(val, "550e8400-e29b-41d4-a716-446655440000");
}

#[test]
fn test_vtab_query_interval() {
    let conn = create_duckdb_connection();
    let sql = vtab_query_sql("SELECT INTERVAL 1 DAY AS col");
    let val: String = conn
        .query_row(
            &format!("SELECT CAST(col AS VARCHAR) FROM ({sql})"),
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert!(!val.is_empty(), "expected non-empty interval string");
}

#[test]
fn test_vtab_query_array() {
    let conn = create_duckdb_connection();
    let sql = vtab_query_sql("SELECT IntArray FROM ArrayTypes WHERE Id = 1");
    let count: i64 = conn
        .query_row(&format!("SELECT COUNT(*) FROM ({sql})"), [], |r| r.get(0))
        .unwrap();
    assert_eq!(count, 1);
}

// ═══════════════════════════════════════════════════════════════════════════
// Named parameter tests
// ═══════════════════════════════════════════════════════════════════════════

#[test]
fn test_vtab_query_exact_staleness() {
    let conn = create_duckdb_connection();
    let sql = vtab_query_sql_with("SELECT 1 AS col", "exact_staleness_secs := 0");
    let val: i64 = conn.query_row(&sql, [], |r| r.get(0)).unwrap();
    assert_eq!(val, 1);
}

#[test]
fn test_vtab_query_no_parallelism() {
    let conn = create_duckdb_connection();
    let sql = vtab_query_sql_with(
        "SELECT Id FROM ScalarTypes ORDER BY Id",
        "use_parallelism := false",
    );
    let count: i64 = conn
        .query_row(&format!("SELECT COUNT(*) FROM ({sql})"), [], |r| r.get(0))
        .unwrap();
    assert_eq!(count, 3);
}

#[test]
fn test_vtab_scan_exact_staleness() {
    let conn = create_duckdb_connection();
    let sql = vtab_scan_sql_with("ScalarTypes", "exact_staleness_secs := 0");
    let count: i64 = conn
        .query_row(&format!("SELECT COUNT(*) FROM ({sql})"), [], |r| r.get(0))
        .unwrap();
    assert_eq!(count, 3);
}

// ═══════════════════════════════════════════════════════════════════════════
// Query parameter tests — Spanner client direct
// ═══════════════════════════════════════════════════════════════════════════

#[test]
fn test_spanner_query_params() {
    let client = spanner_client();
    let rows = test_runtime().block_on(async {
        let tx = client.single_use().build();
        let stmt = Statement::builder(
            "SELECT Id, StringCol FROM ScalarTypes WHERE Id = @id AND StringCol = @name",
        )
        .add_param("id", 1_i64)
        .add_param("name", "hello".to_string())
        .build();
        let mut iter = tx.execute_query(stmt).await.unwrap();
        let mut rows = Vec::new();
        while let Some(row) = iter.next().await.transpose().unwrap() {
            rows.push(row);
        }
        rows
    });
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].column::<i64>(0).unwrap(), 1);
    assert_eq!(rows[0].column::<String>(1).unwrap(), "hello");
}

// ═══════════════════════════════════════════════════════════════════════════
// Query parameter tests — VTab E2E
// ═══════════════════════════════════════════════════════════════════════════

#[test]
fn test_vtab_query_params() {
    let conn = create_duckdb_connection();
    let sql = vtab_query_sql_with(
        "SELECT Id, StringCol FROM ScalarTypes WHERE Id = @id AND StringCol = @name",
        "params := {'id': 1, 'name': 'hello'}",
    );
    let (id, name): (i64, String) = conn
        .query_row(&sql, [], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap();
    assert_eq!(id, 1);
    assert_eq!(name, "hello");
}

#[test]
fn test_vtab_query_params_bool_float() {
    let conn = create_duckdb_connection();
    let sql = vtab_query_sql_with(
        "SELECT BoolCol, Float64Col FROM ScalarTypes WHERE BoolCol = @b AND Float64Col = @f",
        "params := {'b': true, 'f': 3.125}",
    );
    let (b, f): (bool, f64) = conn
        .query_row(&sql, [], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap();
    assert!(b);
    assert!((f - 3.125).abs() < 0.001);
}

// ═══════════════════════════════════════════════════════════════════════════
// Round-trip E2E tests — native STRUCT fields → Spanner emulator → DuckDB
//
// Tests the full pipeline: spanner_params derives a parameter from the field
// type, params.rs binds it to a Spanner Statement, Spanner processes the
// query, and DuckDB reads back the result. Helper envelopes are not nested
// in these STRUCTs; a VARCHAR field would stay STRING.
//
// Table-driven: each entry specifies a DuckDB param expression and an
// `Expected` variant that encodes both the expected DuckDB type and how
// to extract/compare the result value.
// ═══════════════════════════════════════════════════════════════════════════

/// Describes the expected DuckDB result from a Spanner round-trip.
///
/// Each variant encodes an expected DuckDB type and extraction method:
///   - `Value`     — generic: TYPEOF = type, CAST(col AS VARCHAR) = value
///   - `Base64`    — BLOB: TYPEOF = BLOB, base64(col) = value
///   - `Timestamp` — TIMESTAMPTZ: TYPEOF = TIMESTAMP WITH TIME ZONE, UTC strftime = value
///   - `Null`      — NULL: TYPEOF = type, col IS NULL
#[allow(dead_code)]
enum Expected<'a> {
    Value(&'a str, &'a str),
    Base64(&'a str),
    Timestamp(&'a str),
    Null(&'a str),
}

fn assert_roundtrip(conn: &Connection, param: &str, expected: Expected) {
    use Expected::*;

    let inner = vtab_query_sql_with("SELECT @v AS col", &format!("params := {{'v': {param}}}"));

    let (extract_sql, expected_type, expected_val) = match expected {
        Value(t, v) => ("CAST(col AS VARCHAR)", t, v),
        Base64(v) => ("base64(col)", "BLOB", v),
        Timestamp(v) => (
            "strftime(col, '%Y-%m-%dT%H:%M:%SZ')",
            "TIMESTAMP WITH TIME ZONE",
            v,
        ),
        Null(t) => ("COALESCE(CAST(col AS VARCHAR), 'NULL')", t, "NULL"),
    };

    let actual_type: String = conn
        .query_row(&format!("SELECT TYPEOF(col) FROM ({inner})"), [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(
        actual_type, expected_type,
        "type mismatch for param: {param}"
    );

    let val: String = conn
        .query_row(&format!("SELECT {extract_sql} FROM ({inner})"), [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(val, expected_val, "value mismatch for param: {param}");
}

macro_rules! roundtrip_tests {
    ($($name:ident: $param:expr => $expected:expr);* $(;)?) => {
        $(
            #[test]
            fn $name() {
                let conn = create_duckdb_connection();
                assert_roundtrip(&conn, $param, $expected);
            }
        )*
    };
}

use Expected::*;

roundtrip_tests! {
    test_roundtrip_e2e_bool:              "true"                                => Value("BOOLEAN", "true");
    test_roundtrip_e2e_int64:             "42::BIGINT"                          => Value("BIGINT", "42");
    test_roundtrip_e2e_int64_from_integer: "1000::INTEGER"                      => Value("BIGINT", "1000");
    test_roundtrip_e2e_float64:           "3.125::DOUBLE"                       => Value("DOUBLE", "3.125");
    test_roundtrip_e2e_float32:           "1.5::FLOAT"                          => Value("FLOAT", "1.5");
    test_roundtrip_e2e_string:            "'hello world'"                       => Value("VARCHAR", "hello world");
    test_roundtrip_e2e_date:              "'2024-01-15'::DATE"                   => Value("DATE", "2024-01-15");
    test_roundtrip_e2e_timestamp:         "'2024-06-15T10:30:00Z'::TIMESTAMPTZ" => Timestamp("2024-06-15T10:30:00Z");
    test_roundtrip_e2e_bytes:             "'\\xDEAD'::BLOB"                     => Base64("3kFE");
    test_roundtrip_e2e_numeric:           "123.456789::DECIMAL(38,9)"            => Value("DECIMAL(38,9)", "123.456789000");
    test_roundtrip_e2e_plain_null:        "NULL"                                => Null("VARCHAR");
    test_roundtrip_e2e_null_int64:        "NULL::BIGINT"                        => Null("BIGINT");
    test_roundtrip_e2e_null_date:         "NULL::DATE"                          => Null("DATE");
    test_roundtrip_e2e_array_int64:       "[1, 2, 3]"                           => Value("BIGINT[]", "[1, 2, 3]");
    test_roundtrip_e2e_array_string:      "['a', 'b', 'c']"                     => Value("VARCHAR[]", "[a, b, c]");
    test_roundtrip_e2e_array_float64:     "[1.5, 2.5]::DOUBLE[]"                => Value("DOUBLE[]", "[1.5, 2.5]");
    test_roundtrip_e2e_array_bool:        "[true, false]"                       => Value("BOOLEAN[]", "[true, false]");
    test_roundtrip_e2e_array_typed:       "[10, 20]::BIGINT[]"                  => Value("BIGINT[]", "[10, 20]")
}

// Multi-param tests — structurally different (multiple columns, table queries)

#[test]
fn test_roundtrip_e2e_mixed_params() {
    let conn = create_duckdb_connection();
    let sql = vtab_query_sql_with(
        "SELECT Id, StringCol FROM ScalarTypes WHERE Id = @id AND StringCol = @name",
        "params := {'id': 1::BIGINT, 'name': 'hello'}",
    );
    let (id, name): (i64, String) = conn
        .query_row(&sql, [], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap();
    assert_eq!(id, 1);
    assert_eq!(name, "hello");
}

#[test]
fn test_roundtrip_e2e_plain_and_typed_mix() {
    let conn = create_duckdb_connection();
    let sql = vtab_query_sql_with(
        "SELECT Id, StringCol FROM ScalarTypes WHERE Id = @id AND StringCol = @name",
        "params := {'id': 1, 'name': 'hello'}",
    );
    let (id, name): (i64, String) = conn
        .query_row(&sql, [], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap();
    assert_eq!(id, 1);
    assert_eq!(name, "hello");
}

// ═══════════════════════════════════════════════════════════════════════════
// Error case tests
// ═══════════════════════════════════════════════════════════════════════════

#[test]
fn test_error_negative_exact_staleness_secs() {
    let conn = create_duckdb_connection();
    let sql = vtab_query_sql_with("SELECT 1", "exact_staleness_secs := -1");
    let result = conn.query_row(&sql, [], |r| r.get::<_, i64>(0));
    assert!(result.is_err(), "negative exact_staleness_secs should fail");
    let err = result.unwrap_err().to_string();
    assert!(
        err.contains("exact_staleness_secs must be non-negative"),
        "unexpected error: {err}"
    );
}

#[test]
fn test_error_invalid_params_json() {
    let conn = create_duckdb_connection();
    let db = get_gsql_db();
    let sql = format!(
        "SELECT * FROM spanner_query_raw('SELECT 1', database_path := '{}', endpoint := '{}', params := '{{not valid json')",
        db.database_path(),
        db.emulator_host()
    );
    let result = conn.query_row(&sql, [], |r| r.get::<_, i64>(0));
    assert!(result.is_err(), "invalid params JSON should fail");
}

#[test]
fn test_error_nonexistent_table_scan() {
    let conn = create_duckdb_connection();
    let sql = vtab_scan_sql("NonExistentTable12345");
    let result = conn.query_row(&sql, [], |r| r.get::<_, i64>(0));
    assert!(result.is_err(), "scanning non-existent table should fail");
}

#[test]
fn test_error_invalid_sql_query() {
    let conn = create_duckdb_connection();
    let sql = vtab_query_sql("THIS IS NOT VALID SQL!!!");
    let result = conn.query_row(&sql, [], |r| r.get::<_, i64>(0));
    assert!(result.is_err(), "invalid SQL should fail");
}

// ═══════════════════════════════════════════════════════════════════════════
// DDL execution tests
// ═══════════════════════════════════════════════════════════════════════════

fn make_ddl_sql(db: &spanemuboost::SpanEmuDatabase, ddl: &str) -> String {
    // Testcontainers maps the emulator gRPC and REST ports independently, so
    // pass both endpoints while keeping `endpoint` on the public gRPC contract.
    format!(
        "SELECT * FROM spanner_ddl('{}', database_path := '{}', endpoint := '{}', \
         endpoint_mode := 'emulator', admin_endpoint := '{}')",
        ddl.replace('\'', "''"),
        db.database_path(),
        db.emulator_host(),
        db.admin_host()
    )
}

fn make_ddl_async_sql(db: &spanemuboost::SpanEmuDatabase, ddl: &str) -> String {
    format!(
        "SELECT * FROM spanner_ddl_async('{}', database_path := '{}', endpoint := '{}', \
         endpoint_mode := 'emulator', admin_endpoint := '{}')",
        ddl.replace('\'', "''"),
        db.database_path(),
        db.emulator_host(),
        db.admin_host()
    )
}

fn make_query_sql(db: &spanemuboost::SpanEmuDatabase, spanner_sql: &str) -> String {
    format!(
        "SELECT * FROM spanner_query('{}', database_path := '{}', endpoint := '{}')",
        spanner_sql,
        db.database_path(),
        db.emulator_host()
    )
}

/// Comprehensive DDL test — uses its own isolated database.
#[test]
fn test_ddl_operations() {
    let db = get_gsql_ddl_db();
    let conn = create_duckdb_connection();

    // --- spanner_ddl (sync) ---

    // 1. CREATE TABLE
    let sql = make_ddl_sql(
        db,
        "CREATE TABLE DdlTest (Id INT64 NOT NULL, Name STRING(MAX)) PRIMARY KEY (Id)",
    );
    let (op_name, done, duration): (String, bool, f64) = conn
        .query_row(&sql, [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .unwrap();
    assert!(!op_name.is_empty(), "operation_name should not be empty");
    assert!(done, "sync DDL should complete before returning");
    assert!(duration >= 0.0, "duration should be non-negative");

    // Verify table exists
    let verify_sql = make_query_sql(db, "SELECT COUNT(*) AS cnt FROM DdlTest");
    let count: i64 = conn.query_row(&verify_sql, [], |r| r.get(0)).unwrap();
    assert_eq!(count, 0);

    // 2. ALTER TABLE — add column
    let alter_sql = make_ddl_sql(db, "ALTER TABLE DdlTest ADD COLUMN Value FLOAT64");
    let (_, done, _): (String, bool, f64) = conn
        .query_row(&alter_sql, [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .unwrap();
    assert!(done);

    let verify_sql = make_query_sql(
        db,
        "SELECT column_name FROM INFORMATION_SCHEMA.COLUMNS \
         WHERE table_name = ''DdlTest'' AND column_name = ''Value''",
    );
    let col_name: String = conn.query_row(&verify_sql, [], |r| r.get(0)).unwrap();
    assert_eq!(col_name, "Value");

    // 3. CREATE INDEX
    let index_sql = make_ddl_sql(db, "CREATE INDEX DdlTestByName ON DdlTest(Name)");
    let (_, done, _): (String, bool, f64) = conn
        .query_row(&index_sql, [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .unwrap();
    assert!(done);

    let verify_sql = make_query_sql(
        db,
        "SELECT index_name FROM INFORMATION_SCHEMA.INDEXES \
         WHERE table_name = ''DdlTest'' AND index_name = ''DdlTestByName''",
    );
    let idx_name: String = conn.query_row(&verify_sql, [], |r| r.get(0)).unwrap();
    assert_eq!(idx_name, "DdlTestByName");

    // 4. DROP INDEX then DROP TABLE
    let drop_idx_sql = make_ddl_sql(db, "DROP INDEX DdlTestByName");
    conn.execute_batch(&format!("SELECT * FROM ({drop_idx_sql})"))
        .unwrap();

    let drop_sql = make_ddl_sql(db, "DROP TABLE DdlTest");
    let (_, done, _): (String, bool, f64) = conn
        .query_row(&drop_sql, [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .unwrap();
    assert!(done);

    let verify_sql = make_query_sql(
        db,
        "SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES WHERE table_name = ''DdlTest''",
    );
    let count: i64 = conn.query_row(&verify_sql, [], |r| r.get(0)).unwrap();
    assert_eq!(count, 0);

    // --- spanner_ddl_async ---

    // 5. Async CREATE TABLE
    let sql = make_ddl_async_sql(
        db,
        "CREATE TABLE DdlAsyncTest (Id INT64 NOT NULL, Data BYTES(MAX)) PRIMARY KEY (Id)",
    );
    let (op_name, done): (String, bool) = conn
        .query_row(&sql, [], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap();
    assert!(!op_name.is_empty(), "operation_name should not be empty");
    eprintln!("DDL async: op={op_name}, done={done}");

    if !done {
        std::thread::sleep(std::time::Duration::from_secs(2));
    }

    let verify_sql = make_query_sql(db, "SELECT COUNT(*) AS cnt FROM DdlAsyncTest");
    let count: i64 = conn.query_row(&verify_sql, [], |r| r.get(0)).unwrap();
    assert_eq!(count, 0);

    // --- spanner_operations ---

    // 6. List operations via spanner_operations
    let ops_sql = format!(
        "SELECT * FROM spanner_operations(database_path := '{}', endpoint := '{}', admin_endpoint := '{}')",
        db.database_path(),
        db.emulator_host(),
        db.admin_host()
    );
    let mut stmt = conn.prepare(&ops_sql).unwrap();
    let rows: Vec<(String, bool)> = stmt
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert!(
        !rows.is_empty(),
        "should have at least one operation after DDL"
    );
    for (name, done) in &rows {
        assert!(!name.is_empty(), "operation name should not be empty");
        assert!(done, "all operations should be done");
    }

    // --- Error case ---

    // 7. Invalid DDL should produce an error
    let sql = make_ddl_sql(db, "THIS IS NOT VALID DDL");
    let result = conn.query_row(&sql, [], |r| r.get::<_, String>(0));
    assert!(result.is_err(), "invalid DDL should fail");
}

// ═══════════════════════════════════════════════════════════════════════════
// PostgreSQL dialect infrastructure
// ═══════════════════════════════════════════════════════════════════════════

/// PG database with read-only test tables and seed data.
fn get_pg_db() -> &'static spanemuboost::SpanEmuDatabase {
    static DB: OnceLock<spanemuboost::SpanEmuDatabase> = OnceLock::new();
    DB.get_or_init(|| {
        let emu = get_emulator();
        test_runtime().block_on(async {
            emu.create_database(
                "pg-read",
                DatabaseDialect::Postgresql,
                vec![
                    "CREATE TABLE users (\
                        id bigint NOT NULL, \
                        name character varying(256), \
                        age bigint, \
                        PRIMARY KEY (id)\
                    )".into(),
                    "CREATE TABLE pgsql_types (\
                        id bigint NOT NULL, \
                        bool_col boolean, \
                        int_col bigint, \
                        float4_col real, \
                        float8_col double precision, \
                        num_col numeric, \
                        str_col character varying(256), \
                        bytes_col bytea, \
                        date_col date, \
                        ts_col timestamp with time zone, \
                        json_col jsonb, \
                        PRIMARY KEY (id)\
                    )".into(),
                    "CREATE VIEW user_names SQL SECURITY INVOKER AS \
                     SELECT users.id AS id, users.name AS name FROM users".into(),
                ],
                vec![
                    "INSERT INTO users (id, name, age) VALUES (1, 'Alice', 30)".into(),
                    "INSERT INTO users (id, name, age) VALUES (2, 'Bob', 25)".into(),
                    "INSERT INTO users (id, name, age) VALUES (3, 'Charlie', NULL)".into(),
                    "INSERT INTO pgsql_types (id, bool_col, int_col, float4_col, float8_col, num_col, str_col, bytes_col, date_col, ts_col, json_col) \
                     VALUES (1, true, 42, 1.5, 3.125, 123.456789, 'hello', '\\x68656c6c6f', '2024-01-15', '2024-06-15T10:30:00Z', '{\"key\": \"value\"}')".into(),
                    "INSERT INTO pgsql_types (id, bool_col, int_col, float4_col, float8_col, num_col, str_col, bytes_col, date_col, ts_col, json_col) \
                     VALUES (2, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)".into(),
                ],
            ).await.expect("Failed to create PG read database")
        })
    })
}

/// Isolated PG database for DDL tests (no tables pre-created).
fn get_pg_ddl_db() -> &'static spanemuboost::SpanEmuDatabase {
    static DB: OnceLock<spanemuboost::SpanEmuDatabase> = OnceLock::new();
    DB.get_or_init(|| {
        let emu = get_emulator();
        test_runtime().block_on(async {
            emu.create_database("pg-ddl", DatabaseDialect::Postgresql, vec![], vec![])
                .await
                .expect("Failed to create PG DDL database")
        })
    })
}

/// Isolated PG database for COPY TO tests.
fn get_pg_copy_db() -> &'static spanemuboost::SpanEmuDatabase {
    static DB: OnceLock<spanemuboost::SpanEmuDatabase> = OnceLock::new();
    DB.get_or_init(|| {
        let emu = get_emulator();
        test_runtime().block_on(async {
            emu.create_database(
                "pg-copy",
                DatabaseDialect::Postgresql,
                vec![
                    "CREATE TABLE pgsql_copy_target (\
                        id bigint NOT NULL, \
                        name character varying(256), \
                        value double precision, \
                        PRIMARY KEY (id)\
                    )"
                    .into(),
                    "CREATE TABLE pgsql_copy_array_target (\
                        id bigint NOT NULL, \
                        int_array bigint[], \
                        str_array character varying[], \
                        PRIMARY KEY (id)\
                    )"
                    .into(),
                    "CREATE TABLE pgsql_copy_json_target (\
                        id bigint NOT NULL, \
                        doc jsonb, \
                        PRIMARY KEY (id)\
                    )"
                    .into(),
                    // doubled is a generated column between the writable columns.
                    "CREATE TABLE pgsql_copy_generated (\
                        id bigint NOT NULL, \
                        amount bigint, \
                        doubled bigint GENERATED ALWAYS AS (amount * 2) STORED, \
                        label character varying(256), \
                        PRIMARY KEY (id)\
                    )"
                    .into(),
                ],
                vec![],
            )
            .await
            .expect("Failed to create PG COPY database")
        })
    })
}

fn pg_vtab_query_sql(spanner_sql: &str) -> String {
    let db = get_pg_db();
    let spanner_sql = spanner_sql.replace('\'', "''");
    format!(
        "SELECT * FROM spanner_query('{}', database_path := '{}', endpoint := '{}')",
        spanner_sql,
        db.database_path(),
        db.emulator_host()
    )
}

fn pg_vtab_query_sql_with(spanner_sql: &str, extra_params: &str) -> String {
    let db = get_pg_db();
    let spanner_sql = spanner_sql.replace('\'', "''");
    format!(
        "SELECT * FROM spanner_query('{}', database_path := '{}', endpoint := '{}', {})",
        spanner_sql,
        db.database_path(),
        db.emulator_host(),
        extra_params
    )
}

fn pg_vtab_scan_sql(table: &str) -> String {
    let db = get_pg_db();
    format!(
        "SELECT * FROM spanner_scan('{}', database_path := '{}', endpoint := '{}')",
        table,
        db.database_path(),
        db.emulator_host()
    )
}

fn pg_vtab_scan_sql_with(table: &str, extra_params: &str) -> String {
    let db = get_pg_db();
    format!(
        "SELECT * FROM spanner_scan('{}', database_path := '{}', endpoint := '{}', {})",
        table,
        db.database_path(),
        db.emulator_host(),
        extra_params
    )
}

fn create_pg_duckdb_connection() -> ExtensionTestConnection {
    let _ = get_pg_db(); // ensure emulator + PG database are ready
    open_extension_connection()
}

#[test]
fn test_pg_spanner_tables_filters() {
    let conn = create_pg_duckdb_connection();
    let db = get_pg_db();
    let (table_name, table_type, parent_table_name): (String, String, Option<String>) = conn
        .query_row(
            &format!(
                "SELECT table_name, table_type, parent_table_name FROM spanner_tables(\
                 database_path := '{}', endpoint := '{}', dialect := 'postgresql', \
                 table_type := 'VIEW', \
                 schema := 'public', table_name := 'user_names')",
                db.database_path(),
                db.emulator_host()
            ),
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(table_name, "user_names");
    assert_eq!(table_type, "VIEW");
    assert_eq!(parent_table_name, None);
}

// ═══════════════════════════════════════════════════════════════════════════
// PostgreSQL dialect — spanner_query tests
// ═══════════════════════════════════════════════════════════════════════════

#[test]
fn test_pg_vtab_query() {
    let conn = create_pg_duckdb_connection();
    let sql = pg_vtab_query_sql("SELECT id, name, age FROM users ORDER BY id");
    let count: i64 = conn
        .query_row(&format!("SELECT COUNT(*) FROM ({sql})"), [], |r| r.get(0))
        .unwrap();
    assert_eq!(count, 3);

    let (id, name): (i64, String) = conn
        .query_row(
            &format!("SELECT id, name FROM ({sql}) WHERE id = 1"),
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(id, 1);
    assert_eq!(name, "Alice");
}

#[test]
fn test_pg_vtab_query_types() {
    let conn = create_pg_duckdb_connection();
    let sql = pg_vtab_query_sql(
        "SELECT bool_col, int_col, float4_col, float8_col, str_col FROM pgsql_types WHERE id = 1",
    );
    let (b, i, f4, f8, s): (bool, i64, f64, f64, String) = conn
        .query_row(&sql, [], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
        })
        .unwrap();
    assert!(b);
    assert_eq!(i, 42);
    assert!((f4 - 1.5).abs() < 0.001);
    assert!((f8 - 3.125).abs() < 0.001);
    assert_eq!(s, "hello");
}

#[test]
fn test_pg_vtab_query_numeric_special_values() {
    let conn = create_pg_duckdb_connection();
    let sql = pg_vtab_query_sql(
        "SELECT 'NaN'::numeric AS nan_value, \
         '123456789012345678901234567890123456789.123456789'::numeric AS wide_value",
    );
    let (nan, wide): (String, String) = conn
        .query_row(&sql, [], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap();

    assert_eq!(nan, "NaN");
    assert_eq!(wide, "123456789012345678901234567890123456789.123456789");
}

#[test]
fn test_pg_vtab_query_null() {
    let conn = create_pg_duckdb_connection();
    let sql = pg_vtab_query_sql(
        "SELECT bool_col IS NULL AS b_null, int_col IS NULL AS i_null FROM pgsql_types WHERE id = 2",
    );
    let (b_null, i_null): (bool, bool) = conn
        .query_row(&sql, [], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap();
    assert!(b_null);
    assert!(i_null);
}

#[test]
fn test_pg_vtab_query_params() {
    let conn = create_pg_duckdb_connection();
    let sql = pg_vtab_query_sql_with(
        "SELECT id, name FROM users WHERE id = $1 AND name = $2",
        "params := {'p1': 1, 'p2': 'Alice'}",
    );
    let (id, name): (i64, String) = conn
        .query_row(&sql, [], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap();
    assert_eq!(id, 1);
    assert_eq!(name, "Alice");
}

// ═══════════════════════════════════════════════════════════════════════════
// PostgreSQL dialect — spanner_scan tests
// ═══════════════════════════════════════════════════════════════════════════

#[test]
fn test_pg_vtab_scan() {
    let conn = create_pg_duckdb_connection();
    let sql = pg_vtab_scan_sql("users");
    let count: i64 = conn
        .query_row(&format!("SELECT COUNT(*) FROM ({sql})"), [], |r| r.get(0))
        .unwrap();
    assert_eq!(count, 3);
}

#[test]
fn test_pg_vtab_scan_types() {
    let conn = create_pg_duckdb_connection();
    let base = pg_vtab_scan_sql("pgsql_types");
    let (b, i, s): (bool, i64, String) = conn
        .query_row(
            &format!("SELECT bool_col, int_col, str_col FROM ({base}) WHERE id = 1"),
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert!(b);
    assert_eq!(i, 42);
    assert_eq!(s, "hello");
}

#[test]
fn test_pg_vtab_scan_projection() {
    let conn = create_pg_duckdb_connection();
    let base = pg_vtab_scan_sql("users");
    let val: String = conn
        .query_row(
            &format!("SELECT name FROM ({base}) WHERE id = 2"),
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(val, "Bob");
}

#[test]
fn test_pg_vtab_scan_exact_staleness() {
    let conn = create_pg_duckdb_connection();
    let sql = pg_vtab_scan_sql_with("users", "exact_staleness_secs := 0");
    let count: i64 = conn
        .query_row(&format!("SELECT COUNT(*) FROM ({sql})"), [], |r| r.get(0))
        .unwrap();
    assert_eq!(count, 3);
}

// ═══════════════════════════════════════════════════════════════════════════
// COPY TO tests
// ═══════════════════════════════════════════════════════════════════════════

/// COPY TO tests use the unified extension registration path.
fn create_duckdb_connection_with_copy() -> ExtensionTestConnection {
    let _ = get_gsql_db();
    open_extension_connection()
}

#[test]
fn test_copy_to_registration() {
    // Verify the copy function is registered and DuckDB can parse COPY TO spanner syntax.
    // Uses raw C API to avoid Rust exception handling issues.
    //
    // Point `endpoint` at a closed local port so the client fails fast without
    // ADC / metadata-server waits. Omitting endpoint hangs CI runners that have
    // no credentials and try the default Spanner path indefinitely.
    unsafe {
        let connection = open_extension_connection();
        let con = connection.raw_connection();

        // Try COPY with unreachable endpoint — should fail with Spanner connection
        // error, not crash or hang waiting for ADC.
        let sql = std::ffi::CString::new(
            "COPY (SELECT CAST(1 AS BIGINT) AS a) TO 'T' (\
                FORMAT spanner, \
                database_path 'projects/p/instances/i/databases/d', \
                endpoint '127.0.0.1:1'\
            )",
        )
        .unwrap();
        let mut result = std::mem::MaybeUninit::zeroed();
        let r = duckdb::ffi::duckdb_query(con, sql.as_ptr(), result.as_mut_ptr());
        let mut result = result.assume_init();
        assert_ne!(
            r,
            duckdb::ffi::DuckDBSuccess,
            "COPY to unreachable endpoint should fail"
        );
        let err = duckdb::ffi::duckdb_result_error(&mut result);
        assert!(!err.is_null(), "error message should not be null");
        let err_str = std::ffi::CStr::from_ptr(err).to_string_lossy();
        eprintln!("Expected COPY error: {err_str}");
        assert!(
            err_str.contains("Failed to connect to Spanner")
                || err_str.contains("Timed out connecting")
                || err_str.contains("connection")
                || err_str.contains("connect")
                || err_str.contains("error"),
            "unexpected COPY error: {err_str}"
        );
        duckdb::ffi::duckdb_destroy_result(&mut result);
    }
}

#[test]
fn test_copy_rejects_zero_batch_size_during_bind() {
    let conn = open_extension_connection();
    let err = conn
        .execute_batch(
            "COPY (SELECT CAST(1 AS BIGINT) AS Id) TO 'T' (\
                FORMAT spanner, \
                database_path 'projects/p/instances/i/databases/d', \
                mutation_batch_size 0\
            )",
        )
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("mutation_batch_size '0'") && err.contains("greater than zero"),
        "unexpected COPY bind error: {err}"
    );
}

#[test]
fn test_copy_rejects_mixed_database_options_during_bind() {
    let conn = open_extension_connection();
    let err = conn
        .execute_batch(
            "COPY (SELECT CAST(1 AS BIGINT) AS Id) TO 'T' (\
                FORMAT spanner, \
                database_path 'projects/p/instances/i/databases/d', \
                project 'p'\
            )",
        )
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("cannot combine database_path with project, instance, or database"),
        "unexpected COPY bind error: {err}"
    );
}

#[test]
fn test_copy_rejects_unknown_option_during_bind() {
    let conn = open_extension_connection();
    for value in ["'typo'", "''"] {
        let sql = format!(
            "COPY (SELECT CAST(1 AS BIGINT) AS Id) TO 'T' (\
                FORMAT spanner, \
                database_path 'projects/p/instances/i/databases/d', \
                databse {value}\
            )"
        );
        let err = conn.execute_batch(&sql).unwrap_err().to_string();
        assert!(
            err.contains("Unknown COPY FORMAT spanner option(s): databse")
                && err.contains("Recognized options: database_path, project, instance, database"),
            "unexpected COPY bind error for {value}: {err}"
        );
    }

    // DuckDB2 forwards NULL options to format bind. Unknown names still fail
    // there before metadata resolution or any connection is attempted.
    let null_error = conn
        .execute_batch(
            "COPY (SELECT CAST(1 AS BIGINT) AS Id) TO 'T' (FORMAT spanner, databse NULL)",
        )
        .unwrap_err()
        .to_string();
    assert!(
        null_error.contains("Unknown COPY FORMAT spanner option(s): databse"),
        "unexpected NULL COPY option error: {null_error}"
    );
}

#[test]
fn test_copy_to_basic() {
    let conn = create_duckdb_connection_with_copy();
    let db = get_gsql_db();
    conn.execute_batch(&format!(
        "SET spanner_database_path = '{}'; SET spanner_endpoint = '{}'; \
         SET spanner_endpoint_mode = 'emulator'",
        db.database_path(),
        db.emulator_host()
    ))
    .unwrap();

    // COPY 3 rows to CopyTarget — Value is DECIMAL from VALUES clause,
    // which should auto-convert to NumberValue for Spanner FLOAT64 columns.
    let sql = String::from(
        "COPY (SELECT CAST(Id AS BIGINT) AS Id, Name, Value \
         FROM (VALUES (100, 'alice', 1.5), (101, 'bob', 2.5), (102, 'charlie', 3.5)) AS t(Id, Name, Value)) \
         TO 'CopyTarget' (FORMAT spanner)",
    );
    conn.execute_batch(&sql).unwrap();

    // Read back via spanner_query (filter by Id range to avoid conflicts with other tests)
    let read_sql = vtab_query_sql(
        "SELECT Id, Name, Value FROM CopyTarget WHERE Id BETWEEN 100 AND 102 ORDER BY Id",
    );
    let rows: Vec<(i64, String, f64)> = conn
        .prepare(&read_sql)
        .unwrap()
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0], (100, "alice".to_string(), 1.5));
    assert_eq!(rows[1], (101, "bob".to_string(), 2.5));
    assert_eq!(rows[2], (102, "charlie".to_string(), 3.5));
}

#[test]
fn copy_threaded_input_reports_only_confirmed_rows() {
    use duckdb_neo::Parameters;
    let db = get_gsql_db();
    let native = open_native_connection();
    native
        .query("SET threads=8", Parameters::None)
        .unwrap()
        .drain()
        .unwrap();
    let sql = format!(
        "COPY (SELECT 700000+i AS Id, 'batch' AS Name, i::DOUBLE AS Value FROM range(4111) r(i)) TO 'CopyTarget' (FORMAT spanner, RETURN_STATS, database_path '{}', endpoint '{}', mutation_batch_size 257, write_timeout_ms 120000)",
        db.database_path(),
        db.emulator_host()
    );
    let mut result = native.query(&sql, Parameters::None).unwrap();
    let chunk = result.next_chunk().unwrap().unwrap();
    assert_eq!(
        chunk
            .get_vector_at::<u64>(1)
            .unwrap()
            .reader()
            .unwrap()
            .get(0)
            .unwrap(),
        Some(&4111)
    );
    assert!(result.next_chunk().unwrap().is_none());
    let conn = create_duckdb_connection_with_copy();
    let sql = vtab_query_sql(
        "SELECT COUNT(*) FROM CopyTarget WHERE Id BETWEEN 700000 AND 704110 AND Name = ''batch''",
    );
    let rows: i64 = conn.query_row(&sql, [], |r| r.get(0)).unwrap();
    assert_eq!(rows, 4111);
}

#[test]
fn copy_return_stats_counts_committed_mutations() {
    let conn = create_duckdb_connection_with_copy();
    let db = get_gsql_db();
    use duckdb_neo::Parameters;
    let native = open_native_connection();
    for count in [0, 3, 3] {
        let sql = format!(
            "COPY (SELECT 9810+i AS Id, 'row' AS Name, i::DOUBLE AS Value
            FROM range({count}) r(i)) TO 'CopyTarget' (FORMAT spanner, RETURN_STATS,
            database_path '{}', endpoint '{}', mutation_batch_size 1)",
            db.database_path(),
            db.emulator_host()
        );
        // The bundled classic client's Arrow bridge cannot decode the VARIANT
        // stats column. Read the two native UBIGINT vectors from the actual COPY.
        let mut result = native.query(&sql, Parameters::None).unwrap();
        let chunk = result.next_chunk().unwrap().unwrap();
        assert_eq!(chunk.row_count().unwrap(), 1);
        let counts = chunk.get_vector_at::<u64>(1).unwrap().reader().unwrap();
        let sizes = chunk.get_vector_at::<u64>(2).unwrap().reader().unwrap();
        assert_eq!(counts.get(0).unwrap(), Some(&count));
        assert_eq!(sizes.get(0).unwrap(), Some(&0));
        assert!(result.next_chunk().unwrap().is_none());
    }
    let rows: i64 = conn
        .query_row(
            &vtab_query_sql("SELECT COUNT(*) FROM CopyTarget WHERE Id BETWEEN 9810 AND 9812"),
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(rows, 3);
}

#[test]
fn test_copy_reports_partial_progress_after_later_batch_failure() {
    let conn = create_duckdb_connection_with_copy();
    let db = get_gsql_db();

    let sql = format!(
        "COPY (SELECT CAST(Id AS BIGINT) AS Id, Name, CAST(Value AS DOUBLE) AS Value \
         FROM (VALUES (9800, 'first', 1.0), (9800, 'duplicate', 2.0)) AS t(Id, Name, Value)) \
         TO 'CopyTarget' (FORMAT spanner, database_path '{}', endpoint '{}', \
         mode 'insert', mutation_batch_size 1, RETURN_STATS)",
        db.database_path(),
        db.emulator_host()
    );
    let err = conn.execute_batch(&sql).unwrap_err().to_string();
    assert!(
        err.contains("rows_written=1"),
        "unexpected COPY error: {err}"
    );
    assert!(
        err.contains("earlier batches remain committed"),
        "unexpected COPY error: {err}"
    );

    let read_sql = vtab_query_sql("SELECT Name FROM CopyTarget WHERE Id = 9800");
    let name: String = conn.query_row(&read_sql, [], |row| row.get(0)).unwrap();
    assert_eq!(name, "first");
}

#[test]
fn test_copy_to_types() {
    let conn = create_duckdb_connection_with_copy();
    let db = get_gsql_db();

    let sql = format!(
        "COPY (SELECT \
            CAST(1 AS BIGINT) AS Id, \
            true AS BoolCol, \
            CAST(42 AS BIGINT) AS Int64Col, \
            3.125 AS Float64Col, \
            'hello' AS StringCol, \
            DATE '2024-01-15' AS DateCol, \
            TIMESTAMPTZ '2024-06-15T10:30:00Z' AS TimestampCol \
        ) TO 'CopyTypes' (FORMAT spanner, database_path '{}', endpoint '{}')",
        db.database_path(),
        db.emulator_host()
    );
    conn.execute_batch(&sql).unwrap();

    // Read back and verify types
    let read_sql = vtab_query_sql(
        "SELECT Id, BoolCol, Int64Col, Float64Col, StringCol, DateCol, TimestampCol FROM CopyTypes WHERE Id = 1",
    );
    let (id, b, i, f, s): (i64, bool, i64, f64, String) = conn
        .query_row(&read_sql, [], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
        })
        .unwrap();
    assert_eq!(id, 1);
    assert!(b);
    assert_eq!(i, 42);
    assert!((f - 3.125).abs() < f64::EPSILON);
    assert_eq!(s, "hello");
}

#[test]
fn test_copy_to_insert_mode() {
    let conn = create_duckdb_connection_with_copy();
    let db = get_gsql_db();

    // Insert with mode 'insert'
    let sql = format!(
        "COPY (SELECT CAST(200 AS BIGINT) AS Id, 'insert_test' AS Name, CAST(9.9 AS DOUBLE) AS Value) \
         TO 'CopyTarget' (FORMAT spanner, database_path '{}', endpoint '{}', mode 'insert')",
        db.database_path(),
        db.emulator_host()
    );
    conn.execute_batch(&sql).unwrap();

    let read_sql = vtab_query_sql("SELECT Name FROM CopyTarget WHERE Id = 200");
    let name: String = conn.query_row(&read_sql, [], |r| r.get(0)).unwrap();
    assert_eq!(name, "insert_test");
}

#[test]
fn test_copy_to_with_nulls() {
    let conn = create_duckdb_connection_with_copy();
    let db = get_gsql_db();

    let sql = format!(
        "COPY (SELECT CAST(300 AS BIGINT) AS Id, CAST(NULL AS BOOLEAN) AS BoolCol, \
            CAST(NULL AS BIGINT) AS Int64Col, CAST(NULL AS DOUBLE) AS Float64Col, \
            CAST(NULL AS VARCHAR) AS StringCol, CAST(NULL AS DATE) AS DateCol, \
            CAST(NULL AS TIMESTAMPTZ) AS TimestampCol) \
         TO 'CopyTypes' (FORMAT spanner, database_path '{}', endpoint '{}')",
        db.database_path(),
        db.emulator_host()
    );
    conn.execute_batch(&sql).unwrap();

    let read_sql = vtab_query_sql(
        "SELECT BoolCol IS NULL, Int64Col IS NULL, StringCol IS NULL FROM CopyTypes WHERE Id = 300",
    );
    let (b_null, i_null, s_null): (bool, bool, bool) = conn
        .query_row(&read_sql, [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .unwrap();
    assert!(b_null);
    assert!(i_null);
    assert!(s_null);
}

#[test]
fn test_copy_to_arrays() {
    let conn = create_duckdb_connection_with_copy();
    let db = get_gsql_db();

    let sql = format!(
        "COPY (SELECT * FROM (VALUES \
            (CAST(900 AS BIGINT), [CAST(1 AS BIGINT), CAST(2 AS BIGINT), CAST(3 AS BIGINT)], ['x', 'y']), \
            (CAST(901 AS BIGINT), CAST([] AS BIGINT[]), CAST([] AS VARCHAR[])), \
            (CAST(902 AS BIGINT), CAST(NULL AS BIGINT[]), CAST(NULL AS VARCHAR[])) \
        ) AS t(Id, IntArray, StrArray)) \
        TO 'ArrayTypes' (FORMAT spanner, database_path '{}', endpoint '{}')",
        db.database_path(),
        db.emulator_host()
    );
    conn.execute_batch(&sql).unwrap();

    let row = exec_spanner_one("SELECT IntArray, StrArray FROM ArrayTypes WHERE Id = 900");
    assert_eq!(row.column::<Vec<i64>>(0).unwrap(), vec![1, 2, 3]);
    assert_eq!(row.column::<Vec<String>>(1).unwrap(), vec!["x", "y"]);

    let row = exec_spanner_one("SELECT IntArray, StrArray FROM ArrayTypes WHERE Id = 901");
    assert!(row.column::<Vec<i64>>(0).unwrap().is_empty());
    assert!(row.column::<Vec<String>>(1).unwrap().is_empty());

    let row = exec_spanner_one("SELECT IntArray, StrArray FROM ArrayTypes WHERE Id = 902");
    assert!(row.column::<Option<Vec<i64>>>(0).unwrap().is_none());
    assert!(row.column::<Option<Vec<String>>>(1).unwrap().is_none());
}

#[test]
fn test_copy_to_columns_option_list() {
    let conn = create_duckdb_connection_with_copy();
    let db = get_gsql_db();

    let sql = format!(
        "COPY (SELECT CAST(42.5 AS DOUBLE) AS source_value, CAST(930 AS BIGINT) AS source_id, \
            'columns list' AS source_name) \
         TO 'CopyTarget' (FORMAT spanner, database_path '{}', endpoint '{}', \
         columns ['Value', 'Id', 'Name'])",
        db.database_path(),
        db.emulator_host()
    );
    conn.execute_batch(&sql).unwrap();

    let row = exec_spanner_one("SELECT Name, Value FROM CopyTarget WHERE Id = 930");
    assert_eq!(row.column::<String>(0).unwrap(), "columns list");
    assert_eq!(row.column::<f64>(1).unwrap(), 42.5);
}

#[test]
fn test_copy_rejects_infinite_timestamps_in_scalar_and_nested_json_paths() {
    let conn = create_duckdb_connection_with_copy();
    let db = get_gsql_db();

    let cases = [
        format!(
            "COPY (SELECT 931::BIGINT AS Id, 'infinity'::TIMESTAMP_NS AS TimestampCol) \
             TO 'CopyTypes' (FORMAT spanner, database_path '{}', endpoint '{}', \
             columns ['Id', 'TimestampCol'])",
            db.database_path(),
            db.emulator_host()
        ),
        format!(
            "COPY (SELECT 932::BIGINT AS Id, {{ts: 'infinity'::TIMESTAMP_NS}} AS JsonCol) \
             TO 'NumericTypes' (FORMAT spanner, database_path '{}', endpoint '{}', \
             columns ['Id', 'JsonCol'])",
            db.database_path(),
            db.emulator_host()
        ),
    ];

    for sql in cases {
        let err = conn.execute_batch(&sql).unwrap_err().to_string();
        assert!(
            err.contains("COPY does not support infinite DuckDB timestamps"),
            "unexpected infinite timestamp error: {err}"
        );
    }
}

#[test]
fn test_copy_to_struct_json() {
    let conn = create_duckdb_connection_with_copy();
    let db = get_gsql_db();

    let sql = format!(
        "COPY (SELECT \
            CAST(910 AS BIGINT) AS Id, \
            CAST(NULL AS DECIMAL(38, 9)) AS NumCol, \
            struct_pack(name := 'alice', age := CAST(42 AS BIGINT), tags := ['x', 'y']) AS JsonCol \
        ) TO 'NumericTypes' (FORMAT spanner, database_path '{}', endpoint '{}')",
        db.database_path(),
        db.emulator_host()
    );
    conn.execute_batch(&sql).unwrap();

    let row = exec_spanner_one("SELECT JsonCol FROM NumericTypes WHERE Id = 910");
    let json = row.column::<String>(0).unwrap();
    let value: serde_json::Value = serde_json::from_str(&json).unwrap();
    assert_eq!(value["name"], "alice");
    assert_eq!(value["age"], 42);
    assert_eq!(value["tags"], serde_json::json!(["x", "y"]));
}

#[test]
fn test_copy_preserves_nested_json_identity() {
    let conn = create_duckdb_connection_with_copy();
    let db = get_gsql_db();

    let nested = format!(
        "COPY (SELECT \
            1941::BIGINT, \
            NULL::DECIMAL(38, 9), \
            {{ \
                obj: json('{{\"x\":1}}'), \
                jnull: json('null'), \
                flag: json('true'), \
                num: json('1.5'), \
                word: json('\"abc\"'), \
                arr: json('[1,true,null]'), \
                text: '{{\"x\":1}}'::VARCHAR, \
                items: [json('{{\"a\":true}}')], \
                fixed: [json('1')]::JSON[1], \
                sql_null: NULL::JSON \
            }} \
        ) TO 'NumericTypes' (FORMAT spanner, database_path '{}', endpoint '{}')",
        db.database_path(),
        db.emulator_host()
    );
    conn.execute_batch(&nested).unwrap();

    let row = exec_spanner_one("SELECT JsonCol FROM NumericTypes WHERE Id = 1941");
    let value: serde_json::Value = serde_json::from_str(&row.column::<String>(0).unwrap()).unwrap();
    assert_eq!(value["obj"], serde_json::json!({"x": 1}));
    assert!(value["jnull"].is_null());
    assert_eq!(value["flag"], true);
    assert_eq!(value["num"], serde_json::json!(1.5));
    assert_eq!(value["word"], "abc");
    assert_eq!(value["arr"], serde_json::json!([1, true, null]));
    assert_eq!(value["text"], r#"{"x":1}"#);
    assert_eq!(value["items"], serde_json::json!([{"a": true}]));
    assert_eq!(value["fixed"], serde_json::json!([1]));
    assert!(value["sql_null"].is_null());

    let direct = format!(
        "COPY (SELECT \
            1942::BIGINT, \
            NULL::DECIMAL(38, 9), \
            json('{{\"x\":1,\"ok\":true}}') \
        ) TO 'NumericTypes' (FORMAT spanner, database_path '{}', endpoint '{}')",
        db.database_path(),
        db.emulator_host()
    );
    conn.execute_batch(&direct).unwrap();
    let row = exec_spanner_one("SELECT JsonCol FROM NumericTypes WHERE Id = 1942");
    let value: serde_json::Value = serde_json::from_str(&row.column::<String>(0).unwrap()).unwrap();
    assert_eq!(value["x"], 1);
    assert_eq!(value["ok"], true);
}

#[test]
fn test_copy_to_column_count_mismatch() {
    let conn = create_duckdb_connection_with_copy();
    let db = get_gsql_db();

    // CopyTarget has 3 columns (Id, Name, Value); source has 2
    let sql = format!(
        "COPY (SELECT CAST(999 AS BIGINT) AS Id, 'oops' AS Name) \
         TO 'CopyTarget' (FORMAT spanner, database_path '{}', endpoint '{}')",
        db.database_path(),
        db.emulator_host()
    );
    let result = conn.execute_batch(&sql);
    assert!(result.is_err(), "column count mismatch should fail");
    let err_msg = result.unwrap_err().to_string();
    assert!(
        err_msg.contains("Column count mismatch"),
        "error should mention column count mismatch, got: {err_msg}"
    );
}

#[test]
fn test_copy_to_excludes_generated_column() {
    let conn = create_duckdb_connection_with_copy();
    let db = get_gsql_db();

    // CopyGenerated columns: Id, Amount, Doubled (generated), Label.
    // Only the 3 writable columns are targeted, so 3 source columns map onto
    // Id/Amount/Label and Doubled is computed by Spanner.
    let sql = format!(
        "COPY (SELECT CAST(400 AS BIGINT) AS Id, CAST(21 AS BIGINT) AS Amount, 'gen' AS Label) \
         TO 'CopyGenerated' (FORMAT spanner, database_path '{}', endpoint '{}')",
        db.database_path(),
        db.emulator_host()
    );
    conn.execute_batch(&sql).unwrap();

    let read_sql =
        vtab_query_sql("SELECT Amount, Doubled, Label FROM CopyGenerated WHERE Id = 400");
    let (amount, doubled, label): (i64, i64, String) = conn
        .query_row(&read_sql, [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .unwrap();
    assert_eq!(amount, 21);
    assert_eq!(
        doubled, 42,
        "generated column should be computed by Spanner"
    );
    assert_eq!(
        label, "gen",
        "Label must not be shifted into the generated column"
    );
}

#[test]
fn test_copy_to_generated_column_count_mismatch() {
    let conn = create_duckdb_connection_with_copy();
    let db = get_gsql_db();

    // Supplying a 4th value for the generated column must fail: only 3 writable.
    let sql = format!(
        "COPY (SELECT CAST(401 AS BIGINT) AS Id, CAST(5 AS BIGINT) AS Amount, \
             CAST(999 AS BIGINT) AS Doubled, 'x' AS Label) \
         TO 'CopyGenerated' (FORMAT spanner, database_path '{}', endpoint '{}')",
        db.database_path(),
        db.emulator_host()
    );
    let err_msg = conn.execute_batch(&sql).unwrap_err().to_string();
    assert!(
        err_msg.contains("Column count mismatch") && err_msg.contains("generated"),
        "error should mention count mismatch and generated columns, got: {err_msg}"
    );
}

// ═══════════════════════════════════════════════════════════════════════════
// PostgreSQL dialect — DDL tests
// ═══════════════════════════════════════════════════════════════════════════

/// PG DDL test — uses its own isolated database.
#[test]
fn emulator_pg_vector_index_ddl() {
    let db = get_pg_ddl_db();
    let conn = create_pg_duckdb_connection();
    for ddl in [
        "CREATE TABLE vector_items (id bigint PRIMARY KEY, emb real[] vector length 2)",
        "CREATE INDEX vector_items_ann ON vector_items USING ScaNN (emb) WITH (num_leaves=1, tree_depth=2, distance_type='euclidean') WHERE emb IS NOT NULL",
        "DROP INDEX vector_items_ann",
    ] {
        let done: bool = conn
            .query_row(&make_ddl_sql(db, ddl), [], |row| row.get(1))
            .unwrap();
        assert!(done, "{ddl}");
    }
}

#[test]
fn emulator_subfield_updates_round_trip() {
    for pg in [false, true] {
        let (db, ddl, insert, update, select) = if pg {
            (
                get_pg_ddl_db(),
                "CREATE TABLE json_patch (id bigint PRIMARY KEY, val jsonb)",
                r#"INSERT INTO json_patch VALUES (1,'{"a":1,"b":[0,9]}'::jsonb)"#,
                "UPDATE json_patch SET val['a']='2'::jsonb, val['b'][0]='100'::jsonb WHERE id=1",
                "SELECT val::text FROM json_patch WHERE id=1",
            )
        } else {
            (
                get_gsql_ddl_db(),
                "CREATE TABLE json_patch (id INT64 NOT NULL, val JSON) PRIMARY KEY (id)",
                r#"INSERT INTO json_patch (id,val) VALUES (1, JSON '{"a":1,"b":[0,9]}')"#,
                r#"UPDATE json_patch SET val.a=2, val["b"][0]=100 WHERE id=1"#,
                "SELECT TO_JSON_STRING(val) FROM json_patch WHERE id=1",
            )
        };
        let conn = open_extension_connection();
        let done: bool = conn
            .query_row(&make_ddl_sql(db, ddl), [], |r| r.get(1))
            .unwrap();
        assert!(done);
        // Use the SDK for DML. The extension's query surface is read-only.
        test_runtime().block_on(async {
            let client = database_client_for(db).await;
            client
                .read_write_transaction()
                .build()
                .run(async |tx| {
                    tx.execute_update(insert).await?;
                    tx.execute_update(update).await?;
                    Ok(())
                })
                .await
                .unwrap();
        });
        let result: String = conn
            .query_row(&make_query_sql(db, select), [], |row| row.get(0))
            .unwrap();
        let json: serde_json::Value = serde_json::from_str(&result).unwrap();
        assert_eq!(json, serde_json::json!({"a":2,"b":[100,9]}));
    }
}

#[test]
fn emulator_composite_predicates_and_plan() {
    let db = get_gsql_ddl_db();
    let conn = open_extension_connection();
    let ddl = "CREATE TABLE dual_keys (tenant INT64 NOT NULL, item INT64 NOT NULL) PRIMARY KEY (tenant,item)";
    let done: bool = conn
        .query_row(&make_ddl_sql(db, ddl), [], |r| r.get(1))
        .unwrap();
    assert!(done);
    let opts = format!(
        "database_path := '{}',endpoint := '{}'",
        db.database_path(),
        db.emulator_host()
    );
    test_runtime().block_on(async {
        let client = database_client_for(db).await;
        client
            .read_write_transaction()
            .build()
            .run(async |tx| {
                tx.execute_update(
                    "INSERT INTO dual_keys (tenant,item) VALUES (1,1),(1,5),(1,8),(2,1),(2,5)",
                )
                .await?;
                Ok(())
            })
            .await
            .unwrap();
    });
    for enabled in [true, false] {
        let sql = format!(
            "SELECT sum(item)::BIGINT FROM spanner_table_sql('dual_keys',{opts},filter_pushdown:={enabled}) WHERE tenant=1 AND item IN (1,5,10)"
        );
        assert_eq!(conn.query_row(&sql, [], |r| r.get::<_, i64>(0)).unwrap(), 6);
    }
    let sql = format!(
        "SELECT plan_available=(plan_json IS NOT NULL) AND plan_available=(node_count IS NOT NULL) FROM spanner_query_plan('SELECT item FROM dual_keys',{opts})"
    );
    assert!(conn.query_row(&sql, [], |r| r.get::<_, bool>(0)).unwrap());
}

#[test]
fn test_pg_ddl_operations() {
    let db = get_pg_ddl_db();
    let conn = create_pg_duckdb_connection();

    // 1. CREATE TABLE
    let sql = make_ddl_sql(
        db,
        "CREATE TABLE pgsql_ddl_test (id bigint NOT NULL, name character varying(256), PRIMARY KEY (id))",
    );
    let (op_name, done): (String, bool) = conn
        .query_row(&sql, [], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap();
    assert!(!op_name.is_empty());
    assert!(done);

    // 2. ALTER TABLE
    let alter_sql = make_ddl_sql(
        db,
        "ALTER TABLE pgsql_ddl_test ADD COLUMN value double precision",
    );
    let done: bool = conn.query_row(&alter_sql, [], |r| r.get(1)).unwrap();
    assert!(done);

    // 3. CREATE INDEX
    let index_sql = make_ddl_sql(
        db,
        "CREATE INDEX pgsql_ddl_test_by_name ON pgsql_ddl_test(name)",
    );
    let done: bool = conn.query_row(&index_sql, [], |r| r.get(1)).unwrap();
    assert!(done);

    // 4. DROP INDEX
    let drop_idx_sql = make_ddl_sql(db, "DROP INDEX pgsql_ddl_test_by_name");
    let done: bool = conn.query_row(&drop_idx_sql, [], |r| r.get(1)).unwrap();
    assert!(done);

    // 5. DROP TABLE
    let drop_sql = make_ddl_sql(db, "DROP TABLE pgsql_ddl_test");
    let done: bool = conn.query_row(&drop_sql, [], |r| r.get(1)).unwrap();
    assert!(done);

    // 6. spanner_operations
    let ops_sql = format!(
        "SELECT * FROM spanner_operations(database_path := '{}', endpoint := '{}', admin_endpoint := '{}')",
        db.database_path(),
        db.emulator_host(),
        db.admin_host()
    );
    let mut stmt = conn.prepare(&ops_sql).unwrap();
    let rows: Vec<(String, bool)> = stmt
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert!(!rows.is_empty(), "should have operations after DDL");
}

// ═══════════════════════════════════════════════════════════════════════════
// PostgreSQL dialect — COPY tests
// ═══════════════════════════════════════════════════════════════════════════

fn create_pg_duckdb_connection_with_copy() -> ExtensionTestConnection {
    let _ = get_pg_copy_db();
    open_extension_connection()
}

#[test]
fn copy_from_pg_supports_projection_defaults_nulls_and_public_schema() {
    let conn = open_extension_connection();
    let db = get_pg_db();
    conn.execute_batch(&format!(
        "SET spanner_database_path='{}'; SET spanner_endpoint='{}';
         CREATE TABLE people(id BIGINT, age BIGINT DEFAULT 42, name VARCHAR);
         COPY people(name, id) FROM 'public.users' (FORMAT spanner, dialect 'postgresql');
         CREATE TABLE detected(name VARCHAR, age BIGINT, id BIGINT);
         COPY detected FROM 'users' (FORMAT spanner)",
        db.database_path(),
        db.emulator_host()
    ))
    .unwrap();
    assert_eq!(
        conn.query_row(
            "SELECT count(*) FROM people WHERE age=42 AND
        ((name='Alice' AND id=1) OR (name='Bob' AND id=2) OR (name='Charlie' AND id=3))",
            [],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        3
    );
    assert_eq!(
        conn.query_row(
            "SELECT count(*) FROM detected WHERE
        (name='Alice' AND id=1 AND age=30) OR (name='Bob' AND id=2 AND age=25) OR
        (name='Charlie' AND id=3 AND age IS NULL)",
            [],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        3
    );
    assert_eq!(
        conn.query_row(
            "SELECT count(*) FROM (
        (FROM detected EXCEPT ALL SELECT name, age, id FROM spanner_scan('users'))
        UNION ALL (SELECT name, age, id FROM spanner_scan('users') EXCEPT ALL FROM detected)
    ) d",
            [],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        0
    );
}

#[test]
fn test_pg_copy_to_basic() {
    let conn = create_pg_duckdb_connection_with_copy();
    let db = get_pg_copy_db();

    // COPY 3 rows (pgsql_copy_target is pre-created in get_pg_copy_db)
    let sql = format!(
        "COPY (SELECT CAST(100 AS BIGINT) AS id, 'alice' AS name, 1.5 AS value \
         UNION ALL SELECT CAST(101 AS BIGINT), 'bob', 2.5 \
         UNION ALL SELECT CAST(102 AS BIGINT), 'charlie', 3.5) \
         TO 'pgsql_copy_target' (FORMAT spanner, database_path '{}', endpoint '{}', \
         dialect 'postgresql')",
        db.database_path(),
        db.emulator_host()
    );
    conn.execute_batch(&sql).unwrap();

    // Read back
    let read_sql = make_query_sql(
        db,
        "SELECT id, name, value FROM pgsql_copy_target WHERE id BETWEEN 100 AND 102 ORDER BY id",
    );
    let rows: Vec<(i64, String, f64)> = {
        let mut stmt = conn.prepare(&read_sql).unwrap();
        stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    };
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0], (100, "alice".into(), 1.5));
    assert_eq!(rows[1], (101, "bob".into(), 2.5));
    assert_eq!(rows[2], (102, "charlie".into(), 3.5));
}

#[test]
fn test_pg_copy_to_arrays() {
    let conn = create_pg_duckdb_connection_with_copy();
    let db = get_pg_copy_db();

    let sql = format!(
        "COPY (SELECT * FROM (VALUES \
            (CAST(200 AS BIGINT), [CAST(10 AS BIGINT), CAST(20 AS BIGINT)], ['pg', 'array']), \
            (CAST(201 AS BIGINT), CAST([] AS BIGINT[]), CAST([] AS VARCHAR[])), \
            (CAST(202 AS BIGINT), CAST(NULL AS BIGINT[]), CAST(NULL AS VARCHAR[])) \
        ) AS t(id, int_array, str_array)) \
        TO 'pgsql_copy_array_target' (FORMAT spanner, database_path '{}', endpoint '{}')",
        db.database_path(),
        db.emulator_host()
    );
    conn.execute_batch(&sql).unwrap();

    let rows = exec_spanner_on(
        db,
        "SELECT id, int_array, str_array FROM pgsql_copy_array_target WHERE id BETWEEN 200 AND 202 ORDER BY id",
    );

    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0].column::<i64>(0).unwrap(), 200);
    assert_eq!(rows[0].column::<Vec<i64>>(1).unwrap(), vec![10, 20]);
    assert_eq!(
        rows[0].column::<Vec<String>>(2).unwrap(),
        vec!["pg", "array"]
    );
    assert_eq!(rows[1].column::<i64>(0).unwrap(), 201);
    assert!(rows[1].column::<Vec<i64>>(1).unwrap().is_empty());
    assert!(rows[1].column::<Vec<String>>(2).unwrap().is_empty());
    assert_eq!(rows[2].column::<i64>(0).unwrap(), 202);
    assert!(rows[2].column::<Option<Vec<i64>>>(1).unwrap().is_none());
    assert!(rows[2].column::<Option<Vec<String>>>(2).unwrap().is_none());
}

#[test]
fn test_pg_copy_to_struct_json() {
    let conn = create_pg_duckdb_connection_with_copy();
    let db = get_pg_copy_db();

    let sql = format!(
        "COPY (SELECT \
            CAST(300 AS BIGINT) AS id, \
            struct_pack(label := 'pg', ok := true, nums := [CAST(1 AS BIGINT), CAST(2 AS BIGINT)]) AS doc \
        ) TO 'pgsql_copy_json_target' (FORMAT spanner, database_path '{}', endpoint '{}')",
        db.database_path(),
        db.emulator_host()
    );
    conn.execute_batch(&sql).unwrap();

    let rows = exec_spanner_on(
        db,
        "SELECT id, doc FROM pgsql_copy_json_target WHERE id = 300",
    );
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].column::<i64>(0).unwrap(), 300);
    let json = rows[0].column::<String>(1).unwrap();
    let value: serde_json::Value = serde_json::from_str(&json).unwrap();
    assert_eq!(value["label"], "pg");
    assert_eq!(value["ok"], true);
    assert_eq!(value["nums"], serde_json::json!([1, 2]));
}

#[test]
fn test_pg_copy_to_excludes_generated_column() {
    let conn = create_pg_duckdb_connection_with_copy();
    let db = get_pg_copy_db();

    // pgsql_copy_generated columns: id, amount, doubled (generated), label.
    // Only the 3 writable columns are targeted; doubled is computed by Spanner.
    let sql = format!(
        "COPY (SELECT CAST(400 AS BIGINT) AS id, CAST(21 AS BIGINT) AS amount, 'gen' AS label) \
         TO 'pgsql_copy_generated' (FORMAT spanner, database_path '{}', endpoint '{}')",
        db.database_path(),
        db.emulator_host()
    );
    conn.execute_batch(&sql).unwrap();

    let rows = exec_spanner_on(
        db,
        "SELECT amount, doubled, label FROM pgsql_copy_generated WHERE id = 400",
    );
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].column::<i64>(0).unwrap(), 21);
    assert_eq!(
        rows[0].column::<i64>(1).unwrap(),
        42,
        "generated column should be computed by Spanner"
    );
    assert_eq!(rows[0].column::<String>(2).unwrap(), "gen");
}

/// Exercise the public v2 owned-value API rather than the classic driver's
/// partially implemented Value::data_type for composite values.
fn open_native_connection() -> duckdb_neo::connection::Connection {
    register_static_extension().unwrap();
    duckdb_neo::environment::Environment::new()
        .unwrap()
        .open(duckdb_neo::environment::StorageLocation::InMemory)
        .unwrap()
        .connect()
        .unwrap()
}

fn owned_composite_params(
    connection: &duckdb_neo::connection::Connection,
    id: i64,
) -> duckdb_neo::value::Value {
    use duckdb_neo::{DuckDBType, ToValue, connection::FFILink, value::ValueInput};
    let int = i64::logical_type(connection).unwrap();
    let string = String::logical_type(connection).unwrap();
    let date = duckdb_neo::types::DateValue::logical_type(connection).unwrap();
    let json = duckdb_neo::logical_type::LogicalType::from_text(connection, "JSON").unwrap();
    let ids = [
        1_i64.value(connection).unwrap(),
        duckdb_neo::value::Value::null(connection, &int).unwrap(),
        3_i64.value(connection).unwrap(),
    ];
    let fixed = [
        7_i64.value(connection).unwrap(),
        8_i64.value(connection).unwrap(),
    ];
    let fields = [
        id.value(connection).unwrap(),
        connection
            .create_value(ValueInput::List {
                child_type: &int,
                children: &ids,
            })
            .unwrap(),
        connection
            .create_value(ValueInput::Array {
                child_type: &int,
                children: &fixed,
            })
            .unwrap(),
        r#"{"x":9,"n":null}"#.value(connection).unwrap().cast(connection, &json).unwrap(),
        connection
            .create_value(ValueInput::Decimal {
                value: 12345678901234567890123456789_i128,
                width: 38,
                scale: 9,
            })
            .unwrap(),
        connection
            .create_value(ValueInput::List {
                child_type: &string,
                children: &[],
            })
            .unwrap(),
        duckdb_neo::value::Value::null(connection, &date).unwrap(),
    ];
    connection
        .create_value(ValueInput::Struct {
            names: &["id", "ids", "fixed", "doc", "amount", "empty", "missing"],
            children: &fields,
        })
        .unwrap()
}

#[test]
fn test_v2_owned_composite_prepared_parameter_transport() {
    let conn = open_native_connection();
    let prepared = conn.prepare("SELECT spanner_params($p)", false).unwrap();
    for id in [9_007_199_254_740_993_i64, 42] {
        let value = owned_composite_params(&conn, id);
        let mut result = prepared
            .execute(duckdb_neo::Parameters::named(&[("p", &value)]))
            .unwrap();
        drop(value); // The lazy execution must own its parameter snapshot.
        let chunk = result.next_chunk().unwrap().unwrap();
        let reader = chunk.get_vector_at::<String>(0).unwrap().reader().unwrap();
        let payload: serde_json::Value =
            serde_json::from_str(reader.get(0).unwrap().unwrap()).unwrap();
        assert_eq!(payload["id"], serde_json::json!(id));
        assert_eq!(payload["ids"]["type"], "ARRAY<INT64>");
        assert_eq!(payload["ids"]["value"], serde_json::json!([1, null, 3]));
        assert_eq!(payload["fixed"]["type"], "ARRAY<INT64>");
        assert_eq!(payload["fixed"]["value"], serde_json::json!([7, 8]));
        assert_eq!(payload["amount"]["value"], "12345678901234567890.123456789");
        assert_eq!(payload["doc"]["type"], "JSON");
        assert_eq!(payload["empty"]["type"], "ARRAY<STRING>");
        assert_eq!(payload["empty"]["value"], serde_json::json!([]));
        assert_eq!(payload["missing"]["type"], "DATE");
        assert!(payload["missing"]["value"].is_null());
        drop(chunk);
        result.drain().unwrap();
    }
}

#[test]
fn test_v2_owned_composite_prepared_query_roundtrip() {
    let db = get_gsql_db();
    let conn = open_native_connection();
    let remote = "SELECT @id AS id, ARRAY_LENGTH(@ids) AS len, @ids[OFFSET(1)] IS NULL AS null_item, @fixed[OFFSET(1)] AS fixed, JSON_VALUE(@doc, '$.x') AS x, CAST(@amount AS STRING) AS amount, ARRAY_LENGTH(@empty) AS empty, @missing IS NULL AS missing";
    let sql = format!(
        "SELECT COLUMNS(*)::VARCHAR FROM spanner_query('{}', database_path := '{}', endpoint := 'http://{}', params := $p)",
        remote.replace('\'', "''"),
        db.database_path(),
        db.emulator_host()
    );
    let prepared = conn.prepare(sql.as_str(), false).unwrap();
    for id in [9_007_199_254_740_993_i64, 43] {
        let value = owned_composite_params(&conn, id);
        let mut result = prepared
            .execute(duckdb_neo::Parameters::named(&[("p", &value)]))
            .unwrap();
        drop(value);
        let chunk = result.next_chunk().unwrap().unwrap();
        assert_eq!(chunk.row_count().unwrap(), 1);
        let actual = (0..chunk.col_count())
            .map(|column| {
                chunk
                    .get_vector_at::<String>(column)
                    .unwrap()
                    .reader()
                    .unwrap()
                    .get(0)
                    .unwrap()
                    .unwrap()
                    .to_owned()
            })
            .collect::<Vec<_>>();
        assert_eq!(
            actual,
            [
                id.to_string(),
                "3".into(),
                "true".into(),
                "8".into(),
                "9".into(),
                "12345678901234567890.123456789".into(),
                "0".into(),
                "true".into()
            ]
        );
        drop(chunk);
        result.drain().unwrap();
    }
}

#[test]
fn test_v2_prepared_query_keeps_owned_settings_after_set() {
    let db = get_gsql_db();
    let conn = open_extension_connection();
    conn.execute_batch(&format!(
        "SET spanner_database_path = '{}'; SET spanner_endpoint = 'http://{}'; \
         PREPARE settings_snapshot AS SELECT x FROM spanner_query('SELECT 7 AS x'); \
         SET spanner_endpoint_mode = 'custom'",
        db.database_path(),
        db.emulator_host()
    ))
    .unwrap();
    let value: i64 = conn
        .query_row("EXECUTE settings_snapshot", [], |row| row.get(0))
        .unwrap();
    assert_eq!(value, 7);
    let error = conn
        .query_row("SELECT x FROM spanner_query('SELECT 7 AS x')", [], |row| {
            row.get::<_, i64>(0)
        })
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("endpoint_mode 'custom'"),
        "new bind ignored changed settings: {error}"
    );
}

#[test]
fn test_v2_copy_explain_does_not_connect_or_commit() {
    let conn = open_extension_connection();
    let plan: String = conn
        .query_row(
            "EXPLAIN COPY (SELECT 1::BIGINT AS Id) TO 'UnreachableTarget' \
         (FORMAT spanner, database_path 'projects/p/instances/i/databases/d', \
          endpoint 'http://127.0.0.1:1', mutation_batch_size 1)",
            [],
            |row| row.get(1),
        )
        .unwrap();
    assert!(!plan.is_empty());
    assert_eq!(
        conn.query_row("SELECT 42", [], |row| row.get::<_, i64>(0))
            .unwrap(),
        42
    );
}
