//! Execute the public extension against a recording gRPC service and the emulator.
//! The recording service implements only this slice's generated SQL, so a wrong
//! column mapping, missing predicate, untyped parameter or retry cannot hide.
use spanner_grpc_mock::{MockSpanner, google::spanner::v1 as proto};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use tonic::{Response, Status};

type Cell = prost_types::Value;
type Records = Arc<Mutex<Vec<proto::ExecuteSqlRequest>>>;

fn string(s: impl ToString) -> Cell {
    Cell {
        kind: Some(prost_types::value::Kind::StringValue(s.to_string())),
    }
}
fn null() -> Cell {
    Cell {
        kind: Some(prost_types::value::Kind::NullValue(0)),
    }
}
fn response(fields: &[(&str, proto::TypeCode)], rows: Vec<Vec<Cell>>) -> proto::PartialResultSet {
    proto::PartialResultSet {
        metadata: Some(proto::ResultSetMetadata {
            row_type: Some(proto::StructType {
                fields: fields
                    .iter()
                    .map(|(name, code)| proto::struct_type::Field {
                        name: name.to_string(),
                        r#type: Some(proto::Type {
                            code: *code as i32,
                            ..Default::default()
                        }),
                    })
                    .collect(),
            }),
            ..Default::default()
        }),
        values: rows.into_iter().flatten().collect(),
        ..Default::default()
    }
}

struct Fixture {
    endpoint: String,
    records: Records,
    deadlines: Arc<Mutex<Vec<Option<String>>>>,
    fail: Arc<AtomicBool>,
    stall: Arc<AtomicBool>,
    cancelled: Arc<AtomicUsize>,
    metadata_mode: Arc<AtomicUsize>,
    server: tokio::task::JoinHandle<()>,
}
impl Fixture {
    fn new() -> Self {
        Self::with_mock(MockSpanner::new())
    }
    fn with_mock(mut mock: MockSpanner) -> Self {
        let rt = super::test_runtime();
        let listener = rt
            .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
            .unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let records: Records = Default::default();
        let fail = Arc::new(AtomicBool::new(false));
        let stall = Arc::new(AtomicBool::new(false));
        let cancelled = Arc::new(AtomicUsize::new(0));
        let metadata_mode = Arc::new(AtomicUsize::new(0));
        mock.expect_create_session().returning(|request| {
            let role = request
                .into_inner()
                .session
                .unwrap_or_default()
                .creator_role;
            Ok(Response::new(proto::Session {
                name: format!("projects/test/instances/test/databases/test/sessions/test-{role}"),
                multiplexed: true,
                ..Default::default()
            }))
        });
        mock.expect_delete_session()
            .returning(|_| Ok(Response::new(())));
        let (record, failure, stalling, cancellations) = (
            records.clone(),
            fail.clone(),
            stall.clone(),
            cancelled.clone(),
        );
        let deadlines = Arc::new(Mutex::new(Vec::new()));
        let headers = deadlines.clone();
        let drift = metadata_mode.clone();
        mock.expect_execute_streaming_sql()
            .returning(move |request| {
                let timeout = request
                    .metadata()
                    .get("grpc-timeout")
                    .map(|t| t.to_str().unwrap().to_owned());
                let req = request.into_inner();
                if !req.sql.contains("INFORMATION_SCHEMA") {
                    headers.lock().unwrap().push(timeout);
                }
                record.lock().unwrap().push(req.clone());
                use proto::TypeCode::{Int64, String as Str};
                let metadata = req.sql.contains("INFORMATION_SCHEMA");
                let mut result = if req.sql.contains("DATABASE_OPTIONS") {
                    response(
                        &[("OPTION_VALUE", Str)],
                        vec![vec![string("GOOGLE_STANDARD_SQL")]],
                    )
                } else if metadata {
                    response(
                        &[
                            ("TABLE_SCHEMA", Str),
                            ("COLUMN_NAME", Str),
                            ("SPANNER_TYPE", Str),
                            ("IS_GENERATED", Str),
                        ],
                        [
                            ("Id", "INT64"),
                            ("Val", "INT64"),
                            ("TextVal", "STRING(MAX)"),
                        ]
                        .into_iter()
                        .map(|(name, ty)| {
                            vec![string(""), string(name), string(ty), string("NEVER")]
                        })
                        .collect(),
                    )
                } else {
                    if failure.swap(false, Ordering::SeqCst) {
                        return Err(Status::invalid_argument(
                            "deliberate accepted-filter failure",
                        ));
                    }
                    let (select, conditions) = req
                        .sql
                        .split_once(" WHERE ")
                        .map_or((req.sql.as_str(), ""), |(a, b)| (a, b));
                    assert_eq!(select, "SELECT `Id`, `Val`, `TextVal` FROM `Probe`");
                    let mut thresholds = Vec::new();
                    for condition in conditions.split(" AND ").filter(|s| !s.is_empty()) {
                        let (column, expr) = condition.split_once(' ').unwrap();
                        let (op, args) = expr.split_once(' ').unwrap();
                        assert!(matches!(op, ">" | "=" | "IN"));
                        let col = match column {
                            "`Id`" => 0,
                            "`Val`" => 1,
                            _ => panic!("unexpected filter {condition}"),
                        };
                        let values = args
                            .trim_matches(['(', ')'])
                            .split(", ")
                            .map(|s| {
                                let param = s.strip_prefix('@').unwrap();
                                assert_eq!(req.param_types.get(param).unwrap().code, Int64 as i32);
                                let cell = req.params.as_ref().unwrap().fields.get(param).unwrap();
                                let Some(prost_types::value::Kind::StringValue(value)) = &cell.kind
                                else {
                                    panic!("INT64 must travel as decimal string")
                                };
                                value.parse::<i64>().unwrap()
                            })
                            .collect::<Vec<_>>();
                        thresholds.push((col, op, values));
                    }
                    let source = [
                        (0, None, "zero"),
                        (1, Some(i64::MIN), "hello"),
                        (2, Some(-3), "HELLO"),
                        (3, Some(0), "hello"),
                        (4, Some(4), "other"),
                        (5, Some(4), "hello"),
                        (6, Some(i64::MAX), "HELLO"),
                    ];
                    let rows = source
                        .into_iter()
                        .filter(|(id, value, _)| {
                            thresholds.iter().all(|(col, op, values)| {
                                let candidate = if *col == 0 { Some(*id) } else { *value };
                                candidate.is_some_and(|v| {
                                    if *op == ">" {
                                        v > values[0]
                                    } else {
                                        values.contains(&v)
                                    }
                                })
                            })
                        })
                        .map(|(id, value, text)| {
                            vec![string(id), value.map_or_else(null, string), string(text)]
                        })
                        .collect();
                    response(&[("Id", Int64), ("Val", Int64), ("TextVal", Str)], rows)
                };
                if !metadata {
                    let fields = &mut result
                        .metadata
                        .as_mut()
                        .unwrap()
                        .row_type
                        .as_mut()
                        .unwrap()
                        .fields;
                    match drift.load(Ordering::SeqCst) {
                        1 => {
                            fields[1].r#type.as_mut().unwrap().code =
                                proto::TypeCode::Float64 as i32
                        }
                        2 => fields[1].name = "OtherValue".into(),
                        3 => {
                            fields.pop();
                        }
                        4 => fields.swap(0, 1),
                        5 => result.metadata = None,
                        6 => fields[1].r#type = None,
                        7 => fields.push(proto::struct_type::Field {
                            name: "Extra".into(),
                            r#type: Some(proto::Type {
                                code: Int64 as i32,
                                ..Default::default()
                            }),
                        }),
                        _ => (),
                    }
                }
                let (tx, rx) = tokio::sync::mpsc::channel(1);
                if !metadata && stalling.load(Ordering::SeqCst) {
                    // Send one valid row then keep the response open. A query timeout
                    // or dropped result must release the remote stream, not leak it.
                    let mut first = result;
                    // Supply more than a DuckDB vector so LIMIT can finish without
                    // another remote response. The stream deliberately stays open.
                    first.values = first
                        .values
                        .iter()
                        .cloned()
                        .cycle()
                        .take(3 * 5000)
                        .collect();
                    // The SDK buffers messages without resume tokens until EOF;
                    // real Spanner supplies tokens during a long-lived stream.
                    first.resume_token = b"table-sql-test-resume".to_vec();
                    tx.try_send(Ok(first)).unwrap();
                    let cancellations = cancellations.clone();
                    tokio::spawn(async move {
                        tx.closed().await;
                        cancellations.fetch_add(1, Ordering::SeqCst);
                    });
                } else {
                    tx.try_send(Ok(result)).unwrap();
                }
                Ok(Response::new(rx))
            });
        let server = rt.spawn(async move {
            tonic::transport::Server::builder()
                .add_service(proto::spanner_server::SpannerServer::new(mock))
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
                .await
                .unwrap();
        });
        Self {
            endpoint,
            records,
            deadlines,
            fail,
            stall,
            cancelled,
            metadata_mode,
            server,
        }
    }
    fn connection(&self) -> super::ExtensionTestConnection {
        let conn = super::open_extension_connection();
        conn.execute_batch(&format!("SET spanner_database_path='projects/test/instances/test/databases/test'; SET spanner_endpoint_mode='emulator'; SET spanner_endpoint='{}'", self.endpoint)).unwrap();
        conn
    }
    fn data_requests(&self) -> Vec<proto::ExecuteSqlRequest> {
        self.records
            .lock()
            .unwrap()
            .iter()
            .filter(|r| !r.sql.contains("INFORMATION_SCHEMA"))
            .cloned()
            .collect()
    }
}

#[test]
fn copy_interrupt_cannot_preempt_the_active_flush() {
    // Fire the real connection interrupt from the server before replying to
    // Begin or Commit. There are no sleeps or dependency on scheduler timing.
    for (before_commit, at) in [(true, 1), (false, 1), (false, 2)] {
        let mut mock = MockSpanner::new();
        let conn = super::open_extension_connection();
        let trigger = conn.interrupt_handle();
        let mut begins = 0;
        mock.expect_begin_transaction().returning(move |_| {
            begins += 1;
            if before_commit && begins == at {
                trigger.interrupt();
            }
            Ok(Response::new(proto::Transaction {
                id: vec![begins],
                ..Default::default()
            }))
        });
        let commits = Arc::new(Mutex::new(Vec::new()));
        let observed = commits.clone();
        let trigger = conn.interrupt_handle();
        mock.expect_commit().returning(move |req| {
            let req = req.into_inner();
            assert_eq!(req.mutations.len(), 1);
            let mut ids = observed.lock().unwrap();
            ids.push(req.transaction);
            if !before_commit && ids.len() == at as usize {
                trigger.interrupt();
            }
            Ok(Response::new(proto::CommitResponse {
                commit_timestamp: Some(prost_types::Timestamp {
                    seconds: 200,
                    nanos: 0,
                }),
                ..Default::default()
            }))
        });
        let fixture = Fixture::with_mock(mock);
        let sql = format!(
            "COPY (SELECT i AS Id, i AS Val, 'row' AS TextVal FROM range(4) r(i))
             TO 'Probe' (FORMAT spanner, mutation_batch_size 1, write_timeout_ms 12000,
             database_path 'projects/test/instances/test/databases/test', endpoint '{}')",
            fixture.endpoint
        );
        let error = conn.execute_batch(&sql).unwrap_err().to_string();
        assert!(error.to_lowercase().contains("interrupt"), "{error}");
        // On 2.0.1 all four rows are in one native flush. Its Context has
        // no interrupt getter. Keep this characterization test until the
        // callback can observe cancellation, then tighten the documented bound.
        let expected: Vec<_> = (1..=4)
            .map(|i| Some(proto::commit_request::Transaction::TransactionId(vec![i])))
            .collect();
        assert_eq!(*commits.lock().unwrap(), expected);
        assert_eq!(count(&conn, "SELECT 42::BIGINT"), 42);
    }
}

#[test]
fn copy_transaction_options_survive_aborts_and_batch_boundaries() {
    let mut mock = MockSpanner::new();
    let begins = Arc::new(Mutex::new(Vec::new()));
    let commits = Arc::new(Mutex::new(Vec::new()));
    let seen = begins.clone();
    mock.expect_begin_transaction().returning(move |req| {
        let mut seen = seen.lock().unwrap();
        seen.push(req.into_inner());
        Ok(Response::new(proto::Transaction {
            id: vec![seen.len() as u8],
            ..Default::default()
        }))
    });
    let seen = commits.clone();
    mock.expect_commit().returning(move |req| {
        let mut seen = seen.lock().unwrap();
        seen.push(req.into_inner());
        match seen.len() {
            1 => Err(Status::aborted("aborted before commit")),
            4 => Err(Status::invalid_argument("deliberate permanent rejection")),
            _ => Ok(Response::new(proto::CommitResponse {
                commit_timestamp: Some(prost_types::Timestamp {
                    seconds: 200,
                    nanos: 0,
                }),
                commit_stats: Some(proto::commit_response::CommitStats { mutation_count: 5 }),
                ..Default::default()
            })),
        }
    });
    let fixture = Fixture::with_mock(mock);
    let conn = fixture.connection();
    conn.execute_batch("SET spanner_database_role='writer'; SET threads=8")
        .unwrap();
    let tag = "t".repeat(50);
    let sql = format!(
        "COPY (SELECT i AS Id, i AS Val, 'row' AS TextVal FROM range(5) r(i))
         TO 'Probe' (FORMAT spanner, mutation_batch_size 1, transaction_tag '{tag}',
         commit_priority 'LoW', commit_stats true, RETURN_STATS)"
    );
    let err = conn.execute_batch(&sql).unwrap_err().to_string();
    for part in [
        "deliberate permanent rejection",
        "rows_written=2",
        "batch_row_range=3..=3",
        "confirmed_batches=2",
        "mutation_count=10",
    ] {
        assert!(err.contains(part), "{err}");
    }
    assert!(!err.contains(&tag));
    let begins = begins.lock().unwrap();
    let commits = commits.lock().unwrap();
    assert_eq!((begins.len(), commits.len()), (4, 4));
    for (i, (begin, commit)) in begins.iter().zip(commits.iter()).enumerate() {
        assert!(begin.session.ends_with("/test-writer"));
        assert_eq!(begin.session, commit.session);
        assert_eq!(begin.request_options, commit.request_options);
        let opts = commit.request_options.as_ref().unwrap();
        assert_eq!(opts.transaction_tag, tag);
        assert!(opts.request_tag.is_empty());
        assert_eq!(opts.priority, proto::request_options::Priority::Low as i32);
        assert!(commit.return_commit_stats);
        assert_eq!(
            commit.transaction,
            Some(proto::commit_request::Transaction::TransactionId(vec![
                i as u8 + 1
            ]))
        );
        assert_eq!(commit.mutations.len(), 1);
    }
    assert_eq!(commits[0].mutations, commits[1].mutations);
    assert_ne!(commits[1].mutations, commits[2].mutations);
    assert_ne!(commits[2].mutations, commits[3].mutations);
    assert_eq!(count(&conn, "SELECT 1::BIGINT"), 1);
}

#[test]
fn prepared_copy_keeps_bound_options_and_fresh_copy_uses_defaults() {
    let mut mock = MockSpanner::new();
    let attempt = AtomicUsize::new(0);
    mock.expect_begin_transaction().returning(move |_| {
        Ok(Response::new(proto::Transaction {
            id: vec![attempt.fetch_add(1, Ordering::SeqCst) as u8 + 1],
            ..Default::default()
        }))
    });
    let commits = Arc::new(Mutex::new(Vec::new()));
    let seen = commits.clone();
    mock.expect_commit().returning(move |req| {
        seen.lock().unwrap().push(req.into_inner());
        Ok(Response::new(proto::CommitResponse {
            commit_timestamp: Some(prost_types::Timestamp {
                seconds: 200,
                nanos: 0,
            }),
            ..Default::default()
        }))
    });
    let fixture = Fixture::with_mock(mock);
    let conn = fixture.connection();
    let input = "(SELECT 1::BIGINT AS Id, 2::BIGINT AS Val, 'test' AS TextVal)";
    conn.execute_batch(&format!(
        "SET spanner_database_role='writer';
         PREPARE tagged AS COPY {input} TO 'Probe' (FORMAT spanner,
            transaction_tag '_op=copy', commit_priority 'high', commit_stats true);
         SET spanner_database_role='other'"
    ))
    .unwrap();
    for _ in 0..2 {
        assert_eq!(count(&conn, "EXECUTE tagged"), 1);
    }
    conn.execute_batch(&format!(
        "COPY {input} TO 'Probe' (FORMAT spanner,
            transaction_tag NULL, commit_priority NULL, commit_stats NULL)"
    ))
    .unwrap();
    let commits = commits.lock().unwrap();
    assert_eq!(commits.len(), 3);
    for commit in &commits[..2] {
        let opts = commit.request_options.as_ref().unwrap();
        // Preserve bytes on the wire. Spanner strips leading underscores
        // when recording tags, so users should avoid them.
        assert_eq!(opts.transaction_tag, "_op=copy");
        assert_eq!(opts.priority, proto::request_options::Priority::High as i32);
        assert!(commit.session.ends_with("/test-writer"));
        assert!(commit.return_commit_stats);
    }
    let fresh = &commits[2];
    assert!(fresh.session.ends_with("/test-other"));
    let opts = fresh.request_options.clone().unwrap_or_default();
    assert_eq!(opts.priority, 0);
    assert!(opts.transaction_tag.is_empty());
    assert!(!fresh.return_commit_stats);
}

#[test]
fn copy_rejects_invalid_transaction_options_before_discovery() {
    let fixture = Fixture::new();
    let conn = fixture.connection();
    for (name, value) in [
        ("transaction_tag", format!("'{}'", "s".repeat(51))),
        ("transaction_tag", "'test\nsecret'".into()),
        ("transaction_tag", "'テスト'".into()),
        ("transaction_tag", "42".into()),
        ("transaction_tag", "['secret']".into()),
        ("transaction_tag", "'tag'||chr(0)||'secret'".into()),
        ("commit_priority", "'urgent'".into()),
        ("commit_priority", "['low']".into()),
        ("commit_stats", "'sometimes'".into()),
        ("commit_stats", "1".into()),
        ("commit_stats", "['true']".into()),
    ] {
        let error = conn
            .execute_batch(&format!(
                "COPY (SELECT 1 WHERE false) TO 'Probe' (FORMAT spanner, {name} {value})"
            ))
            .unwrap_err()
            .to_string();
        assert!(
            error.contains(name) && !error.contains("secret") && !error.contains("Unknown COPY"),
            "{error}"
        );
    }
    assert!(fixture.records.lock().unwrap().is_empty());
}

#[test]
fn copy_deadline_stops_after_an_unconfirmed_commit() {
    let mut mock = MockSpanner::new();
    mock.expect_begin_transaction().returning(|_| {
        Ok(Response::new(proto::Transaction {
            id: vec![1],
            ..Default::default()
        }))
    });
    let commits = Arc::new(AtomicUsize::new(0));
    let observed = commits.clone();
    let (release, wait) = std::sync::mpsc::channel::<()>();
    mock.expect_commit().returning(move |req| {
        assert!(req.get_ref().session.ends_with("/test-writer"));
        assert_eq!(req.get_ref().mutations.len(), 1);
        assert!(!req.get_ref().return_commit_stats);
        let opts = req.get_ref().request_options.clone().unwrap_or_default();
        assert!(opts.transaction_tag.is_empty());
        assert_eq!(opts.priority, 0);
        if observed.fetch_add(1, Ordering::SeqCst) == 1 {
            // Withhold the second acknowledgement until the client has returned.
            // A bounded wait also fails the test if the client ignores its deadline.
            tokio::task::block_in_place(|| {
                let _ = wait.recv_timeout(std::time::Duration::from_secs(10));
            });
        }
        Ok(Response::new(proto::CommitResponse {
            commit_timestamp: Some(prost_types::Timestamp {
                seconds: 200,
                nanos: 0,
            }),
            ..Default::default()
        }))
    });
    let fixture = Fixture::with_mock(mock);
    let conn = fixture.connection();
    conn.execute_batch("SET spanner_database_role='writer'")
        .unwrap();
    let error = conn
        .execute_batch(
            "COPY (SELECT i AS Id, i AS Val, 'row' AS TextVal FROM range(3) r(i))
         TO 'Probe' (FORMAT spanner, mutation_batch_size 1, write_timeout_ms 2000)",
        )
        .unwrap_err()
        .to_string();
    drop(release);
    for expected in [
        "write_timeout_ms expired",
        "unknown",
        "confirmed_rows_before_batch=1",
        "batch_row_range=2..=2",
    ] {
        assert!(error.contains(expected), "{error}");
    }
    assert_eq!(commits.load(Ordering::SeqCst), 2);
    assert_eq!(count(&conn, "SELECT 1::BIGINT"), 1);
}

#[test]
fn sql_table_rejects_result_schema_drift_even_for_empty_or_count_only_results() {
    let fixture = Fixture::new();
    let conn = fixture.connection();
    for mode in 1..=7 {
        fixture.metadata_mode.store(mode, Ordering::SeqCst);
        for projection in ["count(*)", "count(TextVal)"] {
            for predicate in ["Val > 3", "Val > 9223372036854775807::BIGINT"] {
                let before = fixture.data_requests().len();
                let sql = format!("SELECT {projection} FROM {SOURCE} WHERE {predicate}");
                let result = conn.query_row(&sql, [], |r| r.get::<_, i64>(0));
                assert!(
                    result.is_err(),
                    "schema drift mode={mode} was accepted for {sql}: {result:?}"
                );
                assert_eq!(
                    fixture.data_requests().len(),
                    before + 1,
                    "no fallback after schema mismatch"
                );
                assert_eq!(count(&conn, "SELECT 42"), 42);
            }
        }
        fixture.metadata_mode.store(0, Ordering::SeqCst);
        assert_eq!(
            count(
                &conn,
                &format!("SELECT count(*) FROM {SOURCE} WHERE Val > 3")
            ),
            3
        );
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        self.server.abort();
    }
}
const SOURCE: &str = "spanner_table_sql('Probe', dialect := 'googlesql')";
fn count(conn: &duckdb::Connection, sql: &str) -> i64 {
    conn.query_row(sql, [], |r| r.get(0)).unwrap()
}

#[test]
fn sql_table_predicate_differential_and_rpc_contract() {
    let fixture = Fixture::new();
    let conn = fixture.connection();
    conn.execute_batch("CREATE TABLE baseline AS SELECT * FROM spanner_table_sql('Probe', dialect := 'googlesql', filter_pushdown := false)").unwrap();
    let predicates = [
        "TRUE",
        "Val > 0",
        "Val > 3 AND Id < 6",
        "Val IS NULL",
        "Val > 0 OR Val IS NULL",
        "NOT (Val > 0)",
        "Val >= 0",
        "Val = 4",
        "Val <> 4",
        "COALESCE(Val,100) > 5",
        "TextVal = 'hello'",
        "TextVal COLLATE NOCASE = 'hello'",
        "Val > 0 AND TextVal COLLATE NOCASE = 'hello'",
        "Val > 100",
        "Val > 0 AND Val > 3",
        "Val > '-9223372036854775808'::BIGINT",
        "Val > 9223372036854775807::BIGINT",
        "Val > NULL::BIGINT",
        "Val > 0 AND Val < 10",
        "0 < Val",
        "Val > (0::INTEGER)",
        "Val > (0.5::DOUBLE)",
        "Id IN (SELECT Id FROM baseline WHERE Val > 0)",
        "Val > Id",
        "Val::VARCHAR > '3'",
        "Val > 0 AND Id > 3",
        "Val BETWEEN -3 AND 4",
        "Val IN (0,4)",
        "Val IN (NULL,4,0)",
        "Val IN (-3,4,4) AND Id = 2",
        "Id IN (1,3,5) AND Val > 0",
        "Id IN (1,2,3) AND Val IN (-3,4)",
        "Id NOT IN (1,4,NULL)",
        "Id IN (0,2,4,6,8,10,12,14,16,18,20,22)",
        "Id IN (0,2,4,6,8,10,12,14,16,18,20,22,24)",
        "Val IN ('-9223372036854775808'::BIGINT,0,9223372036854775807::BIGINT)",
        "Val IN (-3, 0, 4) AND Val > 0",
        "Val IN (-3, 0, 4) AND Val IN (4, 5, 6)",
        "Val > 0 OR Id > 3",
        "Val > 9223372036854775808::HUGEINT",
        "Val > -9223372036854775809::HUGEINT",
        "abs(Val::HUGEINT) > 3",
        "Val IS NOT NULL",
    ];
    for predicate in predicates {
        let sql = format!(
            "SELECT count(*)::BIGINT FROM ((SELECT * FROM {SOURCE} WHERE {predicate} EXCEPT ALL SELECT * FROM baseline WHERE {predicate}) UNION ALL (SELECT * FROM baseline WHERE {predicate} EXCEPT ALL SELECT * FROM {SOURCE} WHERE {predicate}))"
        );
        assert_eq!(count(&conn, &sql), 0, "{predicate}");
    }
    let before = fixture.data_requests().len();
    assert_eq!(
        count(
            &conn,
            &format!("SELECT count(*) FROM {SOURCE} WHERE Val > 3 AND Id > 3")
        ),
        3
    );
    let requests = fixture.data_requests();
    let req = &requests[before];
    assert!(req.sql.contains("`Val` > @"), "{}", req.sql);
    assert!(req.sql.contains("`Id` > @"), "{}", req.sql);
    assert!(!req.sql.contains(" > 3"));
    assert_eq!(req.param_types.len(), 2);
    // Distinct/duplicate/reordered projections, a filter-only column and zero
    // user columns must use bind ordinals rather than projection positions.
    assert_eq!(
        count(
            &conn,
            &format!(
                "SELECT count(*) FROM (SELECT TextVal, Id, Id AS Again FROM {SOURCE} WHERE Val > 3)"
            )
        ),
        3
    );
    assert_eq!(
        count(
            &conn,
            &format!("SELECT count(*) FROM (SELECT DISTINCT Val FROM {SOURCE} WHERE Id > 0)")
        ),
        5
    );
    let before = fixture.data_requests().len();
    assert_eq!(
        count(
            &conn,
            "SELECT count(*) FROM spanner_table_sql('Probe', dialect := 'googlesql', filter_pushdown := false) WHERE Val > 3"
        ),
        3
    );
    assert!(!fixture.data_requests()[before].sql.contains(" WHERE "));
    for predicate in [
        "Val > 0 OR Val IS NULL",
        "Val <> 4",
        "TextVal COLLATE NOCASE = 'hello'",
        "Val > 0.5::DOUBLE",
    ] {
        let before = fixture.data_requests().len();
        let _ = count(
            &conn,
            &format!("SELECT count(*) FROM {SOURCE} WHERE {predicate}"),
        );
        assert!(
            !fixture.data_requests()[before].sql.contains(" WHERE "),
            "unsupported predicate must stay local: {predicate}"
        );
    }
}

#[test]
fn sql_table_equality_and_membership_wire_format() {
    let fixture = Fixture::new();
    let c = fixture.connection();
    assert_eq!(
        count(
            &c,
            &format!("SELECT count(*) FROM {SOURCE} WHERE Id = 4 AND Val = 4")
        ),
        1
    );
    let r = fixture.data_requests().pop().unwrap();
    assert_eq!(r.sql.matches(" = @").count(), 2, "{}", r.sql);
    assert_eq!(
        count(
            &c,
            &format!("SELECT count(*) FROM {SOURCE} WHERE Id IN (1,3,5)")
        ),
        3
    );
    let r = fixture.data_requests().pop().unwrap();
    assert!(r.sql.contains(" IN (@"), "{}", r.sql);
}
#[test]
fn sql_table_prepared_rebind_and_join_state_isolation() {
    let fixture = Fixture::new();
    let conn = fixture.connection();
    let mut stmt = conn
        .prepare(&format!(
            "SELECT count(*) FROM {SOURCE} WHERE Val > ?::BIGINT"
        ))
        .unwrap();
    for (threshold, expected) in [
        (0_i64, 3),
        (3, 3),
        (100, 1),
        (-4, 5),
        (i64::MAX, 0),
        (i64::MIN, 5),
        (0, 3),
    ] {
        let actual: i64 = stmt.query_row([threshold], |r| r.get(0)).unwrap();
        assert_eq!(actual, expected, "threshold {threshold}");
    }
    // Named table parameters also force a fresh bind with its own owned profile.
    let mut named = conn.prepare("SELECT count(*) FROM spanner_table_sql(?, dialect := 'googlesql') WHERE Val > ?::BIGINT").unwrap();
    for threshold in [100_i64, 0, 100, -4] {
        let actual: i64 = named
            .query_row(duckdb::params!["Probe", threshold], |r| r.get(0))
            .unwrap();
        assert_eq!(
            actual,
            if threshold == 100 {
                1
            } else if threshold == 0 {
                3
            } else {
                5
            }
        );
    }
    assert_eq!(
        count(
            &conn,
            &format!(
                "SELECT count(*) FROM {SOURCE} a JOIN {SOURCE} b ON a.Id=b.Id WHERE a.Val>0 AND b.Id>4"
            )
        ),
        2
    );
    assert_eq!(
        count(
            &conn,
            &format!("SELECT count(*) FROM {SOURCE} WHERE Val > -4")
        ),
        5
    );
    // Optimizer copies of a CTE, unions and outer joins must not accidentally
    // share accepted filters between logically independent source instances.
    for materialization in ["MATERIALIZED", "NOT MATERIALIZED"] {
        let query = format!(
            "WITH s AS {materialization} (SELECT * FROM {SOURCE}) SELECT count(*) FROM s a CROSS JOIN s b WHERE a.Val > 0 AND b.Id > 4"
        );
        assert_eq!(count(&conn, &query), 6, "{materialization}");
        let query = format!(
            "WITH s AS {materialization} (SELECT * FROM {SOURCE}) SELECT count(*) FROM ((SELECT Id FROM s WHERE Val > 0) UNION ALL (SELECT Id FROM s WHERE Val < -1))"
        );
        assert_eq!(count(&conn, &query), 5, "{materialization}");
    }
    assert_eq!(
        count(
            &conn,
            &format!(
                "SELECT count(*) FROM {SOURCE} a LEFT JOIN {SOURCE} b ON a.Id=b.Id AND b.Val>0 WHERE a.Id>0"
            )
        ),
        6
    );
}

#[test]
fn sql_table_accepted_failure_has_no_unfiltered_fallback_and_recovers() {
    let fixture = Fixture::new();
    let conn = fixture.connection();
    fixture.fail.store(true, Ordering::SeqCst);
    let error = conn
        .query_row(
            &format!("SELECT count(*) FROM {SOURCE} WHERE Val > 3"),
            [],
            |r| r.get::<_, i64>(0),
        )
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("deliberate accepted-filter failure"),
        "{error}"
    );
    let requests = fixture.data_requests();
    assert_eq!(requests.len(), 1, "must not retry with an unfiltered query");
    assert!(requests[0].sql.contains("`Val` > @"));
    assert_eq!(count(&conn, "SELECT 42"), 42);
    assert_eq!(
        count(
            &conn,
            &format!("SELECT count(*) FROM {SOURCE} WHERE Val > 3")
        ),
        3
    );
}

#[test]
fn sql_table_deadlines_cover_residual_and_pushed_filters() {
    let f = Fixture::new();
    let c = f.connection();
    c.execute_batch("SET spanner_rpc_attempt_timeout_ms=7000")
        .unwrap();
    for (opts, expected) in [
        ("", Some("7000000u")),
        (
            ", filter_pushdown:=false, rpc_attempt_timeout_ms:=5000",
            Some("5000000u"),
        ),
        (", rpc_attempt_timeout_ms:=0", None),
    ] {
        assert_eq!(
            count(
                &c,
                &format!(
                    "SELECT count(*) FROM spanner_table_sql('Probe',database_role:='reader',request_tag:='filtered'{opts}) WHERE Val > 0"
                )
            ),
            3
        );
        let last = f.data_requests().pop().unwrap();
        assert_eq!(last.request_options.unwrap().request_tag, "filtered");
        assert!(
            f.records
                .lock()
                .unwrap()
                .iter()
                .all(|r| r.session.ends_with("/test-reader"))
        );
        let mut headers = f.deadlines.lock().unwrap();
        assert_eq!(headers.len(), 1);
        let got = headers.pop().unwrap();
        if expected.is_some() {
            assert_eq!(got.as_deref(), expected);
        } else {
            assert_ne!(got.as_deref(), Some("7000000u"));
        }
    }
}

#[test]
fn sql_table_options_and_validation_before_remote_execution() {
    let fixture = Fixture::new();
    let conn = fixture.connection();
    for source in [
        "spanner_table_sql(NULL)",
        "spanner_table_sql('Probe', rpc_attempt_timeout_ms := -1)",
        "spanner_table_sql('Probe', rpc_attempt_timeout_ms := 31536000001)",
        "spanner_table_sql('')",
        "spanner_table_sql('.Probe')",
        "spanner_table_sql('a.b.c')",
        "spanner_table_sql('Probe', dialect := 'postgresql')",
        "spanner_table_sql('Probe', dialect := 'invalid')",
        "spanner_table_sql('Probe', priority := 'invalid')",
        "spanner_table_sql('Probe', exact_staleness_secs := -1)",
        "spanner_table_sql('Probe', exact_staleness_secs := 1, max_staleness_secs := 1)",
        "spanner_table_sql('Probe', index := 'x')",
        "spanner_table_sql('Probe', use_data_boost := true)",
    ] {
        assert!(
            conn.prepare(&format!("SELECT * FROM {source}")).is_err(),
            "{source}"
        );
    }
    assert!(fixture.records.lock().unwrap().is_empty());
    assert_eq!(
        count(
            &conn,
            "SELECT count(*) FROM spanner_table_sql('Probe', dialect := 'googlesql', priority := 'low', exact_staleness_secs := 5) WHERE Val > 0"
        ),
        3
    );
    let req = fixture.data_requests().pop().unwrap();
    assert_eq!(
        req.request_options.unwrap().priority,
        proto::request_options::Priority::Low as i32
    );
    let Some(proto::transaction_selector::Selector::SingleUse(options)) =
        req.transaction.unwrap().selector
    else {
        panic!("single use")
    };
    let Some(proto::transaction_options::Mode::ReadOnly(read)) = options.mode else {
        panic!("read only")
    };
    assert!(
        matches!(read.timestamp_bound, Some(proto::transaction_options::read_only::TimestampBound::ExactStaleness(v)) if v.seconds == 5)
    );
}

#[test]
fn sql_table_stream_timeout_cancels_and_connection_recovers() {
    let fixture = Fixture::new();
    let conn = fixture.connection();
    conn.execute_batch("SET spanner_stream_idle_timeout_secs=1")
        .unwrap();
    fixture.stall.store(true, Ordering::SeqCst);
    let start = std::time::Instant::now();
    let result = conn.query_row(
        &format!("SELECT count(*) FROM {SOURCE} WHERE Val > 0"),
        [],
        |r| r.get::<_, i64>(0),
    );
    assert!(result.is_err());
    assert!(start.elapsed() < std::time::Duration::from_secs(15));
    super::test_runtime().block_on(async {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while fixture.cancelled.load(Ordering::SeqCst) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    });
    fixture.stall.store(false, Ordering::SeqCst);
    assert_eq!(
        count(
            &conn,
            &format!("SELECT count(*) FROM {SOURCE} WHERE Val > 0")
        ),
        3
    );
}

#[test]
fn sql_table_emulator_matches_scan_all_scalar_types_and_residuals() {
    let db = super::get_gsql_db();
    let conn = super::open_extension_connection();
    conn.execute_batch(&format!(
        "SET spanner_database_path='{}'; SET spanner_endpoint='{}'",
        db.database_path(),
        db.emulator_host()
    ))
    .unwrap();
    for table in [
        "ScalarTypes",
        "NumericTypes",
        "ArrayTypes",
        "UuidTypes",
        "EmptyTable",
    ] {
        let sql = format!(
            "SELECT count(*) FROM ((SELECT * FROM spanner_table_sql('{table}') EXCEPT ALL SELECT * FROM spanner_scan('{table}')) UNION ALL (SELECT * FROM spanner_scan('{table}') EXCEPT ALL SELECT * FROM spanner_table_sql('{table}')))"
        );
        assert_eq!(count(&conn, &sql), 0, "{table}");
    }
    // This emulator reports STRING(0) for this view. Both entrypoints must
    // reject that malformed metadata rather than loosen the shared type parser.
    for source in ["spanner_table_sql", "spanner_scan"] {
        let error = conn
            .prepare(&format!("SELECT * FROM {source}('ScalarTypesView')"))
            .unwrap_err();
        assert!(error.to_string().contains("STRING(0)"), "{error}");
    }
    for predicate in [
        "Id > 1",
        "Id > 0 AND Int64Col > 0",
        "Int64Col IS NULL",
        "Int64Col > 0 OR Int64Col IS NULL",
        "StringCol COLLATE NOCASE = 'hello'",
        "Int64Col > 0.5",
        "Id > 0 AND BoolCol",
    ] {
        let sql = format!(
            "SELECT count(*) FROM ((SELECT * FROM spanner_table_sql('ScalarTypes') WHERE {predicate} EXCEPT ALL SELECT * FROM spanner_scan('ScalarTypes') WHERE {predicate}) UNION ALL (SELECT * FROM spanner_scan('ScalarTypes') WHERE {predicate} EXCEPT ALL SELECT * FROM spanner_table_sql('ScalarTypes') WHERE {predicate}))"
        );
        assert_eq!(count(&conn, &sql), 0, "{predicate}");
    }
}

#[test]
fn sql_table_native_v2_prepared_plan_policy_and_changing_parameters() {
    use duckdb_neo::{
        Parameters,
        environment::{Environment, StorageLocation},
    };
    let fixture = Fixture::new();
    duckdb_spanner::register_static_extension().unwrap();
    let env = Environment::new().unwrap();
    let db = env.open(StorageLocation::InMemory).unwrap();
    let conn = db.connect().unwrap();
    for sql in [
        "SET spanner_database_path='projects/test/instances/test/databases/test'".to_string(),
        format!("SET spanner_endpoint='{}'", fixture.endpoint),
        "SET spanner_endpoint_mode='emulator'".to_string(),
    ] {
        conn.execute(sql, Parameters::None).unwrap();
    }
    let sql = format!("SELECT count(*)::BIGINT FROM {SOURCE} WHERE Val > $1::BIGINT");
    for require_cacheable in [false, true] {
        let prepared = match conn.prepare(sql.as_str(), require_cacheable) {
            Ok(p) => p,
            Err(e) if require_cacheable => {
                assert!(e.to_string().to_lowercase().contains("cach"), "{e}");
                continue;
            }
            Err(e) => panic!("{e}"),
        };
        for (value, expected) in [
            (Some(0_i64), 3),
            (Some(100), 1),
            (None, 0),
            (Some(-4), 5),
            (Some(i64::MAX), 0),
            (Some(0), 3),
        ] {
            let mut result = prepared.execute(Parameters::positional(&[&value])).unwrap();
            let chunk = result.next_chunk().unwrap().unwrap();
            assert_eq!(
                chunk
                    .get_vector_at::<i64>(0)
                    .unwrap()
                    .reader()
                    .unwrap()
                    .get(0)
                    .unwrap(),
                Some(&expected),
                "cacheable={require_cacheable}, value={value:?}"
            );
        }
    }
}

#[test]
fn sql_table_early_limit_releases_remote_stream() {
    let fixture = Fixture::new();
    let conn = fixture.connection();
    conn.execute_batch("SET spanner_stream_idle_timeout_secs=3")
        .unwrap();
    fixture.stall.store(true, Ordering::SeqCst);
    assert_eq!(
        count(
            &conn,
            &format!("SELECT Id FROM {SOURCE} WHERE Val > 0 LIMIT 1")
        ),
        4
    );
    super::test_runtime().block_on(async {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while fixture.cancelled.load(Ordering::SeqCst) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    });
    fixture.stall.store(false, Ordering::SeqCst);
    assert_eq!(
        count(
            &conn,
            &format!("SELECT count(*) FROM {SOURCE} WHERE Val > 0")
        ),
        3
    );
}

#[test]
fn sql_table_emulator_multivector_quoted_columns_prepared_and_pg_rejection() {
    let rt = super::test_runtime();
    let ddls = vec![
        "CREATE TABLE `Order` (Id INT64 NOT NULL, `select` INT64) PRIMARY KEY (Id)".into(),
        "CREATE VIEW IntView SQL SECURITY INVOKER AS SELECT o.Id AS Id FROM `Order` o".into(),
    ];
    let values = (0..5001)
        .map(|i| format!("({i},{})", i - 2500))
        .collect::<Vec<_>>()
        .join(",");
    let dmls = vec![format!(
        "INSERT INTO `Order` (Id, `select`) VALUES {values}"
    )];
    let db = rt
        .block_on(super::get_emulator().create_database(
            "table-sql-read",
            google_cloud_spanner_admin_database_v1::model::DatabaseDialect::GoogleStandardSql,
            ddls,
            dmls,
        ))
        .unwrap();
    let conn = super::open_extension_connection();
    conn.execute_batch(&format!(
        "SET spanner_database_path='{}'; SET spanner_endpoint='{}'",
        db.database_path(),
        db.emulator_host()
    ))
    .unwrap();
    assert_eq!(
        count(&conn, "SELECT count(*) FROM spanner_table_sql('Order')"),
        5001
    );
    assert_eq!(
        count(
            &conn,
            "SELECT count(*) FROM spanner_table_sql('IntView') WHERE Id > 2500"
        ),
        2500
    );
    let mut prepared = conn.prepare("SELECT count(*), sum(\"select\") FROM spanner_table_sql('Order') WHERE \"select\" > ?::BIGINT").unwrap();
    for n in [0_i64, 2499, -2501, 2500, 0] {
        let (size, sum): (i64, Option<i64>) = prepared
            .query_row([n], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap();
        let expected: Vec<_> = (-2500..=2500_i64).filter(|v| *v > n).collect();
        assert_eq!(size, expected.len() as i64);
        assert_eq!(
            sum,
            if expected.is_empty() {
                None
            } else {
                Some(expected.iter().sum())
            }
        );
    }
    let pg = super::get_pg_db();
    let error = conn
        .prepare(&format!(
            "SELECT * FROM spanner_table_sql('users', database_path := '{}')",
            pg.database_path()
        ))
        .unwrap_err();
    assert!(error.to_string().contains("only GoogleSQL"), "{error}");
}
