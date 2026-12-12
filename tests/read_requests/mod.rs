//! Inspect the requests emitted by the public SQL entry points on a local gRPC service.
use prost_types::{Value as Cell, value::Kind};
use spanner_grpc_mock::{MockSpanner, google::spanner::v1 as proto};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};
use tonic::{Request, Response, Status};

fn text(s: &str) -> Cell {
    Cell {
        kind: Some(Kind::StringValue(s.into())),
    }
}
fn list(values: Vec<Cell>) -> Cell {
    Cell {
        kind: Some(Kind::ListValue(prost_types::ListValue { values })),
    }
}
fn null() -> Cell {
    Cell {
        kind: Some(Kind::NullValue(0)),
    }
}

type Stream = Response<tokio::sync::mpsc::Receiver<Result<proto::PartialResultSet, Status>>>;

fn rows(fields: &[(&str, proto::TypeCode)], values: Vec<Cell>) -> Stream {
    stream_rows(fields, values, false)
}

fn stream_rows(fields: &[(&str, proto::TypeCode)], values: Vec<Cell>, late_error: bool) -> Stream {
    stream_with_plan(fields, values, late_error, None)
}
fn stream_with_plan(
    fields: &[(&str, proto::TypeCode)],
    values: Vec<Cell>,
    late_error: bool,
    plan: Option<proto::QueryPlan>,
) -> Stream {
    let result = proto::PartialResultSet {
        stats: plan.map(|query_plan| proto::ResultSetStats {
            query_plan: Some(query_plan),
            ..Default::default()
        }),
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
        values,
        resume_token: b"resume-after-row".to_vec(),
        ..Default::default()
    };
    let (tx, rx) = tokio::sync::mpsc::channel(2);
    tx.try_send(Ok(result)).unwrap();
    if late_error {
        tx.try_send(Err(Status::invalid_argument("late stream failure")))
            .unwrap();
    }
    Response::new(rx)
}

#[derive(Default)]
struct Observations {
    steps: Vec<(&'static str, Option<String>)>,
    sql: Vec<proto::ExecuteSqlRequest>,
    partition_sql: Vec<proto::PartitionQueryRequest>,
    read_keys: Vec<proto::KeySet>,
}

fn record<T>(events: &mut Observations, step: &'static str, req: &Request<T>) {
    events.steps.push((
        step,
        req.metadata()
            .get("grpc-timeout")
            .map(|h| h.to_str().unwrap().into()),
    ));
}

struct Service {
    addr: std::net::SocketAddr,
    conn: super::ExtensionTestConnection,
    seen: Arc<Mutex<Observations>>,
    fail_partition: Arc<AtomicBool>,
    late_error: Arc<AtomicBool>,
    server: tokio::task::JoinHandle<()>,
}
impl Drop for Service {
    fn drop(&mut self) {
        self.server.abort();
    }
}
impl Service {
    fn new() -> Self {
        let seen = Arc::new(Mutex::new(Observations::default()));
        let late_error = Arc::new(AtomicBool::new(false));
        let fail_partition = Arc::new(AtomicBool::new(false));
        let mut mock = MockSpanner::new();
        mock.expect_create_session().returning(|_| {
            Ok(Response::new(proto::Session {
                name: "projects/test/instances/test/databases/test/sessions/read".into(),
                multiplexed: true,
                ..Default::default()
            }))
        });
        mock.expect_delete_session()
            .returning(|_| Ok(Response::new(())));
        mock.expect_begin_transaction().returning(|_| {
            Ok(Response::new(proto::Transaction {
                id: vec![1],
                read_timestamp: Some(prost_types::Timestamp {
                    seconds: 123456789,
                    nanos: 0,
                }),
                ..Default::default()
            }))
        });
        let result = || {
            Response::new(proto::PartitionResponse {
                partitions: vec![proto::Partition {
                    partition_token: vec![10],
                }],
                transaction: None,
            })
        };
        let (observed, fail) = (seen.clone(), fail_partition.clone());
        mock.expect_partition_query().returning(move |req| {
            let mut observed = observed.lock().unwrap();
            record(&mut observed, "partition_query", &req);
            observed.partition_sql.push(req.into_inner());
            if fail.load(Ordering::SeqCst) {
                return Err(Status::failed_precondition("unpartitionable"));
            }
            Ok(result())
        });
        let (observed, fail) = (seen.clone(), fail_partition.clone());
        mock.expect_partition_read().returning(move |req| {
            let mut observed = observed.lock().unwrap();
            record(&mut observed, "partition_read", &req);
            observed.read_keys.push(req.into_inner().key_set.unwrap());
            if fail.load(Ordering::SeqCst) {
                return Err(Status::failed_precondition("unpartitionable"));
            }
            Ok(result())
        });
        let observed = seen.clone();
        let late = late_error.clone();
        mock.expect_streaming_read().returning(move |req| {
            let mut observed = observed.lock().unwrap();
            let step = if req.get_ref().partition_token.is_empty() {
                "serial_read"
            } else {
                "execute_read_partition"
            };
            record(&mut observed, step, &req);
            observed.read_keys.push(req.into_inner().key_set.unwrap());
            Ok(stream_rows(
                &[("Id", proto::TypeCode::Int64)],
                vec![text("1")],
                late.load(Ordering::SeqCst),
            ))
        });
        let observed = seen.clone();
        let late = late_error.clone();
        mock.expect_execute_streaming_sql().returning(move |req| {
            use proto::TypeCode::{Int64, String as Str};
            let sql = &req.get_ref().sql;
            if sql.contains("INFORMATION_SCHEMA.COLUMNS") {
                return Ok(rows(
                    &[
                        ("TABLE_SCHEMA", Str),
                        ("COLUMN_NAME", Str),
                        ("SPANNER_TYPE", Str),
                        ("IS_GENERATED", Str),
                    ],
                    vec![text(""), text("Id"), text("INT64"), text("NEVER")],
                ));
            }
            if sql.contains("information_schema.key_column_usage") {
                return Ok(rows(&[("column_name", Str)], vec![text("Id")]));
            }
            let plan =
                req.get_ref().query_mode == proto::execute_sql_request::QueryMode::Plan as i32;
            let step = if plan {
                "plan"
            } else if req.get_ref().partition_token.is_empty() {
                "serial_query"
            } else {
                "execute_query_partition"
            };
            let mut observed = observed.lock().unwrap();
            record(&mut observed, step, &req);
            let fixture = match sql.as_str() {
                "SELECT 10" => Some(proto::QueryPlan::default()),
                "SELECT @p" => Some(proto::QueryPlan {
                    plan_nodes: vec![proto::PlanNode {
                        display_name: "Scan".into(),
                        ..Default::default()
                    }],
                    ..Default::default()
                }),
                _ => None,
            };
            observed.sql.push(req.into_inner());
            if plan && fixture.is_some() {
                return Ok(stream_with_plan(
                    &[("Id", Int64)],
                    vec![],
                    late.load(Ordering::SeqCst),
                    fixture,
                ));
            }
            Ok(stream_rows(
                &[("Id", Int64)],
                if plan { vec![] } else { vec![text("1")] },
                !plan && late.load(Ordering::SeqCst),
            ))
        });
        let rt = super::test_runtime();
        let listener = rt
            .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
            .unwrap();
        let addr = listener.local_addr().unwrap();
        let server = rt.spawn(async move {
            tonic::transport::Server::builder()
                .add_service(proto::spanner_server::SpannerServer::new(mock))
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
                .await
                .unwrap();
        });
        let conn = super::open_extension_connection();
        conn.execute_batch(&format!(
            "SET spanner_database_path='projects/test/instances/test/databases/test';
            SET spanner_endpoint_mode='emulator'; SET spanner_endpoint='http://{addr}'"
        ))
        .unwrap();
        Self {
            addr,
            conn,
            server,
            seen,
            fail_partition,
            late_error,
        }
    }
}

// Exercise the actual SDK transport, not just the resolved profile. Use a child
// process so that an emulator environment cannot affect concurrent tests.
#[test]
fn explicit_endpoint_wins_over_emulator_environment() {
    const CHILD: &str = "DUCKDB_SPANNER_TEST_ENDPOINT_CHILD";
    let service = Service::new();
    if std::env::var_os(CHILD).is_some() {
        let count: i64 = service.conn.query_row(
            "SELECT count(*) FROM spanner_query_plan('SELECT 1', rpc_attempt_timeout_ms := 5000)",
            [],
            |row| row.get(0),
        ).unwrap();
        assert_eq!(count, 1);
        assert_eq!(
            service.seen.lock().unwrap().steps.len(),
            1,
            "explicit endpoint did not receive PLAN"
        );
        println!("explicit endpoint received PLAN");
        return;
    }
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "read_requests::explicit_endpoint_wins_over_emulator_environment",
            "--nocapture",
        ])
        .env(CHILD, "1")
        .env("SPANNER_EMULATOR_HOST", service.addr.to_string())
        .output()
        .unwrap();
    assert!(
        service.seen.lock().unwrap().steps.is_empty(),
        "SDK redirected PLAN to SPANNER_EMULATOR_HOST"
    );
    assert!(
        output.status.success()
            && String::from_utf8_lossy(&output.stdout).contains("explicit endpoint received PLAN"),
        "{output:?}"
    );
}

#[test]
fn plan_only_distinguishes_omitted_empty_and_nonempty_plans() {
    let service = Service::new();
    for invalid in [
        "NULL",
        "''",
        "'SELECT 1',priority:='bad'",
        "'SELECT 1',params:='{'",
    ] {
        assert!(
            service
                .conn
                .prepare(&format!("FROM spanner_query_plan({invalid})"))
                .is_err()
        );
    }
    assert!(service.seen.lock().unwrap().steps.is_empty());
    let read = |args: &str| {
        service
            .conn
            .query_row(&format!("FROM spanner_query_plan({args})"), [], |r| {
                Ok((
                    r.get::<_, bool>(0)?,
                    r.get::<_, Option<i64>>(1)?,
                    r.get::<_, Option<String>>(2)?,
                ))
            })
    };
    assert_eq!(read("'SELECT 1'").unwrap(), (false, None, None));
    let empty = read("'SELECT 10'").unwrap();
    assert!(empty.0 && empty.1 == Some(0) && empty.2.is_some());
    let populated = read(r#"'SELECT @p',params:='{"p":3}',rpc_attempt_timeout_ms:=5000"#).unwrap();
    assert!(populated.0 && populated.1 == Some(1));
    let json: serde_json::Value = serde_json::from_str(&populated.2.unwrap()).unwrap();
    assert_eq!(json["planNodes"][0]["displayName"], "Scan");
    service.late_error.store(true, Ordering::SeqCst);
    assert!(
        read("'SELECT 10'")
            .unwrap_err()
            .to_string()
            .contains("late stream failure")
    );
    let seen = service.seen.lock().unwrap();
    assert_eq!(seen.steps.len(), 4);
    assert!(seen.steps.iter().all(|(step, _)| *step == "plan"));
    assert_eq!(seen.steps[2].1.as_deref(), Some("5000000u"));
    assert!(
        seen.sql[2]
            .params
            .as_ref()
            .unwrap()
            .fields
            .contains_key("p")
    );
}

#[test]
fn deadlines_and_selectors_reach_planning_execution_and_fallback() {
    let service = Service::new();
    service
        .conn
        .execute_batch("SET spanner_rpc_attempt_timeout_ms=7000")
        .unwrap();
    for (mode, fail) in [("required", false), ("auto", true), ("off", false)] {
        service.fail_partition.store(fail, Ordering::SeqCst);
        for scan in [true, false] {
            let source = if scan {
                format!(
                    "spanner_scan('T',keys := [1],key_ranges := [{{'start':2,'end':4}}], dialect := 'googlesql',parallelism_mode := '{mode}')"
                )
            } else {
                format!(
                    "spanner_query('SELECT 1',parallelism_mode := '{mode}',rpc_attempt_timeout_ms := 5000)"
                )
            };
            let id: i64 = service
                .conn
                .query_row(&format!("SELECT Id FROM {source}"), [], |r| r.get(0))
                .unwrap();
            assert_eq!(id, 1);
            let seen = std::mem::take(&mut *service.seen.lock().unwrap());
            let labels: Vec<_> = seen.steps.iter().map(|(label, _)| *label).collect();
            if !scan {
                assert!(labels.contains(&"plan"), "{labels:?}");
            }
            let execution = match (scan, mode) {
                (true, "required") => "execute_read_partition",
                (false, "required") => "execute_query_partition",
                (true, _) => "serial_read",
                (false, _) => "serial_query",
            };
            assert_eq!(
                labels.iter().filter(|&&s| s == execution).count(),
                1,
                "{labels:?}"
            );
            let partition = if scan {
                "partition_read"
            } else {
                "partition_query"
            };
            assert_eq!(labels.contains(&partition), mode != "off", "{labels:?}");
            let timeout = if scan { "7000000u" } else { "5000000u" };
            for (step, deadline) in seen.steps {
                assert_eq!(deadline.as_deref(), Some(timeout), "{step}: {source}");
            }
            for selectors in seen.read_keys {
                assert!(!selectors.all);
                assert_eq!(selectors.keys[0].values, vec![text("1")]);
                use proto::key_range::{EndKeyType, StartKeyType};
                assert_eq!(selectors.ranges.len(), 1);
                assert!(
                    matches!(&selectors.ranges[0].start_key_type,Some(StartKeyType::StartClosed(k)) if k.values==[text("2")])
                );
                assert!(
                    matches!(&selectors.ranges[0].end_key_type,Some(EndKeyType::EndOpen(k)) if k.values==[text("4")])
                );
            }
        }
    }
    for arg in ["-1", "31536000001"] {
        let err = service
            .conn
            .prepare(&format!(
                "FROM spanner_query('SELECT 1',rpc_attempt_timeout_ms:={arg})"
            ))
            .err()
            .unwrap()
            .to_string();
        assert!(err.contains("must be between"), "{err}");
    }
    service
        .conn
        .query_row(
            "FROM spanner_query('SELECT 1',rpc_attempt_timeout_ms:=0)",
            [],
            |r| r.get::<_, i64>(0),
        )
        .unwrap();
    let seen = service.seen.lock().unwrap();
    assert!(
        seen.steps
            .iter()
            .all(|(_, t)| t.as_deref() != Some("7000000u"))
    );
}

#[test]
fn late_errors_preserve_failure_without_serial_replay() {
    let service = Service::new();
    service.late_error.store(true, Ordering::SeqCst);
    for source in [
        "spanner_scan('T', keys:=[1], dialect:='googlesql',parallelism_mode:='auto',rpc_attempt_timeout_ms:=5000)",
        "spanner_query('SELECT 1', parallelism_mode:='auto',rpc_attempt_timeout_ms:=5000)",
    ] {
        let error = service
            .conn
            .query_row(&format!("SELECT sum(Id)::BIGINT FROM {source}"), [], |r| {
                r.get::<_, i64>(0)
            })
            .unwrap_err();
        assert!(
            error.to_string().contains("late stream failure"),
            "{source}: {error}"
        );
        let events = std::mem::take(&mut *service.seen.lock().unwrap());
        assert!(
            events
                .steps
                .iter()
                .any(|(step, _)| step.starts_with("execute_"))
        );
        assert!(
            !events
                .steps
                .iter()
                .any(|(step, _)| step.starts_with("serial_"))
        );
    }
}

#[test]
fn proto_bundle_round_trip_on_emulator() {
    use google_cloud_auth::credentials::anonymous::Builder as Anonymous;
    use google_cloud_lro::Poller;
    use google_cloud_spanner_admin_database_v1::client::DatabaseAdmin;
    let emu = super::get_emulator();
    let path = format!("{}/databases/proto-params", emu.instance_path());
    super::test_runtime().block_on(async {
        let admin = DatabaseAdmin::builder()
            .with_endpoint(format!("http://{}", emu.admin_host()))
            .with_credentials(Anonymous::new().build())
            .build()
            .await
            .unwrap();
        // Regenerate in this directory with protoc --descriptor_set_out=selector.pb selector.proto.
        admin
            .create_database()
            .set_parent(emu.instance_path())
            .set_create_statement("CREATE DATABASE `proto-params`")
            .set_extra_statements([
                "CREATE PROTO BUNDLE (`featureprobe.Message`, `featureprobe.Status`)",
            ])
            .set_proto_descriptors(include_bytes!("selector.pb").as_slice())
            .poller()
            .until_done()
            .await
            .unwrap();
    });
    let conn = super::open_extension_connection();
    conn.execute_batch(&format!("SET spanner_database_path='{path}'; SET spanner_endpoint_mode='emulator'; SET spanner_endpoint='{}'",emu.emulator_host())).unwrap();
    let params = serde_json::json!({
        "msg":{"type":"PROTO<featureprobe.Message>","value":"CAE="},
        "status":{"type":"ENUM<featureprobe.Status>","value":-1},
        "msgs":{"type":"ARRAY<PROTO<featureprobe.Message>>","value":["CAE=",null,""]},
        "statuses":{"type":"ARRAY<ENUM<featureprobe.Status>>","value":[0,null,1]},
        "absent":{"type":"PROTO<featureprobe.Message>","value":null}
    });
    let sql = format!("SELECT msg=from_hex('0801') AND status=-1 AND absent IS NULL
        AND msgs IS NOT DISTINCT FROM [from_hex('0801'),NULL,from_hex('')]
        AND statuses IS NOT DISTINCT FROM [0,NULL,1] FROM spanner_query_raw(
        'SELECT @msg AS msg,@status AS status,@msgs AS msgs,@statuses AS statuses,@absent AS absent',params:='{params}')");
    assert!(conn.query_row(&sql, [], |r| r.get::<_, bool>(0)).unwrap());
}

#[test]
fn proto_enum_wire_values_and_type_names() {
    let service = Service::new();
    let params = serde_json::json!({
        "msg":{"type":"PROTO<example.Msg>","value":"AP8="},
        "status":{"type":"ENUM<example.Status>","value":-1},
        "messages":{"type":"ARRAY<PROTO<example.Msg>>","value":[null,""]},
        "statuses":{"type":"ARRAY<ENUM<example.Status>>","value":[0,null]},
        "absent":{"type":"PROTO<example.Msg>","value":null},
        "empty":{"type":"ARRAY<ENUM<example.Status>>","value":[]},
        "missing":{"type":"ARRAY<ENUM<example.Status>>","value":null}
    });
    let sql = format!(
        "SELECT Id FROM spanner_query_raw('SELECT @msg', params:='{params}', parallelism_mode:='required')"
    );
    assert_eq!(
        service
            .conn
            .query_row(&sql, [], |r| r.get::<_, i64>(0))
            .unwrap(),
        1
    );
    let helper =
        "SELECT Id FROM spanner_query_raw('SELECT @message, @status', params := json_object(
        'message', spanner_typed(from_hex('0801'), 'PROTO<example.Message>')::JSON,
        'status', spanner_typed(1, 'ENUM<example.Status>')::JSON)::VARCHAR)";
    service
        .conn
        .query_row(helper, [], |r| r.get::<_, i64>(0))
        .unwrap();
    let seen = service.seen.lock().unwrap();
    assert!(!seen.sql.is_empty());
    assert_eq!(seen.partition_sql.len(), 1);
    for req in seen.sql.iter().filter(|r| r.sql.contains("@message,")) {
        assert_eq!(req.param_types["message"].proto_type_fqn, "example.Message");
        assert_eq!(req.params.as_ref().unwrap().fields["message"], text("CAE="));
        assert_eq!(req.params.as_ref().unwrap().fields["status"], text("1"));
    }
    for (values, types) in seen
        .sql
        .iter()
        .filter(|r| r.sql == "SELECT @msg")
        .map(|r| (&r.params, &r.param_types))
        .chain(
            seen.partition_sql
                .iter()
                .map(|r| (&r.params, &r.param_types)),
        )
    {
        let fields = &values.as_ref().unwrap().fields;
        for (name, code, fqn, array, wire) in [
            (
                "msg",
                proto::TypeCode::Proto,
                "example.Msg",
                false,
                text("AP8="),
            ),
            (
                "status",
                proto::TypeCode::Enum,
                "example.Status",
                false,
                text("-1"),
            ),
            (
                "messages",
                proto::TypeCode::Proto,
                "example.Msg",
                true,
                list(vec![null(), text("")]),
            ),
            (
                "statuses",
                proto::TypeCode::Enum,
                "example.Status",
                true,
                list(vec![text("0"), null()]),
            ),
            (
                "absent",
                proto::TypeCode::Proto,
                "example.Msg",
                false,
                null(),
            ),
            (
                "empty",
                proto::TypeCode::Enum,
                "example.Status",
                true,
                list(vec![]),
            ),
            (
                "missing",
                proto::TypeCode::Enum,
                "example.Status",
                true,
                null(),
            ),
        ] {
            let mut ty = &types[name];
            if array {
                assert_eq!(ty.code, proto::TypeCode::Array as i32);
                ty = ty.array_element_type.as_deref().unwrap();
            }
            assert_eq!(ty.code, code as i32);
            assert_eq!(ty.proto_type_fqn, fqn);
            assert_eq!(fields[name], wire, "{name}");
        }
    }
}
