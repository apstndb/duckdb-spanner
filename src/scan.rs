use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::duck::{BindInfo, InitInfo, TableFunctionInfo, VTab};
use crate::duck::{DataChunkHandle, LogicalTypeHandle, LogicalTypeId};
use google_cloud_spanner::client::DatabaseClient;
use google_cloud_spanner::key::KeySet;
use google_cloud_spanner::model::PartitionOptions;
use google_cloud_spanner::model::request_options::Priority;
use google_cloud_spanner::read::ReadRequest;
use google_cloud_spanner::result::Row;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use google_cloud_spanner_admin_database_v1::model::DatabaseDialect;

use crate::connection::ConnectionProfile;
use crate::error::SpannerError;
use crate::schema::ColumnInfo;
use crate::{client, convert, runtime, schema, streaming, types, vector_size, vtab_safety};

pub struct ScanBindData {
    profile: ConnectionProfile,
    table: String,
    parallelism_mode: crate::bind_utils::ParallelismMode,
    use_data_boost: bool,
    max_parallelism: Option<i64>,
    index: String,
    keys: KeySet,
    timestamp_bound: Option<crate::bind_utils::TimestampBoundConfig>,
    priority: Option<Priority>,
    request_tag: Option<String>,
    stream_timeout_policy: streaming::StreamTimeoutPolicy,
    rpc_timeout: Option<std::time::Duration>,
    columns: Vec<ColumnInfo>,
}

pub struct ScanInitData {
    progress: Arc<crate::duck::ScanProgress>,
    streaming: streaming::StreamingState<Row>,
    projected_columns: Vec<usize>,
}

pub struct SpannerScanVTab;

impl VTab for SpannerScanVTab {
    type BindData = ScanBindData;
    type InitData = ScanInitData;

    fn bind(bind: &BindInfo) -> Result<Self::BindData, Box<dyn std::error::Error>> {
        vtab_safety::guard_callback("SpannerScanVTab", "bind", || {
            let table = bind.get_parameter(0).to_string();
            let profile = crate::bind_utils::resolve_connection_profile(bind)?;
            let legacy_use_parallelism =
                crate::bind_utils::get_named_bool(bind, "use_parallelism", false);
            let parallelism_mode = crate::bind_utils::resolve_parallelism_mode(
                crate::bind_utils::get_named_string(bind, "parallelism_mode").as_deref(),
                legacy_use_parallelism,
            )?;
            let use_data_boost = crate::bind_utils::get_named_bool(bind, "use_data_boost", false);
            let max_parallelism = crate::bind_utils::get_named_int64(bind, "max_parallelism");
            crate::bind_utils::validate_parallelism_options(
                parallelism_mode,
                use_data_boost,
                max_parallelism,
            )?;
            let rpc_timeout = crate::config::rpc_attempt_timeout(bind)?;
            let index = crate::bind_utils::get_named_string(bind, "index").unwrap_or_default();
            let points = bind.dynamic_parameter("keys");
            let ranges = bind.dynamic_parameter("key_ranges");
            let selected = points.is_some() || ranges.is_some();
            if selected && !index.is_empty() {
                return Err("Explicit primary keys cannot be combined with an index".into());
            }
            let timestamp_bound = crate::bind_utils::resolve_timestamp_bound(
                crate::bind_utils::get_named_int64(bind, "exact_staleness_secs"),
                crate::bind_utils::get_named_int64(bind, "max_staleness_secs"),
                crate::bind_utils::get_named_string(bind, "read_timestamp").as_deref(),
                crate::bind_utils::get_named_string(bind, "min_read_timestamp").as_deref(),
            )?;
            let priority = crate::bind_utils::get_named_string(bind, "priority")
                .map(|s| crate::bind_utils::parse_priority(&s))
                .transpose()?;
            let request_tag = crate::bind_utils::request_tag(bind)?;
            let dialect = match crate::bind_utils::get_named_string(bind, "dialect") {
                Some(s) => schema::parse_dialect(&s)?,
                None => DatabaseDialect::Unspecified,
            };
            let stream_timeout_policy = crate::config::resolve_stream_timeout_policy(bind)?;

            // Discover table schema from INFORMATION_SCHEMA
            // If dialect is specified, uses correct param syntax directly.
            // If not, auto-detects via INFORMATION_SCHEMA.DATABASE_OPTIONS.
            let schema_profile = profile.clone();
            let schema_table = table.clone();
            let (columns, key_names, dialect) = runtime::run_bounded(
                "Spanner table schema discovery",
                runtime::METADATA_DISCOVERY_TIMEOUT,
                async move {
                    let client = client::get_or_create_client(&schema_profile).await?;
                    let dialect = schema::resolve_dialect(dialect, || {
                        schema::detect_dialect(&client, &schema_profile)
                    })
                    .await?;
                    let columns = schema::discover_table_schema(
                        &client,
                        &schema_table,
                        dialect.clone(),
                        &schema_profile,
                    )
                    .await?;
                    let key_names = if selected {
                        schema::primary_key_columns(&client, &schema_table, dialect.clone()).await?
                    } else {
                        Vec::new()
                    };
                    Ok::<_, SpannerError>((columns, key_names, dialect))
                },
            )??;

            let keys = if selected {
                crate::scan_keys::build(points, ranges, &key_names, &columns)?
            } else {
                KeySet::all()
            };

            // Register output columns with DuckDB
            for (index, col) in columns.iter().enumerate() {
                vtab_safety::validate_result_name(
                    &col.name,
                    &format!("scan result column {index}"),
                )?;
                let logical_type =
                    types::spanner_type_to_logical(&col.spanner_type).map_err(|error| {
                        SpannerError::Other(format!(
                            "Invalid metadata for scan result column {:?}: {error}",
                            col.name
                        ))
                    })?;
                bind.add_result_column(&col.name, logical_type)?;
            }

            // PostgreSQL metadata names the default schema "public", while the
            // Spanner Read API addresses a default-schema table by its bare name.
            let table = if dialect == DatabaseDialect::Postgresql {
                table.strip_prefix("public.").unwrap_or(&table).to_owned()
            } else {
                table
            };
            Ok(ScanBindData {
                profile,
                table,
                parallelism_mode,
                use_data_boost,
                max_parallelism,
                index,
                keys,
                timestamp_bound,
                priority,
                request_tag,
                stream_timeout_policy,
                rpc_timeout,
                columns,
            })
        })
    }

    fn init(init: &InitInfo) -> Result<Self::InitData, Box<dyn std::error::Error>> {
        vtab_safety::guard_callback("SpannerScanVTab", "init", || {
            let bind_data = init.get_bind_data::<ScanBindData>();
            let vector_size = vector_size::runtime_vector_size(init.context)?;

            let projected_columns = init
                .get_column_indices()
                .into_iter()
                .map(|index| {
                    usize::try_from(index).map_err(|_| {
                        SpannerError::Conversion(format!(
                            "projected scan column index {index} exceeds usize range"
                        ))
                    })
                })
                .collect::<Result<Vec<_>, _>>()?;
            let expected: Arc<[ColumnInfo]> = projected_columns
                .iter()
                .map(|&idx| scan_column(&bind_data.columns, idx).cloned())
                .collect::<Result<Vec<_>, _>>()?
                .into();

            // Clone bind data fields for the spawned task ('static requirement)
            let profile = bind_data.profile.clone();
            let table = bind_data.table.clone();
            let index = bind_data.index.clone();
            let keys = bind_data.keys.clone();
            let parallelism_mode = bind_data.parallelism_mode;
            let use_data_boost = bind_data.use_data_boost;
            let max_parallelism = bind_data.max_parallelism;
            let timestamp_bound = bind_data.timestamp_bound.clone();
            let priority = bind_data.priority.clone();
            let request_tag = bind_data.request_tag.clone();
            let rpc_timeout = bind_data.rpc_timeout;
            let stream_timeout_policy = bind_data.stream_timeout_policy;

            let progress = init
                .progress
                .ok_or("missing Spanner scan progress")?
                .clone();
            let worker_progress = progress.clone();
            let streaming = streaming::StreamingState::spawn(
                vector_size,
                stream_timeout_policy,
                move |tx, cancellation| async move {
                    let rows_delivered = Arc::new(AtomicBool::new(false));
                    let client = tokio::select! {
                        _ = cancellation.cancelled() => return Ok(()),
                        client = client::get_or_create_client(&profile) => client?,
                    };

                    let col_refs: Vec<&str> = expected.iter().map(|c| c.name.as_str()).collect();

                    let read = build_read_request(
                        &table,
                        &col_refs,
                        &index,
                        keys,
                        priority,
                        request_tag,
                        rpc_timeout,
                    );
                    if parallelism_mode.uses_partitioned_api() {
                        match stream_partitioned_read(
                            &client,
                            &tx,
                            read.clone(),
                            rpc_timeout,
                            timestamp_bound.as_ref(),
                            use_data_boost,
                            max_parallelism,
                            worker_progress.clone(),
                            rows_delivered.clone(),
                            cancellation.clone(),
                            expected.clone(),
                        )
                        .await
                        {
                            Ok(()) => return Ok(()),
                            Err(e)
                                if !matches!(e, SpannerError::Conversion(_))
                                    && should_fallback_after_partition_error(
                                        parallelism_mode,
                                        rows_delivered.load(Ordering::SeqCst),
                                        &cancellation,
                                    ) =>
                            {
                                eprintln!(
                                    "[duckdb-spanner] Partitioned read failed: {e}, falling back to single read"
                                );
                            }
                            Err(e) => return Err(e),
                        }
                    }

                    worker_progress.begin(0);
                    if cancellation.is_cancelled() {
                        return Ok(());
                    }
                    stream_single_read(
                        &client,
                        &tx,
                        read,
                        timestamp_bound.as_ref(),
                        &cancellation,
                        &expected,
                    )
                    .await
                },
            )?;

            init.set_max_threads(1);

            Ok(ScanInitData {
                progress,
                streaming,
                projected_columns,
            })
        })
    }

    fn func(
        func: &TableFunctionInfo<Self>,
        output: &mut DataChunkHandle,
    ) -> Result<(), Box<dyn std::error::Error>> {
        vtab_safety::guard_callback("SpannerScanVTab", "func", || {
            let bind_data = func.get_bind_data();
            let init_data = func.get_init_data();

            let batch = match init_data.streaming.next_batch()? {
                Some(batch) => batch,
                None => {
                    output.set_len(0)?;
                    init_data.progress.finish();
                    return Ok(());
                }
            };

            // Write projected columns using the unified conversion.
            // Spanner Read API returns columns in the order we requested (projected order),
            // so spanner_col_idx = i and output_col_idx = i.
            write_projected_rows(
                output,
                &batch,
                &bind_data.columns,
                &init_data.projected_columns,
            )?;
            Ok(())
        })
    }

    fn parameters() -> Option<Vec<LogicalTypeHandle>> {
        Some(vec![
            LogicalTypeHandle::from(LogicalTypeId::Varchar), // table
        ])
    }

    // Named parameters inspired by BigQuery EXTERNAL_QUERY / CloudSpannerProperties.
    fn named_parameters() -> Option<Vec<(String, LogicalTypeHandle)>> {
        Some(vec![
            // Database identification
            ("request_tag".into(), LogicalTypeId::Varchar.into()),
            ("database_role".into(), LogicalTypeId::Varchar.into()),
            (
                "database_path".to_string(),
                LogicalTypeHandle::from(LogicalTypeId::Varchar),
            ),
            (
                "project".to_string(),
                LogicalTypeHandle::from(LogicalTypeId::Varchar),
            ),
            (
                "instance".to_string(),
                LogicalTypeHandle::from(LogicalTypeId::Varchar),
            ),
            (
                "database".to_string(),
                LogicalTypeHandle::from(LogicalTypeId::Varchar),
            ),
            (
                "endpoint".to_string(),
                LogicalTypeHandle::from(LogicalTypeId::Varchar),
            ),
            (
                "endpoint_mode".to_string(),
                LogicalTypeHandle::from(LogicalTypeId::Varchar),
            ),
            // Read options
            (
                "dialect".to_string(),
                LogicalTypeHandle::from(LogicalTypeId::Varchar),
            ),
            (
                "use_parallelism".to_string(),
                LogicalTypeHandle::from(LogicalTypeId::Boolean),
            ),
            (
                "parallelism_mode".to_string(),
                LogicalTypeHandle::from(LogicalTypeId::Varchar),
            ),
            (
                "use_data_boost".to_string(),
                LogicalTypeHandle::from(LogicalTypeId::Boolean),
            ),
            (
                "max_parallelism".to_string(),
                LogicalTypeHandle::from(LogicalTypeId::Integer),
            ),
            (
                "index".to_string(),
                LogicalTypeHandle::from(LogicalTypeId::Varchar),
            ),
            (
                "exact_staleness_secs".to_string(),
                LogicalTypeHandle::from(LogicalTypeId::Bigint),
            ),
            (
                "max_staleness_secs".to_string(),
                LogicalTypeHandle::from(LogicalTypeId::Bigint),
            ),
            (
                "read_timestamp".to_string(),
                LogicalTypeHandle::from(LogicalTypeId::Varchar),
            ),
            (
                "min_read_timestamp".to_string(),
                LogicalTypeHandle::from(LogicalTypeId::Varchar),
            ),
            ("keys".to_string(), LogicalTypeId::Any.into()),
            ("key_ranges".to_string(), LogicalTypeId::Any.into()),
            (
                "rpc_attempt_timeout_ms".to_string(),
                LogicalTypeHandle::from(LogicalTypeId::Bigint),
            ),
            (
                "priority".to_string(),
                LogicalTypeHandle::from(LogicalTypeId::Varchar),
            ),
        ])
    }

    fn reports_progress() -> bool {
        true
    }
    fn supports_pushdown() -> bool {
        true
    }
}

// ─── Partitioned Read ──────────────────────────────────────────────────────

#[allow(clippy::too_many_arguments)]
async fn stream_partitioned_read(
    client: &DatabaseClient,
    tx: &mpsc::Sender<Result<Row, SpannerError>>,
    read: ReadRequest,
    rpc_timeout: Option<std::time::Duration>,
    timestamp_bound: Option<&crate::bind_utils::TimestampBoundConfig>,
    data_boost_enabled: bool,
    max_parallelism: Option<i64>,
    progress: Arc<crate::duck::ScanProgress>,
    rows_delivered: Arc<AtomicBool>,
    cancellation: CancellationToken,
    expected: Arc<[ColumnInfo]>,
) -> Result<(), SpannerError> {
    let mut batch_tx = client.batch_read_only_transaction();
    if let Some(tb) = timestamp_bound {
        batch_tx = batch_tx.set_timestamp_bound(tb.to_timestamp_bound());
    }
    let batch_tx = tokio::select! {
        _ = cancellation.cancelled() => return Ok(()),
        batch_tx = batch_tx.build() => batch_tx?,
    };

    let partitions = tokio::select! {
        _ = cancellation.cancelled() => return Ok(()),
        partitions = batch_tx.partition_read(
            read,
            max_parallelism
                .map(|max| PartitionOptions::default().set_max_partitions(max))
                .unwrap_or_default(),
        ) => partitions?,
    };

    // Execute partitions concurrently, each with its own session from the pool.
    // Partitions embed the transaction selector, so any session can execute them
    // against the same consistent snapshot. `max_parallelism` is both the
    // partition-count hint above and a local worker cap.
    progress.begin(partitions.len());
    let permits = runtime::partition_worker_limit(partitions.len(), max_parallelism);
    let tx = tx.clone();
    let client = client.clone();
    runtime::run_bounded_partitions(
        partitions,
        permits,
        cancellation,
        move |partition, cancellation| {
            let tx = tx.clone();
            let client = client.clone();
            let progress = progress.clone();
            let rows_delivered = rows_delivered.clone();
            let expected = expected.clone();
            async move {
                let mut partition = partition.set_data_boost(data_boost_enabled);
                if let Some(timeout) = rpc_timeout {
                    partition = partition.with_attempt_timeout(timeout);
                }
                let Some(iter) =
                    runtime::await_or_cancel(&cancellation, partition.execute(&client)).await
                else {
                    return Ok(());
                };
                crate::query::forward_result(
                    iter?,
                    &tx,
                    &cancellation,
                    &expected,
                    Some(&rows_delivered),
                )
                .await?;
                progress.complete_partition();
                Ok::<(), SpannerError>(())
            }
        },
    )
    .await

    // Invariant: partition tasks must be fully terminated before this function
    // returns. Client eviction close relies on Arc uniqueness => quiescence, so a
    // task still holding a `Client` clone and `ManagedSession` must not outlive
    // the streamer. The bounded runner drains (aborts + awaits) every task on
    // error before returning; the caller reads `rows_delivered` only after we
    // return, so an aborted straggler can no longer emit a row past the fallback
    // decision. StreamingState cancellation makes the bounded runner shut down
    // and await every remaining partition task before this producer completes.
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn stream_single_read(
    client: &DatabaseClient,
    tx: &mpsc::Sender<Result<Row, SpannerError>>,
    read: ReadRequest,
    timestamp_bound: Option<&crate::bind_utils::TimestampBoundConfig>,
    cancellation: &CancellationToken,
    expected: &[ColumnInfo],
) -> Result<(), SpannerError> {
    let mut spanner_tx = client.single_use();
    if let Some(tb) = timestamp_bound {
        spanner_tx = spanner_tx.set_timestamp_bound(tb.to_timestamp_bound());
    }
    if cancellation.is_cancelled() {
        return Ok(());
    }
    let spanner_tx = spanner_tx.build();

    let Some(iter) = runtime::await_or_cancel(cancellation, spanner_tx.execute_read(read)).await
    else {
        return Ok(());
    };
    crate::query::forward_result(iter?, tx, cancellation, expected, None).await
}

fn should_fallback_after_partition_error(
    parallelism_mode: crate::bind_utils::ParallelismMode,
    rows_delivered: bool,
    cancellation: &CancellationToken,
) -> bool {
    !cancellation.is_cancelled() && parallelism_mode.allows_fallback(rows_delivered)
}

pub(crate) fn build_read_request(
    table: &str,
    column_names: &[&str],
    index: &str,
    keys: KeySet,
    priority: Option<Priority>,
    request_tag: Option<String>,
    rpc_timeout: Option<std::time::Duration>,
) -> ReadRequest {
    let columns = column_names.iter().copied();
    let builder = ReadRequest::builder(table, columns);
    let mut builder = if index.is_empty() {
        builder.with_keys(keys)
    } else {
        builder.with_index(index, keys)
    };
    if let Some(tag) = request_tag {
        builder = builder.set_request_tag(tag);
    }
    if let Some(priority) = priority {
        builder = builder.set_priority(priority);
    }
    if let Some(timeout) = rpc_timeout {
        builder = builder.with_attempt_timeout(timeout);
    }
    builder.build()
}

// ─── Projected Row Writing ──────────────────────────────────────────────────

fn scan_column(columns: &[ColumnInfo], idx: usize) -> Result<&ColumnInfo, SpannerError> {
    columns.get(idx).ok_or_else(|| {
        SpannerError::Conversion(format!(
            "projected scan column index {idx} exceeds result schema with {} columns",
            columns.len()
        ))
    })
}

/// Write rows to output for projected columns using the unified conversion path.
///
/// Spanner Read API returns columns in the order we requested (matching projected_columns order).
/// DuckDB output vectors are indexed by the projected column index.
pub(crate) fn write_projected_rows<R: convert::ConversionRow>(
    output: &mut DataChunkHandle,
    rows: &[R],
    all_columns: &[ColumnInfo],
    projected_columns: &[usize],
) -> Result<(), SpannerError> {
    // projected_columns[i] = original column index in bind_data.columns
    // Spanner row column index = i (columns requested in projected order)
    // DuckDB output vector index = i (output only contains projected columns)
    for (i, &orig_col_idx) in projected_columns.iter().enumerate() {
        let col_info = scan_column(all_columns, orig_col_idx)?;
        convert::preflight_column_from_rows(rows, i, &col_info.spanner_type, &col_info.name)?;
    }

    if rows.is_empty() {
        output.set_len(0)?;
        return Ok(());
    }

    for (i, &orig_col_idx) in projected_columns.iter().enumerate() {
        let col_info = scan_column(all_columns, orig_col_idx)?;
        convert::write_preflighted_column_from_rows(
            output,
            i,
            rows,
            i,
            &col_info.spanner_type,
            &col_info.name,
        )?;
    }

    output.set_len(rows.len())?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use google_cloud_spanner::model;
    use google_cloud_spanner::types::{Type, TypeCode};
    use google_cloud_spanner::value::{ToValue, Value as SpannerValue};

    struct TestRow(Vec<SpannerValue>);

    impl convert::ConversionRow for TestRow {
        fn conversion_values(&self) -> &[SpannerValue] {
            &self.0
        }
    }

    fn scalar_type(code: TypeCode) -> Type {
        model::Type::new()
            .set_code(model::TypeCode::from(i32::from(code)))
            .into()
    }

    fn array_type(element_type: Type) -> Type {
        let element_type: model::Type = element_type.into();
        model::Type::new()
            .set_code(model::TypeCode::Array)
            .set_array_element_type(element_type)
            .into()
    }

    #[test]
    fn cancellation_prevents_auto_read_fallback() {
        let cancellation = CancellationToken::new();
        assert!(should_fallback_after_partition_error(
            crate::bind_utils::ParallelismMode::Auto,
            false,
            &cancellation,
        ));

        cancellation.cancel();
        assert!(!should_fallback_after_partition_error(
            crate::bind_utils::ParallelismMode::Auto,
            false,
            &cancellation,
        ));
    }

    #[test]
    fn projected_columns_preflight_before_mutating_any_vector() {
        let columns = vec![
            ColumnInfo {
                name: "ids".to_string(),
                spanner_type: array_type(scalar_type(TypeCode::Int64)),
                is_generated: false,
            },
            ColumnInfo {
                name: "flags".to_string(),
                spanner_type: array_type(scalar_type(TypeCode::Bool)),
                is_generated: false,
            },
        ];
        let rows = vec![TestRow(vec![
            vec!["1"].to_value(),
            vec!["not-a-bool"].to_value(),
        ])];
        let context = crate::test_support::connection();
        let mut output = DataChunkHandle::new(
            &context,
            &[
                LogicalTypeHandle::list(&LogicalTypeId::Bigint.into()),
                LogicalTypeHandle::list(&LogicalTypeId::Boolean.into()),
            ],
        );
        output.set_len(1).unwrap();
        let first = duckdb_neo::value::ValueInput::List {
            child_type: &LogicalTypeHandle::from(LogicalTypeId::Bigint)
                .build(&context)
                .unwrap(),
            children: &[duckdb_neo::ToValue::value(&9_i64, &context).unwrap()],
        };
        output
            .write(
                0,
                0,
                duckdb_neo::connection::FFILink::create_value(&context, first).unwrap(),
            )
            .unwrap();
        let second = duckdb_neo::value::ValueInput::List {
            child_type: &LogicalTypeHandle::from(LogicalTypeId::Boolean)
                .build(&context)
                .unwrap(),
            children: &[
                duckdb_neo::ToValue::value(&true, &context).unwrap(),
                duckdb_neo::ToValue::value(&false, &context).unwrap(),
            ],
        };
        output
            .write(
                1,
                0,
                duckdb_neo::connection::FFILink::create_value(&context, second).unwrap(),
            )
            .unwrap();
        let before = [
            output.value_at(0, 0).unwrap().dbg_string().unwrap(),
            output.value_at(1, 0).unwrap().dbg_string().unwrap(),
        ];
        let result = write_projected_rows(&mut output, &rows, &columns, &[0, 1]);
        match result {
            Err(SpannerError::Conversion(message)) => {
                assert!(message.contains("BOOL"), "message: {message}");
                assert!(message.contains("String"), "message: {message}");
                assert!(message.contains("column 'flags'"), "message: {message}");
            }
            other => panic!("expected Conversion error, got {other:?}"),
        }

        assert_eq!(
            output.len().unwrap(),
            1,
            "failed projection changed chunk length"
        );
        for (column, expected) in before.iter().enumerate() {
            assert_eq!(
                &output.value_at(column, 0).unwrap().dbg_string().unwrap(),
                expected,
                "column {column} was overwritten"
            );
        }
    }
}
