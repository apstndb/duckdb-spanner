//! Experimental GoogleSQL table access with deliberately narrow v2 predicate pushdown.
//!
//! Accepting a filter removes DuckDB's residual check. Only exact INT64 comparisons and bounded IN
//! predicates are accepted; there is never an unfiltered retry after acceptance.
use std::{collections::BTreeMap, sync::Mutex};

use duckdb_neo::{
    DuckDBType, connection::Context, expression::ExpressionType, table_function::PushdownData,
};
use google_cloud_spanner::{model::request_options::Priority, result::Row, statement::Statement};
use google_cloud_spanner_admin_database_v1::model::DatabaseDialect;

use crate::{
    bind_utils::{self, TimestampBoundConfig},
    client,
    connection::ConnectionProfile,
    duck::{
        BindInfo, CallbackResult, DataChunkHandle, InitInfo, LogicalTypeHandle, LogicalTypeId,
        TableFunctionInfo, VTab,
    },
    error::SpannerError,
    query, runtime,
    schema::{self, ColumnInfo},
    streaming, types, vector_size,
};

// Bound optimizer work and remote statement size. Extra predicates stay local.
const MAX_FILTER_COLUMNS: usize = 64;
// At most 768 parameters, even when every column receives an IN list.
const MAX_VALUES: usize = 12;
// Keep the original comparison instead of converting a strict bound with
// +/- 1. Both INT64 extrema are valid parameter values.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Edge {
    value: i64,
    inclusive: bool,
}

#[derive(Debug, Clone, PartialEq)]
enum Predicate {
    Range {
        lower: Option<Edge>,
        upper: Option<Edge>,
    },
    OneOf(Vec<i64>),
}
impl Predicate {
    fn lower(value: i64, inclusive: bool) -> Self {
        Self::Range {
            lower: Some(Edge { value, inclusive }),
            upper: None,
        }
    }
    fn upper(value: i64, inclusive: bool) -> Self {
        Self::Range {
            lower: None,
            upper: Some(Edge { value, inclusive }),
        }
    }
}

type Filters = BTreeMap<usize, Predicate>;

pub struct TableSqlBindData {
    profile: ConnectionProfile,
    table: String,
    columns: Vec<ColumnInfo>,
    timestamp_bound: Option<TimestampBoundConfig>,
    priority: Option<Priority>,
    request_tag: Option<String>,
    rpc_timeout: Option<std::time::Duration>,
    stream_timeout_policy: streaming::StreamTimeoutPolicy,
    filter_pushdown: bool,
    // Bind data belongs to one bound scan, never the shared client/schema cache.
    // No borrowed expressions, contexts or native handles escape the callback.
    filters: Mutex<Filters>,
}

pub struct TableSqlInitData {
    streaming: streaming::StreamingState<Row>,
    projected_columns: Vec<usize>,
}

pub struct SpannerTableSqlVTab;

/// Raw names (not SQL snippets): `table` or `schema.table`, as in schema discovery.
fn quote_table(table: &str) -> CallbackResult<String> {
    let parts: Vec<_> = table.split('.').collect();
    if parts.is_empty() || parts.len() > 2 || parts.iter().any(|p| p.is_empty() || p.contains('\0'))
    {
        return Err("spanner_table_sql requires a nonempty table or schema.table name".into());
    }
    Ok(parts
        .into_iter()
        .map(quote_identifier)
        .collect::<Vec<_>>()
        .join("."))
}

fn quote_identifier(name: &str) -> String {
    // GoogleSQL quoted identifiers use string-literal escapes, not SQL's
    // doubled delimiters. See the experimental source limits in README.md and
    // https://docs.cloud.google.com/spanner/docs/reference/standard-sql/lexical.
    let mut quoted = String::from("`");
    for c in name.chars() {
        match c {
            '\\' => quoted.push_str("\\\\"),
            '`' => quoted.push_str("\\`"),
            c if c.is_ascii_control() => quoted.push_str(&format!("\\x{:02x}", c as u32)),
            c => quoted.push(c),
        }
    }
    quoted.push('`');
    quoted
}

fn insert_filter(filters: &mut Filters, column: usize, new: Predicate) -> bool {
    // Never overwrite a previously accepted constraint with a weaker one.
    // Additional predicates that cannot be merged safely remain in DuckDB.
    if let Some(old) = filters.get_mut(&column) {
        if let (
            Predicate::Range { lower, upper },
            Predicate::Range {
                lower: lo,
                upper: hi,
            },
        ) = (&mut *old, &new)
        {
            // For tied values the open endpoint is always stricter. A
            // contradictory range remains two predicates joined with AND.
            *lower = [*lower, *lo]
                .into_iter()
                .flatten()
                .max_by_key(|edge| (edge.value, !edge.inclusive));
            *upper = [*upper, *hi]
                .into_iter()
                .flatten()
                .min_by_key(|edge| (edge.value, edge.inclusive));
            return true;
        }
        return *old == new;
    }
    if filters.len() >= MAX_FILTER_COLUMNS {
        return false;
    }
    filters.insert(column, new);
    true
}

fn build_statement(
    table: &str,
    columns: &[ColumnInfo],
    filters: &Filters,
    priority: Option<Priority>,
    request_tag: Option<&str>,
    rpc_timeout: Option<std::time::Duration>,
) -> CallbackResult<Statement> {
    if columns.is_empty() {
        return Err("spanner_table_sql requires a nonempty result schema".into());
    }
    let mut sql = format!(
        "SELECT {} FROM {}",
        columns
            .iter()
            .map(|c| quote_identifier(&c.name))
            .collect::<Vec<_>>()
            .join(", "),
        quote_table(table)?
    );
    let mut params = Vec::new();
    for (i, (&column, predicate)) in filters.iter().enumerate() {
        let col = columns
            .get(column)
            .ok_or("pushdown column exceeds bound schema")?;
        if col.spanner_type != google_cloud_spanner::types::int64() {
            return Err("pushdown column must have exact GoogleSQL INT64 metadata".into());
        }
        sql.push_str(if i == 0 { " WHERE " } else { " AND " });
        sql.push_str(&quote_identifier(&col.name));
        let mut param = |n| {
            let name = format!("__duckdb_spanner_filter_{}", params.len());
            let placeholder = format!("@{name}");
            params.push((name, n));
            placeholder
        };
        match predicate {
            Predicate::Range { lower, upper } => {
                if let Some(edge) = lower {
                    let op = if edge.inclusive { ">=" } else { ">" };
                    sql.push_str(&format!(" {op} {}", param(edge.value)));
                    if upper.is_some() {
                        sql.push_str(" AND ");
                        sql.push_str(&quote_identifier(&col.name));
                    }
                }
                if let Some(edge) = upper {
                    let op = if edge.inclusive { "<=" } else { "<" };
                    sql.push_str(&format!(" {op} {}", param(edge.value)));
                } else if lower.is_none() {
                    return Err("empty range filter".into());
                }
            }
            Predicate::OneOf(values) if values.len() == 1 => {
                sql.push_str(&format!(" = {}", param(values[0])))
            }
            Predicate::OneOf(values) if (2..=MAX_VALUES).contains(&values.len()) => {
                sql.push_str(" IN (");
                sql.push_str(
                    &values
                        .iter()
                        .copied()
                        .map(param)
                        .collect::<Vec<_>>()
                        .join(", "),
                );
                sql.push(')');
            }
            _ => return Err("invalid filter size".into()),
        }
    }
    let mut builder = Statement::builder(sql);
    if let Some(timeout) = rpc_timeout {
        builder = builder.with_attempt_timeout(timeout);
    }
    if let Some(tag) = request_tag {
        builder = builder.set_request_tag(tag);
    }
    if let Some(priority) = priority {
        builder = builder.set_priority(priority);
    }
    for (name, threshold) in params {
        builder = builder.add_typed_param(name, threshold, google_cloud_spanner::types::int64());
    }
    Ok(builder.build())
}

impl VTab for SpannerTableSqlVTab {
    type BindData = TableSqlBindData;
    type InitData = TableSqlInitData;

    fn bind(bind: &BindInfo) -> CallbackResult<Self::BindData> {
        let arg = bind.get_parameter(0);
        if arg.is_null() {
            return Err("spanner_table_sql table name must not be NULL".into());
        }
        let table = arg.to_string();
        quote_table(&table)?;
        let profile = bind_utils::resolve_connection_profile(bind)?;
        let dialect = bind_utils::get_named_string(bind, "dialect")
            .map(|d| schema::parse_dialect(&d))
            .transpose()?
            .unwrap_or(DatabaseDialect::Unspecified);
        if dialect == DatabaseDialect::Postgresql {
            return Err("spanner_table_sql currently supports only GoogleSQL".into());
        }
        let timestamp_bound = bind_utils::resolve_timestamp_bound(
            bind_utils::get_named_int64(bind, "exact_staleness_secs"),
            bind_utils::get_named_int64(bind, "max_staleness_secs"),
            bind_utils::get_named_string(bind, "read_timestamp").as_deref(),
            bind_utils::get_named_string(bind, "min_read_timestamp").as_deref(),
        )?;
        let priority = bind_utils::get_named_string(bind, "priority")
            .map(|p| bind_utils::parse_priority(&p))
            .transpose()?;
        let stream_timeout_policy = crate::config::resolve_stream_timeout_policy(bind)?;
        let request_tag = bind_utils::request_tag(bind)?;
        let rpc_timeout = crate::config::rpc_attempt_timeout(bind)?;
        let schema_profile = profile.clone();
        let schema_table = table.clone();
        let columns = runtime::run_bounded(
            "Spanner SQL table schema discovery",
            runtime::METADATA_DISCOVERY_TIMEOUT,
            async move {
                let client = client::get_or_create_client(&schema_profile).await?;
                let dialect = schema::resolve_dialect(dialect, || {
                    schema::detect_dialect(&client, &schema_profile)
                })
                .await?;
                if dialect != DatabaseDialect::GoogleStandardSql {
                    return Err(SpannerError::Other(
                        "spanner_table_sql currently supports only GoogleSQL".into(),
                    ));
                }
                schema::discover_table_schema(&client, &schema_table, dialect, &schema_profile)
                    .await
            },
        )??;
        for (i, col) in columns.iter().enumerate() {
            crate::vtab_safety::validate_result_name(&col.name, &format!("SQL table column {i}"))?;
            bind.add_result_column(
                &col.name,
                types::spanner_type_to_logical(&col.spanner_type)?,
            )?;
        }
        Ok(TableSqlBindData {
            profile,
            table,
            columns,
            timestamp_bound,
            priority,
            request_tag,
            rpc_timeout,
            stream_timeout_policy,
            filter_pushdown: bind_utils::get_named_bool(bind, "filter_pushdown", true),
            filters: Mutex::new(Filters::new()),
        })
    }

    fn pushdown_filter(
        bind: &Self::BindData,
        context: &Context,
        data: PushdownData<'_>,
    ) -> CallbackResult<()> {
        if !bind.filter_pushdown {
            return Ok(());
        }
        let bigint = i64::logical_type(context)?;
        let mut filters = bind
            .filters
            .lock()
            .map_err(|_| "SQL table filter state poisoned")?;
        'predicates: for i in 0..data.filter_count()? {
            let f = data.filter(i)?;
            let kind = f.expression_type()?;
            let count = f.child_count()?;
            match kind {
                ExpressionType::CompareBetween if count == 3 => {}
                ExpressionType::CompareGreaterThan
                | ExpressionType::CompareGreaterThanOrEqualTo
                | ExpressionType::CompareLessThan
                | ExpressionType::CompareLessThanOrEqualTo
                | ExpressionType::CompareEqual
                    if count == 2 => {}
                ExpressionType::CompareIn if (2..=MAX_VALUES + 1).contains(&count) => {}
                _ => continue,
            }
            let left = f.child(0)?;
            if left.expression_type()? != ExpressionType::BoundColumnRef
                || left.return_type()? != bigint
            {
                continue;
            }
            let position = left.reference_index()?;
            if position >= data.count()? {
                return Err("pushdown reference exceeds column mapping".into());
            }
            let column = data.get_column_index(position)?;
            let col = bind
                .columns
                .get(column)
                .ok_or("pushdown column exceeds bound schema")?;
            if col.spanner_type != google_cloud_spanner::types::int64() {
                continue;
            }
            let mut values = Vec::with_capacity(count - 1);
            for j in 1..count {
                let value = f.child(j)?;
                if value.expression_type()? != ExpressionType::ValueConstant
                    || value.return_type()? != bigint
                {
                    continue 'predicates;
                }
                let Some(n) = value.get_constant_value()?.get::<i64>()? else {
                    continue 'predicates;
                };
                values.push(n);
            }
            let predicate = match kind {
                ExpressionType::CompareBetween => {
                    // DuckDB also folds open and half-open ranges into BETWEEN.
                    // The v2 API exposes both constants but not the inclusivity
                    // flags. Send a superset and KEEP the exact DuckDB filter.
                    // Never call accept_pushdown for this expression.
                    let range = Predicate::Range {
                        lower: Some(Edge {
                            value: values[0],
                            inclusive: true,
                        }),
                        upper: Some(Edge {
                            value: values[1],
                            inclusive: true,
                        }),
                    };
                    insert_filter(&mut filters, column, range);
                    continue;
                }
                ExpressionType::CompareGreaterThan => Predicate::lower(values[0], false),
                ExpressionType::CompareGreaterThanOrEqualTo => Predicate::lower(values[0], true),
                ExpressionType::CompareLessThan => Predicate::upper(values[0], false),
                ExpressionType::CompareLessThanOrEqualTo => Predicate::upper(values[0], true),
                ExpressionType::CompareEqual | ExpressionType::CompareIn => {
                    values.sort_unstable();
                    values.dedup();
                    Predicate::OneOf(values)
                }
                _ => continue,
            };
            if insert_filter(&mut filters, column, predicate) {
                data.accept_pushdown(i)?;
            }
        }
        Ok(())
    }

    fn init(init: &InitInfo) -> CallbackResult<Self::InitData> {
        let bind = init.get_bind_data::<TableSqlBindData>();
        let filters = bind
            .filters
            .lock()
            .map_err(|_| "SQL table filter state poisoned")?
            .clone();
        let stmt = build_statement(
            &bind.table,
            &bind.columns,
            &filters,
            bind.priority.clone(),
            bind.request_tag.as_deref(),
            bind.rpc_timeout,
        )?;
        let profile = bind.profile.clone();
        let timestamp_bound = bind.timestamp_bound.clone();
        let expected_schema = bind.columns.clone();
        let streaming = streaming::StreamingState::spawn(
            vector_size::runtime_vector_size(init.context)?,
            bind.stream_timeout_policy,
            move |tx, cancellation| async move {
                let client = tokio::select! { _ = cancellation.cancelled() => return Ok(()), client = client::get_or_create_client(&profile) => client?, };
                query::stream_single_query_with_schema(
                    &client,
                    &tx,
                    stmt,
                    timestamp_bound.as_ref(),
                    &cancellation,
                    &expected_schema,
                )
                .await
            },
        )?;
        init.set_max_threads(1);
        Ok(TableSqlInitData {
            streaming,
            projected_columns: init
                .get_column_indices()
                .into_iter()
                .map(|i| i as usize)
                .collect(),
        })
    }

    fn func(info: &TableFunctionInfo<Self>, output: &mut DataChunkHandle) -> CallbackResult<()> {
        let bind = info.get_bind_data();
        let init = info.get_init_data();
        match init.streaming.next_batch()? {
            Some(rows) => {
                query::write_projected_rows(output, &rows, &bind.columns, &init.projected_columns)?
            }
            None => output.set_len(0)?,
        }
        Ok(())
    }

    fn parameters() -> Option<Vec<LogicalTypeHandle>> {
        Some(vec![LogicalTypeId::Varchar.into()])
    }
    fn named_parameters() -> Option<Vec<(String, LogicalTypeHandle)>> {
        let mut params: Vec<_> = [
            "database_path",
            "project",
            "instance",
            "database",
            "endpoint",
            "endpoint_mode",
            "database_role",
            "request_tag",
            "dialect",
            "read_timestamp",
            "min_read_timestamp",
            "priority",
        ]
        .into_iter()
        .map(|s| (s.to_string(), LogicalTypeId::Varchar.into()))
        .collect();
        params.extend(
            [
                "exact_staleness_secs",
                "max_staleness_secs",
                "rpc_attempt_timeout_ms",
            ]
            .into_iter()
            .map(|s| (s.to_string(), LogicalTypeId::Bigint.into())),
        );
        params.push(("filter_pushdown".into(), LogicalTypeId::Boolean.into()));
        Some(params)
    }
    fn supports_pushdown() -> bool {
        true
    }
    fn supports_filter_pushdown() -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use Predicate::OneOf;
    fn greater(n: i64) -> Predicate {
        Predicate::lower(n, false)
    }
    fn columns() -> Vec<ColumnInfo> {
        [
            ("Id", google_cloud_spanner::types::int64()),
            ("select`\\\n", google_cloud_spanner::types::int64()),
            ("Text", google_cloud_spanner::types::string()),
        ]
        .into_iter()
        .map(|(name, spanner_type)| ColumnInfo {
            name: name.into(),
            spanner_type,
            is_generated: false,
        })
        .collect()
    }
    #[test]
    fn identifiers_are_quoted_as_data() {
        for (input, expected) in [
            ("select", "`select`"),
            ("a`b", "`a\\`b`"),
            ("a\\b", "`a\\\\b`"),
            ("a\n\t\r", "`a\\x0a\\x09\\x0d`"),
            ("日本語 a;--", "`日本語 a;--`"),
        ] {
            assert_eq!(quote_identifier(input), expected);
        }
        assert_eq!(quote_table("schema.select").unwrap(), "`schema`.`select`");
        assert_eq!(
            quote_table("x` WHERE TRUE --").unwrap(),
            "`x\\` WHERE TRUE --`"
        );
        for bad in ["", ".a", "a.", "a..b", "a.b.c", "a\0b"] {
            assert!(quote_table(bad).is_err(), "{bad:?}");
        }
    }
    #[test]
    fn membership_is_bounded_and_does_not_replace_an_accepted_constraint() {
        let mut filters = Filters::new();
        assert!(insert_filter(&mut filters, 1, OneOf(vec![-1, 3])));
        assert!(!insert_filter(&mut filters, 1, greater(1)));
        assert!(!insert_filter(&mut filters, 1, OneOf(vec![3])));
        assert!(insert_filter(&mut filters, 0, OneOf(vec![42])));
        let stmt = build_statement("T", &columns(), &filters, None, None, None).unwrap();
        assert!(stmt.sql().contains(" = @__duckdb_spanner_filter_0 AND "));
        assert!(
            stmt.sql()
                .ends_with(" IN (@__duckdb_spanner_filter_1, @__duckdb_spanner_filter_2)")
        );
        for bad in [vec![], vec![1; MAX_VALUES + 1]] {
            filters.insert(1, OneOf(bad));
            assert!(build_statement("T", &columns(), &filters, None, None, None).is_err());
        }
    }
    #[test]
    fn intersect_ranges_without_replacing_accepted_edges() {
        let mut predicates = [
            Predicate::lower(i64::MIN, true),
            Predicate::lower(-1, false),
            Predicate::lower(-1, true),
            Predicate::upper(4, true),
            Predicate::upper(4, false),
            Predicate::upper(i64::MAX, false),
        ];
        for _ in 0..predicates.len() {
            let mut filters = Filters::new();
            for p in &predicates {
                assert!(insert_filter(&mut filters, 0, p.clone()));
            }
            assert_eq!(
                filters[&0],
                Predicate::Range {
                    lower: Some(Edge {
                        value: -1,
                        inclusive: false
                    }),
                    upper: Some(Edge {
                        value: 4,
                        inclusive: false
                    }),
                }
            );
            assert!(!insert_filter(&mut filters, 0, OneOf(vec![0, 5])));
            assert!(insert_filter(
                &mut filters,
                0,
                Predicate::lower(i64::MAX, false)
            ));
            assert!(insert_filter(
                &mut filters,
                0,
                Predicate::upper(i64::MIN, true)
            ));
            let stmt = build_statement("T", &columns(), &filters, None, None, None).unwrap();
            assert!(stmt.sql().ends_with(
                "WHERE `Id` > @__duckdb_spanner_filter_0 AND `Id` <= @__duckdb_spanner_filter_1"
            ));
            predicates.rotate_left(1);
        }
    }

    #[test]
    fn thresholds_are_idempotent_and_bounded_without_dropping_constraints() {
        let mut filters = Filters::new();
        for n in [0, -3, 7, 7, i64::MIN, 3, i64::MAX] {
            assert!(insert_filter(&mut filters, 0, greater(n)));
        }
        assert_eq!(filters[&0], greater(i64::MAX));
        for i in 1..MAX_FILTER_COLUMNS {
            assert!(insert_filter(&mut filters, i, greater(0)));
        }
        assert!(!insert_filter(&mut filters, MAX_FILTER_COLUMNS, greater(1)));
        assert!(insert_filter(&mut filters, 1, greater(99)));
        assert_eq!(filters.len(), MAX_FILTER_COLUMNS);
        assert_eq!(filters[&1], greater(99));
    }
    #[test]
    fn remote_sql_uses_explicit_columns_and_parameters_at_both_int64_boundaries() {
        let cols = columns();
        for n in [i64::MIN, -1, 0, 1, i64::MAX] {
            let stmt = build_statement(
                "schema.select",
                &cols,
                &Filters::from([(0, greater(n)), (1, greater(n))]),
                Some(Priority::Low),
                Some("tag"),
                None,
            )
            .unwrap();
            assert_eq!(
                stmt.sql(),
                "SELECT `Id`, `select\\`\\\\\\x0a`, `Text` FROM `schema`.`select` WHERE `Id` > @__duckdb_spanner_filter_0 AND `select\\`\\\\\\x0a` > @__duckdb_spanner_filter_1"
            );
            // Values and explicit INT64 wire types are independently checked by
            // recording gRPC integration tests, not this SQL construction test.
        }
        assert!(
            !build_statement("T", &cols, &Filters::new(), None, None, None)
                .unwrap()
                .sql()
                .contains(" WHERE ")
        );
        assert!(
            build_statement(
                "T",
                &cols,
                &Filters::from([(3, greater(0))]),
                None,
                None,
                None
            )
            .is_err()
        );
        assert!(
            build_statement(
                "T",
                &cols,
                &Filters::from([(2, greater(0))]),
                None,
                None,
                None
            )
            .is_err()
        );
        assert!(build_statement("T", &[], &Filters::new(), None, None, None).is_err());
    }
}
