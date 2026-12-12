use std::sync::atomic::{AtomicUsize, Ordering};

use crate::duck::{BindInfo, InitInfo, TableFunctionInfo, VTab};
use crate::duck::{DataChunkHandle, LogicalTypeHandle, LogicalTypeId};
use google_cloud_spanner::client::DatabaseClient;
use google_cloud_spanner::statement::Statement;
use google_cloud_spanner_admin_database_v1::model::DatabaseDialect;

use crate::error::SpannerError;
use crate::{client, runtime, schema, vtab_safety};

#[derive(Clone)]
struct TableRow {
    table_schema: String,
    table_name: String,
    table_type: String,
    parent_table_name: Option<String>,
}

struct TableFilters {
    table_type: String,
    schema: Option<String>,
    table_name: Option<String>,
}

pub struct TablesBindData {
    rows: Vec<TableRow>,
}

pub struct TablesInitData {
    offset: AtomicUsize,
}

pub struct SpannerTablesVTab;

impl VTab for SpannerTablesVTab {
    type BindData = TablesBindData;
    type InitData = TablesInitData;

    fn bind(bind: &BindInfo) -> Result<Self::BindData, Box<dyn std::error::Error>> {
        vtab_safety::guard_callback("SpannerTablesVTab", "bind", || {
            bind.add_result_column(
                "table_schema",
                LogicalTypeHandle::from(LogicalTypeId::Varchar),
            )?;
            bind.add_result_column(
                "table_name",
                LogicalTypeHandle::from(LogicalTypeId::Varchar),
            )?;
            bind.add_result_column(
                "table_type",
                LogicalTypeHandle::from(LogicalTypeId::Varchar),
            )?;
            bind.add_result_column(
                "parent_table_name",
                LogicalTypeHandle::from(LogicalTypeId::Varchar),
            )?;

            let profile = crate::bind_utils::resolve_connection_profile(bind)?;
            let dialect = crate::bind_utils::get_named_string(bind, "dialect")
                .map(|value| schema::parse_dialect(&value))
                .transpose()?
                .unwrap_or(DatabaseDialect::Unspecified);
            let request_tag = crate::bind_utils::request_tag(bind)?;
            let filters = TableFilters {
                // Preserve the original zero-argument behavior; callers opt into
                // views (or other INFORMATION_SCHEMA table types) explicitly.
                table_type: crate::bind_utils::get_named_string(bind, "table_type")
                    .map(|value| value.to_ascii_uppercase())
                    .unwrap_or_else(|| "BASE TABLE".to_string()),
                schema: crate::bind_utils::get_named_string(bind, "schema"),
                table_name: crate::bind_utils::get_named_string(bind, "table_name"),
            };

            let rows = runtime::run_bounded(
                "Spanner table discovery",
                runtime::METADATA_DISCOVERY_TIMEOUT,
                async move {
                    let client = client::get_or_create_client(&profile).await?;
                    list_tables(&client, &profile, dialect, &filters, request_tag.as_deref()).await
                },
            )??;

            bind.set_cardinality(rows.len() as u64, true)?;
            Ok(TablesBindData { rows })
        })
    }

    fn init(_: &InitInfo) -> Result<Self::InitData, Box<dyn std::error::Error>> {
        vtab_safety::guard_callback("SpannerTablesVTab", "init", || {
            Ok(TablesInitData {
                offset: AtomicUsize::new(0),
            })
        })
    }

    fn func(
        func: &TableFunctionInfo<Self>,
        output: &mut DataChunkHandle,
    ) -> Result<(), Box<dyn std::error::Error>> {
        vtab_safety::guard_callback("SpannerTablesVTab", "func", || {
            let bind_data = func.get_bind_data();
            let init_data = func.get_init_data();

            let offset = init_data.offset.load(Ordering::Relaxed);
            if offset >= bind_data.rows.len() {
                output.set_len(0)?;
                return Ok(());
            }

            let capacity = output.capacity()?;
            let end = (offset + capacity).min(bind_data.rows.len());
            let count = end - offset;

            output.set_len(count)?;
            for (out_idx, row) in bind_data.rows[offset..end].iter().enumerate() {
                output.set(0, out_idx, row.table_schema.as_str())?;
                output.set(1, out_idx, row.table_name.as_str())?;
                output.set(2, out_idx, row.table_type.as_str())?;
                output.set(3, out_idx, row.parent_table_name.as_deref())?;
            }

            init_data.offset.store(end, Ordering::Relaxed);
            output.set_len(count)?;
            Ok(())
        })
    }

    fn named_parameters() -> Option<Vec<(String, LogicalTypeHandle)>> {
        Some(vec![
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
            (
                "dialect".to_string(),
                LogicalTypeHandle::from(LogicalTypeId::Varchar),
            ),
            (
                "table_type".to_string(),
                LogicalTypeHandle::from(LogicalTypeId::Varchar),
            ),
            (
                "schema".to_string(),
                LogicalTypeHandle::from(LogicalTypeId::Varchar),
            ),
            (
                "table_name".to_string(),
                LogicalTypeHandle::from(LogicalTypeId::Varchar),
            ),
        ])
    }
}

async fn list_tables(
    client: &DatabaseClient,
    profile: &crate::connection::ConnectionProfile,
    dialect: DatabaseDialect,
    filters: &TableFilters,
    request_tag: Option<&str>,
) -> Result<Vec<TableRow>, SpannerError> {
    let tx = client.single_use().build();
    let dialect =
        schema::resolve_dialect(dialect, || schema::detect_dialect(client, profile)).await?;
    let stmt = build_tables_query(dialect, filters, request_tag);
    let mut iter = tx.execute_query(stmt).await?;

    let mut rows = Vec::new();
    while let Some(row) = iter.next().await.transpose()? {
        rows.push(TableRow {
            table_schema: row.get(0)?,
            table_name: row.get(1)?,
            table_type: row.get(2)?,
            parent_table_name: row.get(3)?,
        });
    }
    Ok(rows)
}

/// Build the metadata query with dialect-specific parameter syntax.
///
/// PostgreSQL-dialect Spanner requires numbered placeholders and parameter names
/// (`p1`, `p2`, ...), whereas GoogleSQL uses named `@parameter` placeholders.
/// Every supplied filter stays in the Spanner query so metadata is filtered
/// server-side before rows are materialized in DuckDB.
fn build_tables_query(
    dialect: DatabaseDialect,
    filters: &TableFilters,
    request_tag: Option<&str>,
) -> Statement {
    let mut predicates = Vec::new();
    let mut builder;

    match dialect {
        DatabaseDialect::Postgresql => {
            predicates.push("TABLE_TYPE = $1".to_string());
            if filters.schema.is_some() {
                predicates.push(format!("TABLE_SCHEMA = ${}", predicates.len() + 1));
            }
            if filters.table_name.is_some() {
                predicates.push(format!("TABLE_NAME = ${}", predicates.len() + 1));
            }

            builder = Statement::builder(format!(
                "SELECT TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE, PARENT_TABLE_NAME \
                 FROM INFORMATION_SCHEMA.TABLES \
                 WHERE {} \
                 ORDER BY TABLE_SCHEMA, TABLE_NAME",
                predicates.join(" AND ")
            ))
            .add_param("p1", &filters.table_type);

            let mut parameter_index = 2;
            if let Some(schema) = &filters.schema {
                builder = builder.add_param(format!("p{parameter_index}"), schema);
                parameter_index += 1;
            }
            if let Some(table_name) = &filters.table_name {
                builder = builder.add_param(format!("p{parameter_index}"), table_name);
            }
        }
        _ => {
            predicates.push("TABLE_TYPE = @table_type".to_string());
            if filters.schema.is_some() {
                predicates.push("TABLE_SCHEMA = @schema".to_string());
            }
            if filters.table_name.is_some() {
                predicates.push("TABLE_NAME = @table_name".to_string());
            }

            builder = Statement::builder(format!(
                "SELECT TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE, PARENT_TABLE_NAME \
                 FROM INFORMATION_SCHEMA.TABLES \
                 WHERE {} \
                 ORDER BY TABLE_SCHEMA, TABLE_NAME",
                predicates.join(" AND ")
            ))
            .add_param("table_type", &filters.table_type);

            if let Some(schema) = &filters.schema {
                builder = builder.add_param("schema", schema);
            }
            if let Some(table_name) = &filters.table_name {
                builder = builder.add_param("table_name", table_name);
            }
        }
    }

    if let Some(tag) = request_tag {
        builder = builder.set_request_tag(tag);
    }
    builder.build()
}
