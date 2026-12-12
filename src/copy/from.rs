//! Stream a single Spanner table into matching DuckDB columns through COPY FROM.
use super::{Copy, guard, resolve_profile};
use crate::{
    bind_utils, client, config,
    connection::ConnectionProfile,
    duck::DataChunkHandle,
    error::SpannerError,
    runtime, scan,
    schema::{self, ColumnInfo},
    streaming::{StreamTimeoutPolicy, StreamingState},
    types, vector_size,
};
use duckdb_neo::{
    Result as NeoResult,
    connection::Context,
    copy_function::{CopyFromBindInfo, CopyFromFunctionCallbacks},
    data_chunk::DataChunk,
    logical_type::LogicalTypeID,
};
use google_cloud_spanner::{key::KeySet, result::Row};
use google_cloud_spanner_admin_database_v1::model::DatabaseDialect;
use std::{collections::HashMap, sync::Arc, time::Duration};

pub(super) struct ReadBind {
    profile: ConnectionProfile,
    table: String,
    columns: Arc<[ColumnInfo]>,
    projection: Vec<usize>,
    request_tag: Option<String>,
    idle: StreamTimeoutPolicy,
    timeout: Option<Duration>,
}

fn bind(
    ctx: &Context,
    table: &str,
    info: &CopyFromBindInfo,
) -> Result<ReadBind, Box<dyn std::error::Error>> {
    if table.split('.').count() > 2
        || table
            .split('.')
            .any(|part| part.trim().is_empty() || part.contains(char::is_control))
    {
        return Err("COPY FROM expects table or schema.table".into());
    }
    let mut opts = HashMap::new();
    for i in 0..info.option_count()? {
        let (key, value) = info.get_option(i)?;
        let key = key.to_ascii_lowercase();
        if !matches!(
            key.as_str(),
            "database_path"
                | "project"
                | "instance"
                | "database"
                | "endpoint"
                | "endpoint_mode"
                | "dialect"
                | "request_tag"
        ) {
            return Err(format!("Unsupported COPY FROM option {key}").into());
        }
        if value.logical_type()?.id()? != LogicalTypeID::Varchar || value.is_null()? {
            return Err(format!("{key} requires a non-NULL string").into());
        }
        let text = value.get::<String>()?.ok_or("COPY FROM needs a string")?;
        if opts.insert(key, vec![text]).is_some() {
            return Err("Repeated COPY FROM option".into());
        }
    }
    let request_tag = bind_utils::validate_tag(
        "request_tag",
        super::option_value(&opts, "request_tag").map(str::to_owned),
    )?;
    let settings = config::Settings::read(ctx)?;
    let (idle, timeout) = settings.scan_limits()?;
    let (profile, dialect) = resolve_profile(&opts, &settings)?;
    let remote_profile = profile.clone();
    let remote_name = table.to_owned();
    let (available, dialect) = runtime::run_bounded(
        "COPY FROM schema",
        runtime::METADATA_DISCOVERY_TIMEOUT,
        async move {
            let client = client::get_or_create_client(&remote_profile).await?;
            let dialect = schema::resolve_dialect(dialect, || {
                schema::detect_dialect(&client, &remote_profile)
            })
            .await?;
            let columns = schema::discover_table_schema(
                &client,
                &remote_name,
                dialect.clone(),
                &remote_profile,
            )
            .await?;
            Ok::<_, SpannerError>((columns, dialect))
        },
    )??;
    let mut columns = Vec::new();
    for i in 0..info.column_count()? {
        let (name, target) = info.get_column(i)?;
        let mut matched = available
            .iter()
            .filter(|col| col.name.eq_ignore_ascii_case(name));
        let col = matched
            .next()
            .ok_or_else(|| format!("Missing Spanner source column {name}"))?;
        if matched.next().is_some() {
            return Err(format!("Ambiguous Spanner source column {name}").into());
        }
        let source = types::spanner_type_to_logical(&col.spanner_type)?.build(ctx)?;
        if source != target || source.to_text()? != target.to_text()? {
            return Err(format!(
                "COPY FROM column {name} requires {}, destination has {}",
                source.to_text()?,
                target.to_text()?
            )
            .into());
        }
        columns.push(col.clone());
    }
    if columns.is_empty() {
        return Err("COPY FROM requires target columns".into());
    }
    let table = if dialect == DatabaseDialect::Postgresql {
        table.strip_prefix("public.").unwrap_or(table)
    } else {
        table
    };
    Ok(ReadBind {
        profile,
        table: table.to_owned(),
        projection: (0..columns.len()).collect(),
        columns: columns.into(),
        request_tag,
        idle,
        timeout,
    })
}

impl CopyFromFunctionCallbacks for Copy {
    type BindData = ReadBind;
    type LocalState = StreamingState<Row>;
    type GlobalState = ();
    fn bind(
        &self,
        ctx: &Context,
        table: &str,
        info: &CopyFromBindInfo,
    ) -> NeoResult<Self::BindData> {
        guard("FROM bind", || {
            bind(ctx, table, info).map_err(|e| e.to_string())
        })
    }
    fn max_threads(
        &self,
        _: &Context,
        _: &ReadBind,
        _: Option<&()>,
    ) -> NeoResult<Option<std::num::NonZeroUsize>> {
        // A local state owns a full-table Read. Multiple workers would
        // duplicate all rows until we implement disjoint key ranges.
        Ok(std::num::NonZeroUsize::new(1))
    }

    fn init_local_state(
        &self,
        ctx: &Context,
        bind: &ReadBind,
        _: Option<&()>,
    ) -> NeoResult<Option<Self::LocalState>> {
        guard("FROM init", || {
            let capacity = vector_size::runtime_vector_size(ctx).map_err(|e| e.to_string())?;
            let profile = bind.profile.clone();
            let cols = bind.columns.clone();
            let names = cols.iter().map(|c| c.name.as_str()).collect::<Vec<_>>();
            let read = scan::build_read_request(
                &bind.table,
                &names,
                "",
                KeySet::all(),
                None,
                bind.request_tag.clone(),
                bind.timeout,
            );
            let state = StreamingState::spawn(capacity, bind.idle, move |tx, cancel| async move {
                let client = tokio::select! {
                    _ = cancel.cancelled() => return Ok(()),
                    client = client::get_or_create_client(&profile) => client?,
                };
                scan::stream_single_read(&client, &tx, read, None, &cancel, &cols).await
            })
            .map_err(|e| e.to_string())?;
            Ok(Some(state))
        })
    }
    fn exec(
        &self,
        ctx: &Context,
        bind: &ReadBind,
        local: Option<&mut Self::LocalState>,
        _: Option<&()>,
        out: &mut DataChunk<'_>,
    ) -> NeoResult<()> {
        guard("FROM exec", || {
            let rows = local
                .ok_or("COPY FROM reader missing")?
                .next_batch()
                .map_err(|e| e.to_string())?
                .unwrap_or_default();
            scan::write_projected_rows(
                &mut DataChunkHandle::borrowed(ctx, out),
                &rows,
                &bind.columns,
                &bind.projection,
            )
            .map_err(|e| e.to_string())
        })
    }
}
