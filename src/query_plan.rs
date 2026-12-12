//! Expose the optional plan from a read-only PLAN request, never run PROFILE.
use crate::{
    bind_utils, client, config,
    connection::ConnectionProfile,
    duck::{
        BindInfo, CallbackResult, DataChunkHandle, InitInfo, LogicalTypeHandle, LogicalTypeId,
        TableFunctionInfo, VTab,
    },
    error::SpannerError,
    params, runtime,
};
use google_cloud_spanner::{model::execute_sql_request::QueryMode, statement::Statement};
use std::sync::atomic::{AtomicBool, Ordering};

pub struct QueryPlan;
pub struct Bound {
    profile: ConnectionProfile,
    statement: Statement,
}
pub struct ResultRow {
    plan: Option<(i64, String)>,
    emitted: AtomicBool,
}

impl VTab for QueryPlan {
    type BindData = Bound;
    type InitData = ResultRow;
    fn parameters() -> Option<Vec<LogicalTypeHandle>> {
        Some(vec![LogicalTypeId::Varchar.into()])
    }
    fn named_parameters() -> Option<Vec<(String, LogicalTypeHandle)>> {
        let mut options: Vec<_> = [
            "database_path",
            "project",
            "instance",
            "database",
            "endpoint",
            "endpoint_mode",
            "database_role",
            "request_tag",
            "params",
            "priority",
        ]
        .into_iter()
        .map(|name| (name.to_string(), LogicalTypeId::Varchar.into()))
        .collect();
        options.push((
            "rpc_attempt_timeout_ms".into(),
            LogicalTypeId::Bigint.into(),
        ));
        Some(options)
    }
    fn bind(bind: &BindInfo) -> CallbackResult<Bound> {
        let sql = bind.get_parameter(0);
        if sql.is_null() || sql.to_string().trim().is_empty() {
            return Err("spanner_query_plan requires nonempty SQL".into());
        }
        let profile = bind_utils::resolve_connection_profile(bind)?;
        let priority = bind_utils::get_named_string(bind, "priority")
            .map(|s| bind_utils::parse_priority(&s))
            .transpose()?;
        let statement = params::create_statement_with_options(
            &sql.to_string(),
            bind_utils::get_named_string(bind, "params").as_deref(),
            priority,
            bind_utils::request_tag(bind)?,
            config::rpc_attempt_timeout(bind)?,
        )?
        .set_query_mode(QueryMode::Plan);
        bind.add_result_column("plan_available", LogicalTypeId::Boolean.into())?;
        bind.add_result_column("node_count", LogicalTypeId::Bigint.into())?;
        bind.add_result_column("plan_json", LogicalTypeId::Varchar.into())?;
        Ok(Bound { profile, statement })
    }
    fn init(init: &InitInfo) -> CallbackResult<ResultRow> {
        let bound = init.get_bind_data::<Bound>();
        let profile = bound.profile.clone();
        let statement = bound.statement.clone();
        let plan = runtime::run_bounded(
            "Spanner query plan",
            runtime::METADATA_DISCOVERY_TIMEOUT,
            async move {
                let client = client::get_or_create_client(&profile).await?;
                let tx = client.single_use().build();
                let mut rows = tx.execute_query(statement).await?;
                // Stats may arrive on the terminal message. Propagate late stream errors.
                while rows.next().await.transpose()?.is_some() {}
                rows.stats()
                    .and_then(|s| s.query_plan.as_ref())
                    .map(|p| {
                        serde_json::to_string(p)
                            .map(|json| (p.plan_nodes.len() as i64, json))
                            .map_err(|e| SpannerError::Conversion(e.to_string()))
                    })
                    .transpose()
            },
        )??;
        Ok(ResultRow {
            plan,
            emitted: AtomicBool::new(false),
        })
    }
    fn func(info: &TableFunctionInfo<Self>, out: &mut DataChunkHandle) -> CallbackResult<()> {
        let result = info.get_init_data();
        if result.emitted.swap(true, Ordering::Relaxed) {
            out.set_len(0)?;
            return Ok(());
        }
        out.set_len(1)?;
        out.set(0, 0, result.plan.is_some())?;
        out.set(1, 0, result.plan.as_ref().map(|p| p.0))?;
        out.set(2, 0, result.plan.as_ref().map(|p| p.1.as_str()))?;
        Ok(())
    }
}
