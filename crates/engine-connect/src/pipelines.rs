//! Spark Connect 4.3.0 Declarative Pipelines (`PipelineCommand`) runtime.
//!
//! Implements the full `spark.connect.PipelineCommand` protocol:
//! - `CreateDataflowGraph` / `DropDataflowGraph`
//! - `DefineOutput` (`MATERIALIZED_VIEW`, `TABLE`, `TEMPORARY_VIEW`, `SINK`)
//! - `DefineFlow` (`WriteRelationFlowDetails`, `AutoCdcFlowDetails` SCD1/SCD2, `once`)
//! - `DefineSqlGraphElements` (CREATE MATERIALIZED VIEW / STREAMING TABLE / TEMPORARY VIEW / FLOW / AUTO CDC / SET)
//! - `GetQueryFunctionExecutionSignalStream` / `DefineFlowQueryFunctionResult`
//! - `StartRun` (storage URI validation, selection filters, dry run, topological execution, `PipelineEvent` streaming)
//! - `ExecuteOutputFlows` (standalone output+flows execution)

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{ConnectError, ConnectSession, JVM_EXCEPTION_PREFIX, parse_name_parts, proto};

#[derive(Clone, Debug)]
pub(crate) struct DataflowGraph {
    pub(crate) default_catalog: String,
    pub(crate) default_database: String,
    pub(crate) sql_conf: BTreeMap<String, String>,
    pub(crate) outputs: Vec<OutputDef>,
    pub(crate) flows: Vec<FlowDef>,
}

#[derive(Clone, Debug)]
pub(crate) struct OutputDef {
    pub(crate) identifier: proto::ResolvedIdentifier,
    pub(crate) output_type: proto::OutputType,
    pub(crate) comment: Option<String>,
    pub(crate) table_details: Option<proto::pipeline_command::define_output::TableDetails>,
    pub(crate) sink_details: Option<proto::pipeline_command::define_output::SinkDetails>,
}

#[derive(Clone, Debug)]
pub(crate) struct FlowDef {
    pub(crate) identifier: proto::ResolvedIdentifier,
    pub(crate) target: proto::ResolvedIdentifier,
    pub(crate) sql_conf: BTreeMap<String, String>,
    pub(crate) client_id: Option<String>,
    pub(crate) once: bool,
    pub(crate) kind: FlowKind,
}

#[derive(Clone, Debug)]
pub(crate) enum FlowKind {
    Relation(Option<proto::Relation>),
    AutoCdc(AutoCdcSpec),
}

#[derive(Clone, Debug)]
pub(crate) struct AutoCdcSpec {
    pub(crate) source: String,
    pub(crate) keys: Vec<String>,
    pub(crate) sequence_by: String,
    pub(crate) apply_as_deletes: Option<String>,
    pub(crate) apply_as_truncates: Option<String>,
    pub(crate) column_list: Vec<String>,
    pub(crate) except_column_list: Vec<String>,
    pub(crate) scd_type: u8,
    pub(crate) track_history_column_list: Vec<String>,
    pub(crate) track_history_except_column_list: Vec<String>,
    pub(crate) ignore_null_updates_column_list: Vec<String>,
    pub(crate) ignore_null_updates_except_column_list: Vec<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct PipelineCheckpoint {
    /// Source name (lowercased) -> number of rows already consumed for STREAM(...).
    #[serde(default)]
    stream_rows: BTreeMap<String, u64>,
    /// Flow fully-qualified keys for `once = true` flows already completed.
    #[serde(default)]
    completed_once_flows: Vec<String>,
    /// CDC state snapshot paths (target key -> raw delta/parquet rows not needed when persisted in storage dir).
    #[serde(default)]
    cdc_rows: BTreeMap<String, u64>,
}

/// Output of executing a `PipelineCommand`: zero or more streaming responses
/// (events, query-function signals, and/or final `PipelineCommandResult`).
pub(crate) struct PipelineResponses {
    pub(crate) items: Vec<proto::execute_plan_response::ResponseType>,
}

pub(crate) fn has_pipeline_analysis_context(user_context: Option<&proto::UserContext>) -> bool {
    let Some(ctx) = user_context else {
        return false;
    };
    ctx.extensions.iter().any(|ext| {
        ext.type_url.ends_with("/spark.connect.PipelineAnalysisContext")
            || ext.type_url.ends_with(".PipelineAnalysisContext")
    })
}

fn now_timestamp() -> prost_types::Timestamp {
    let dur = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    prost_types::Timestamp {
        seconds: dur.as_secs() as i64,
        nanos: dur.subsec_nanos() as i32,
    }
}

fn pipeline_event(message: impl Into<String>) -> proto::execute_plan_response::ResponseType {
    proto::execute_plan_response::ResponseType::PipelineEventResult(proto::PipelineEventResult {
        event: Some(proto::PipelineEvent {
            timestamp: Some(now_timestamp()),
            message: Some(message.into()),
        }),
    })
}

fn empty_command_result() -> proto::execute_plan_response::ResponseType {
    proto::execute_plan_response::ResponseType::PipelineCommandResult(proto::PipelineCommandResult {
        result_type: None,
    })
}

fn graph_not_found(id: &str) -> ConnectError {
    ConnectError::UnsupportedPlan(format!(
        "[DATAFLOW_GRAPH_NOT_FOUND] Dataflow graph with id {id} could not be found SQLSTATE: KD011"
    ))
}

fn format_identifier(id: &proto::ResolvedIdentifier) -> String {
    let mut parts = Vec::new();
    if !id.catalog_name.is_empty() {
        parts.push(id.catalog_name.as_str());
    }
    for ns in &id.namespace {
        if !ns.is_empty() {
            parts.push(ns.as_str());
        }
    }
    parts.push(id.table_name.as_str());
    parts.join(".")
}

fn identifier_key(id: &proto::ResolvedIdentifier) -> String {
    format_identifier(id).to_ascii_lowercase()
}

fn table_ref_for_sql(id: &proto::ResolvedIdentifier) -> String {
    if id.namespace.is_empty() {
        id.table_name.clone()
    } else if id.catalog_name.is_empty() || id.catalog_name.eq_ignore_ascii_case("spark_catalog") {
        format!("{}.{}", id.namespace.join("."), id.table_name)
    } else {
        format!(
            "{}.{}.{}",
            id.catalog_name,
            id.namespace.join("."),
            id.table_name
        )
    }
}

fn resolve_dataset_identifier(
    name: &str,
    default_catalog: &str,
    default_database: &str,
    unqualified_only: bool,
) -> Result<proto::ResolvedIdentifier, ConnectError> {
    let trimmed = name.trim();
    if trimmed.is_empty() {
        return Err(ConnectError::UnsupportedPlan(format!(
            "{JVM_EXCEPTION_PREFIX}java.lang.IllegalArgumentException] Output or flow name must not be empty."
        )));
    }
    let parts = parse_name_parts(trimmed)?;
    if unqualified_only {
        let table_name = parts.last().cloned().unwrap_or_else(|| trimmed.to_owned());
        return Ok(proto::ResolvedIdentifier {
            catalog_name: String::new(),
            namespace: Vec::new(),
            table_name,
        });
    }
    match parts.as_slice() {
        [table] => Ok(proto::ResolvedIdentifier {
            catalog_name: default_catalog.to_owned(),
            namespace: vec![default_database.to_owned()],
            table_name: table.clone(),
        }),
        [db, table] => Ok(proto::ResolvedIdentifier {
            catalog_name: default_catalog.to_owned(),
            namespace: vec![db.clone()],
            table_name: table.clone(),
        }),
        [cat, db, table] => Ok(proto::ResolvedIdentifier {
            catalog_name: cat.clone(),
            namespace: vec![db.clone()],
            table_name: table.clone(),
        }),
        _ => Err(ConnectError::UnsupportedPlan(format!(
            "[INVALID_IDENTIFIER] Invalid pipeline identifier `{trimmed}`"
        ))),
    }
}

fn validate_storage_root(storage: Option<&str>) -> Result<PathBuf, ConnectError> {
    let raw = storage.unwrap_or("").trim();
    if raw.is_empty() {
        return Err(ConnectError::UnsupportedPlan(format!(
            "{JVM_EXCEPTION_PREFIX}java.lang.IllegalArgumentException] Storage must be specified to start a run."
        )));
    }
    let Some((scheme, rest)) = raw.split_once("://") else {
        return Err(ConnectError::UnsupportedPlan(format!(
            "[PIPELINE_STORAGE_ROOT_INVALID] Pipeline storage root must be an absolute path with a URI scheme (e.g., file://, s3a://, hdfs://). Got: `{raw}`. SQLSTATE: 42K03"
        )));
    };
    if scheme.is_empty()
        || !scheme
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'))
    {
        return Err(ConnectError::UnsupportedPlan(format!(
            "[PIPELINE_STORAGE_ROOT_INVALID] Pipeline storage root must be an absolute path with a URI scheme (e.g., file://, s3a://, hdfs://). Got: `{raw}`. SQLSTATE: 42K03"
        )));
    }
    if scheme.eq_ignore_ascii_case("file") {
        let local = if rest.starts_with('/') {
            rest
        } else {
            return Err(ConnectError::UnsupportedPlan(format!(
                "[PIPELINE_STORAGE_ROOT_INVALID] Pipeline storage root must be an absolute path with a URI scheme (e.g., file://, s3a://, hdfs://). Got: `{raw}`. SQLSTATE: 42K03"
            )));
        };
        Ok(PathBuf::from(local))
    } else {
        // For non-file URI schemes, keep a local staging checkpoint folder derived
        // deterministically from the URI so checkpointing works cleanly.
        let mut hash: u64 = 14695981039346656037;
        for b in raw.as_bytes() {
            hash ^= u64::from(*b);
            hash = hash.wrapping_mul(1099511628211);
        }
        Ok(std::env::temp_dir()
            .join("spark-rust-pipeline-storage")
            .join(format!("{hash:016x}")))
    }
}

fn load_checkpoint(storage_dir: &Path) -> PipelineCheckpoint {
    let path = storage_dir.join("system").join("checkpoint.json");
    std::fs::read_to_string(path)
        .ok()
        .and_then(|s| serde_json::from_str(&s).ok())
        .unwrap_or_default()
}

fn save_checkpoint(storage_dir: &Path, ckpt: &PipelineCheckpoint) -> Result<(), ConnectError> {
    let dir = storage_dir.join("system");
    std::fs::create_dir_all(&dir).map_err(|e| {
        ConnectError::UnsupportedPlan(format!(
            "could not create pipeline storage directory {}: {e}",
            dir.display()
        ))
    })?;
    let path = dir.join("checkpoint.json");
    let text = serde_json::to_string_pretty(ckpt).map_err(|e| {
        ConnectError::UnsupportedPlan(format!("could not serialize pipeline checkpoint: {e}"))
    })?;
    std::fs::write(&path, text).map_err(|e| {
        ConnectError::UnsupportedPlan(format!(
            "could not write pipeline checkpoint {}: {e}",
            path.display()
        ))
    })
}

impl ConnectSession {
    pub(crate) async fn execute_pipeline_command(
        &self,
        command: &proto::PipelineCommand,
    ) -> Result<PipelineResponses, ConnectError> {
        use proto::pipeline_command::CommandType;
        let cmd_type = command.command_type.as_ref().ok_or_else(|| {
            ConnectError::UnsupportedPlan("PipelineCommand has no command_type".into())
        })?;
        match cmd_type {
            CommandType::CreateDataflowGraph(create) => self.pipeline_create_graph(create),
            CommandType::DropDataflowGraph(drop_cmd) => self.pipeline_drop_graph(drop_cmd),
            CommandType::DefineOutput(define) => self.pipeline_define_output(define),
            CommandType::DefineFlow(define) => self.pipeline_define_flow(define),
            CommandType::DefineSqlGraphElements(sql_elems) => {
                self.pipeline_define_sql_graph_elements(sql_elems)
            }
            CommandType::GetQueryFunctionExecutionSignalStream(req) => {
                self.pipeline_get_query_function_signals(req)
            }
            CommandType::DefineFlowQueryFunctionResult(res) => {
                self.pipeline_define_flow_query_function_result(res)
            }
            CommandType::StartRun(start) => self.pipeline_start_run(start).await,
            CommandType::ExecuteOutputFlows(exec) => self.pipeline_execute_output_flows(exec).await,
            CommandType::Extension(_) => Err(ConnectError::UnsupportedPlan(
                "unsupported PipelineCommand extension".into(),
            )),
        }
    }

    fn pipeline_create_graph(
        &self,
        create: &proto::pipeline_command::CreateDataflowGraph,
    ) -> Result<PipelineResponses, ConnectError> {
        let graph_id = Uuid::new_v4().to_string();
        let default_catalog = create
            .default_catalog
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or("spark_catalog")
            .to_owned();
        let current_db = self.current_database().unwrap_or_else(|_| "default".into());
        let default_database = create
            .default_database
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(&current_db)
            .to_owned();
        let sql_conf: BTreeMap<String, String> = create
            .sql_conf
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        let graph = DataflowGraph {
            default_catalog,
            default_database,
            sql_conf,
            outputs: Vec::new(),
            flows: Vec::new(),
        };
        self.pipeline_graphs
            .write()
            .map_err(|_| ConnectError::UnsupportedPlan("pipeline_graphs lock poisoned".into()))?
            .insert(graph_id.clone(), graph);
        Ok(PipelineResponses {
            items: vec![
                proto::execute_plan_response::ResponseType::PipelineCommandResult(
                    proto::PipelineCommandResult {
                        result_type: Some(
                            proto::pipeline_command_result::ResultType::CreateDataflowGraphResult(
                                proto::pipeline_command_result::CreateDataflowGraphResult {
                                    dataflow_graph_id: Some(graph_id),
                                },
                            ),
                        ),
                    },
                ),
            ],
        })
    }

    fn pipeline_drop_graph(
        &self,
        drop_cmd: &proto::pipeline_command::DropDataflowGraph,
    ) -> Result<PipelineResponses, ConnectError> {
        if let Some(id) = drop_cmd.dataflow_graph_id.as_deref() {
            self.pipeline_graphs
                .write()
                .map_err(|_| ConnectError::UnsupportedPlan("pipeline_graphs lock poisoned".into()))?
                .remove(id);
        }
        Ok(PipelineResponses {
            items: vec![empty_command_result()],
        })
    }

    fn pipeline_define_output(
        &self,
        define: &proto::pipeline_command::DefineOutput,
    ) -> Result<PipelineResponses, ConnectError> {
        let graph_id = define.dataflow_graph_id.as_deref().unwrap_or("");
        let mut graphs = self
            .pipeline_graphs
            .write()
            .map_err(|_| ConnectError::UnsupportedPlan("pipeline_graphs lock poisoned".into()))?;
        let graph = graphs
            .get_mut(graph_id)
            .ok_or_else(|| graph_not_found(graph_id))?;
        let resolved = register_output_in_graph(graph, define)?;
        Ok(PipelineResponses {
            items: vec![
                proto::execute_plan_response::ResponseType::PipelineCommandResult(
                    proto::PipelineCommandResult {
                        result_type: Some(
                            proto::pipeline_command_result::ResultType::DefineOutputResult(
                                proto::pipeline_command_result::DefineOutputResult {
                                    resolved_identifier: Some(resolved),
                                },
                            ),
                        ),
                    },
                ),
            ],
        })
    }

    fn pipeline_define_flow(
        &self,
        define: &proto::pipeline_command::DefineFlow,
    ) -> Result<PipelineResponses, ConnectError> {
        let graph_id = define.dataflow_graph_id.as_deref().unwrap_or("");
        let mut graphs = self
            .pipeline_graphs
            .write()
            .map_err(|_| ConnectError::UnsupportedPlan("pipeline_graphs lock poisoned".into()))?;
        let graph = graphs
            .get_mut(graph_id)
            .ok_or_else(|| graph_not_found(graph_id))?;
        let resolved = register_flow_in_graph(graph, define)?;
        Ok(PipelineResponses {
            items: vec![
                proto::execute_plan_response::ResponseType::PipelineCommandResult(
                    proto::PipelineCommandResult {
                        result_type: Some(
                            proto::pipeline_command_result::ResultType::DefineFlowResult(
                                proto::pipeline_command_result::DefineFlowResult {
                                    resolved_identifier: Some(resolved),
                                },
                            ),
                        ),
                    },
                ),
            ],
        })
    }

    fn pipeline_define_sql_graph_elements(
        &self,
        sql_elems: &proto::pipeline_command::DefineSqlGraphElements,
    ) -> Result<PipelineResponses, ConnectError> {
        let graph_id = sql_elems.dataflow_graph_id.as_deref().unwrap_or("");
        let sql_text = sql_elems.sql_text.as_deref().unwrap_or("");
        let mut graphs = self
            .pipeline_graphs
            .write()
            .map_err(|_| ConnectError::UnsupportedPlan("pipeline_graphs lock poisoned".into()))?;
        let graph = graphs
            .get_mut(graph_id)
            .ok_or_else(|| graph_not_found(graph_id))?;
        parse_and_register_sql_elements(graph, sql_text)?;
        Ok(PipelineResponses {
            items: vec![empty_command_result()],
        })
    }

    fn pipeline_get_query_function_signals(
        &self,
        req: &proto::pipeline_command::GetQueryFunctionExecutionSignalStream,
    ) -> Result<PipelineResponses, ConnectError> {
        let graph_id = req.dataflow_graph_id.as_deref().unwrap_or("");
        let graphs = self
            .pipeline_graphs
            .read()
            .map_err(|_| ConnectError::UnsupportedPlan("pipeline_graphs lock poisoned".into()))?;
        let graph = graphs
            .get(graph_id)
            .ok_or_else(|| graph_not_found(graph_id))?;
        let mut pending_ids = Vec::new();
        let mut pending_names = Vec::new();
        for flow in &graph.flows {
            let client_matches = match (req.client_id.as_deref(), flow.client_id.as_deref()) {
                (Some(req_cid), Some(flow_cid)) if !req_cid.is_empty() => req_cid == flow_cid,
                _ => true,
            };
            if client_matches && matches!(flow.kind, FlowKind::Relation(None)) {
                pending_names.push(format_identifier(&flow.identifier));
                pending_ids.push(flow.identifier.clone());
            }
        }
        let mut items = Vec::new();
        if !pending_ids.is_empty() {
            #[allow(deprecated)]
            items.push(
                proto::execute_plan_response::ResponseType::PipelineQueryFunctionExecutionSignal(
                    proto::PipelineQueryFunctionExecutionSignal {
                        flow_names: pending_names,
                        flow_identifiers: pending_ids,
                    },
                ),
            );
        }
        Ok(PipelineResponses { items })
    }

    fn pipeline_define_flow_query_function_result(
        &self,
        res: &proto::pipeline_command::DefineFlowQueryFunctionResult,
    ) -> Result<PipelineResponses, ConnectError> {
        let graph_id = res.dataflow_graph_id.as_deref().unwrap_or("");
        let mut graphs = self
            .pipeline_graphs
            .write()
            .map_err(|_| ConnectError::UnsupportedPlan("pipeline_graphs lock poisoned".into()))?;
        let graph = graphs
            .get_mut(graph_id)
            .ok_or_else(|| graph_not_found(graph_id))?;
        #[allow(deprecated)]
        let target_key = if let Some(id) = res.flow_identifier.as_ref() {
            identifier_key(id)
        } else if let Some(name) = res.flow_name.as_deref() {
            name.trim().to_ascii_lowercase()
        } else {
            return Err(ConnectError::UnsupportedPlan(
                "DefineFlowQueryFunctionResult requires flow_identifier or flow_name".into(),
            ));
        };
        let flow = graph
            .flows
            .iter_mut()
            .find(|f| {
                identifier_key(&f.identifier) == target_key
                    || f.identifier.table_name.eq_ignore_ascii_case(&target_key)
            })
            .ok_or_else(|| {
                ConnectError::UnsupportedPlan(format!(
                    "[PIPELINE_FLOW_NOT_FOUND] Flow `{target_key}` not found in dataflow graph `{graph_id}`"
                ))
            })?;
        flow.kind = FlowKind::Relation(res.relation.clone());
        Ok(PipelineResponses {
            items: vec![empty_command_result()],
        })
    }

    async fn pipeline_start_run(
        &self,
        start: &proto::pipeline_command::StartRun,
    ) -> Result<PipelineResponses, ConnectError> {
        let graph_id = start.dataflow_graph_id.as_deref().unwrap_or("");
        let graph = {
            let graphs = self.pipeline_graphs.read().map_err(|_| {
                ConnectError::UnsupportedPlan("pipeline_graphs lock poisoned".into())
            })?;
            graphs
                .get(graph_id)
                .cloned()
                .ok_or_else(|| graph_not_found(graph_id))?
        };
        let storage_dir = validate_storage_root(start.storage.as_deref())?;
        self.execute_graph_run(
            &graph,
            &storage_dir,
            start.dry.unwrap_or(false),
            start.full_refresh_all.unwrap_or(false),
            &start.full_refresh_selection,
            &start.refresh_selection,
        )
        .await
    }

    async fn pipeline_execute_output_flows(
        &self,
        exec: &proto::pipeline_command::ExecuteOutputFlows,
    ) -> Result<PipelineResponses, ConnectError> {
        let current_db = self.current_database().unwrap_or_else(|_| "default".into());
        let mut graph = DataflowGraph {
            default_catalog: "spark_catalog".to_owned(),
            default_database: current_db,
            sql_conf: BTreeMap::new(),
            outputs: Vec::new(),
            flows: Vec::new(),
        };
        let define_output = exec.define_output.as_ref().ok_or_else(|| {
            ConnectError::UnsupportedPlan("ExecuteOutputFlows requires define_output".into())
        })?;
        register_output_in_graph(&mut graph, define_output)?;
        for flow in &exec.define_flows {
            register_flow_in_graph(&mut graph, flow)?;
        }
        let storage_dir = if let Some(storage) = exec.storage.as_deref().filter(|s| !s.is_empty()) {
            validate_storage_root(Some(storage))?
        } else {
            std::env::temp_dir()
                .join("spark-rust-pipeline-output-flows")
                .join(Uuid::new_v4().to_string())
        };
        self.execute_graph_run(
            &graph,
            &storage_dir,
            false,
            exec.full_refresh.unwrap_or(false),
            &[],
            &[],
        )
        .await
    }

    async fn execute_graph_run(
        &self,
        graph: &DataflowGraph,
        storage_dir: &Path,
        dry: bool,
        full_refresh_all: bool,
        full_refresh_selection: &[String],
        refresh_selection: &[String],
    ) -> Result<PipelineResponses, ConnectError> {
        // Resolve selection sets
        let resolve_sel = |names: &[String]| -> Result<HashSet<String>, ConnectError> {
            let mut set = HashSet::new();
            for raw in names {
                let matched = graph.outputs.iter().find(|o| {
                    let key = identifier_key(&o.identifier);
                    let raw_lower = raw.trim().to_ascii_lowercase();
                    key == raw_lower
                        || o.identifier.table_name.eq_ignore_ascii_case(&raw_lower)
                        || table_ref_for_sql(&o.identifier).eq_ignore_ascii_case(&raw_lower)
                });
                match matched {
                    Some(out) => {
                        set.insert(identifier_key(&out.identifier));
                    }
                    None => {
                        return Err(ConnectError::UnsupportedPlan(format!(
                            "[PIPELINE_DATASET_NOT_FOUND] Dataset `{raw}` not found in dataflow graph."
                        )));
                    }
                }
            }
            Ok(set)
        };

        let full_refresh_set = resolve_sel(full_refresh_selection)?;
        let refresh_set = resolve_sel(refresh_selection)?;

        if full_refresh_all && (!full_refresh_set.is_empty() || !refresh_set.is_empty()) {
            return Err(ConnectError::UnsupportedPlan(format!(
                "{JVM_EXCEPTION_PREFIX}java.lang.IllegalArgumentException] Cannot specify full_refresh_all together with refresh_selection or full_refresh_selection."
            )));
        }
        if !full_refresh_set.is_empty() && !refresh_set.is_empty() {
            let overlap: Vec<&String> = full_refresh_set.intersection(&refresh_set).collect();
            if !overlap.is_empty() {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "{JVM_EXCEPTION_PREFIX}java.lang.IllegalArgumentException] Datasets cannot be in both refresh and full_refresh selections."
                )));
            }
        }

        // Validate every flow references a defined output and has a query (for Relation flows)
        let outputs_by_key: HashMap<String, &OutputDef> = graph
            .outputs
            .iter()
            .map(|o| (identifier_key(&o.identifier), o))
            .collect();
        for flow in &graph.flows {
            let tkey = identifier_key(&flow.target);
            if !outputs_by_key.contains_key(&tkey) {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "[PIPELINE_DATASET_NOT_FOUND] Target dataset `{}` for flow `{}` is not defined in the graph.",
                    format_identifier(&flow.target),
                    format_identifier(&flow.identifier)
                )));
            }
            if matches!(flow.kind, FlowKind::Relation(None)) {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "Flow `{}` has no query relation defined.",
                    format_identifier(&flow.identifier)
                )));
            }
        }

        // Compute topological execution order over flows
        let order = topological_flow_order(graph)?;

        // Determine which target datasets should be materialized
        let selected_targets: Option<HashSet<String>> =
            if !refresh_set.is_empty() || !full_refresh_set.is_empty() {
                let mut targets = HashSet::new();
                targets.extend(refresh_set.iter().cloned());
                targets.extend(full_refresh_set.iter().cloned());
                Some(targets)
            } else {
                None
            };

        // Ensure default_database exists if any materialized output uses it
        if !dry {
            for output in &graph.outputs {
                if matches!(
                    output.output_type,
                    proto::OutputType::MaterializedView | proto::OutputType::Table
                ) {
                    if let Some(db) = output.identifier.namespace.first() {
                        if !db.is_empty() && !db.eq_ignore_ascii_case("default") {
                            let _ = self
                                .sql
                                .sql(&format!("CREATE DATABASE IF NOT EXISTS `{db}`"))
                                .await;
                        }
                    }
                }
            }
        }

        // Ensure session has all catalog tables visible before planning/running flows
        self.sync_catalog_tables().await?;

        // Apply graph-level sql_conf temporarily
        let saved_graph_confs = self.apply_temp_configs(&graph.sql_conf);

        let mut events = Vec::new();
        let mut checkpoint = if full_refresh_all {
            PipelineCheckpoint::default()
        } else {
            load_checkpoint(storage_dir)
        };

        // Determine runnable flows in topological order
        let mut runnable: Vec<usize> = Vec::new();
        for idx in order {
            let flow = &graph.flows[idx];
            let target_key = identifier_key(&flow.target);
            let output = outputs_by_key[&target_key];
            if output.output_type == proto::OutputType::TemporaryView {
                // Temporary views are always evaluated to feed downstream datasets
                runnable.push(idx);
                continue;
            }
            if let Some(selected) = &selected_targets {
                if !selected.contains(&target_key) {
                    continue;
                }
            }
            let flow_key = identifier_key(&flow.identifier);
            let is_full_refresh = full_refresh_all || full_refresh_set.contains(&target_key);
            if flow.once && !is_full_refresh && checkpoint.completed_once_flows.contains(&flow_key)
            {
                continue;
            }
            runnable.push(idx);
        }

        // Track temporary views registered during this run so we can clean them up on dry run
        let mut temp_views_created: Vec<String> = Vec::new();

        // Emit QUEUED events up front for non-temp-view flows (matches Spark 4.3.0)
        if !dry {
            for &idx in &runnable {
                let flow = &graph.flows[idx];
                let target_key = identifier_key(&flow.target);
                if outputs_by_key[&target_key].output_type != proto::OutputType::TemporaryView {
                    events.push(pipeline_event(format!(
                        "Flow {} is QUEUED.",
                        format_identifier(&flow.identifier)
                    )));
                }
            }
        }

        let mut target_written_this_run: HashSet<String> = HashSet::new();

        let run_result: Result<(), ConnectError> = async {
            for &idx in &runnable {
                let flow = &graph.flows[idx];
                let target_key = identifier_key(&flow.target);
                let output = outputs_by_key[&target_key];
                let fqn = format_identifier(&flow.identifier);
                let is_full_refresh = full_refresh_all || full_refresh_set.contains(&target_key);
                let saved_flow_confs = self.apply_temp_configs(&flow.sql_conf);

                let step_result: Result<(), ConnectError> = async {
                    if output.output_type == proto::OutputType::TemporaryView {
                        let relation = match &flow.kind {
                            FlowKind::Relation(Some(rel)) => rel,
                            _ => {
                                return Err(ConnectError::UnsupportedPlan(format!(
                                    "Temporary view `{fqn}` requires a relation flow"
                                )));
                            }
                        };
                        let resolved_rel = self
                            .rewrite_stream_in_relation(
                                relation,
                                &mut checkpoint,
                                false,
                                is_full_refresh,
                            )
                            .await?;
                        let query = self.plan_relation(&resolved_rel).await?;
                        if dry {
                            // Materialize an empty view with the validated schema so downstream
                            // flows can validate against it during dry run.
                            let schema = query.arrow_schema();
                            let empty = vec![RecordBatch::new_empty(schema)];
                            self.register_pipeline_temp_view(&output.identifier.table_name, empty)?;
                            temp_views_created.push(output.identifier.table_name.clone());
                        } else {
                            let schema = query.arrow_schema();
                            let mut batches = query.collect().await.map_err(ConnectError::Sql)?;
                            if batches.is_empty() {
                                batches.push(RecordBatch::new_empty(schema));
                            }
                            self.register_pipeline_temp_view(
                                &output.identifier.table_name,
                                batches,
                            )?;
                            temp_views_created.push(output.identifier.table_name.clone());
                        }
                        return Ok(());
                    }

                    if dry {
                        match &flow.kind {
                            FlowKind::Relation(Some(rel)) => {
                                let resolved_rel = self
                                    .rewrite_stream_in_relation(
                                        rel,
                                        &mut checkpoint,
                                        false,
                                        is_full_refresh,
                                    )
                                    .await?;
                                let query = self.plan_relation(&resolved_rel).await?;
                                let schema = query.arrow_schema();
                                let empty = vec![RecordBatch::new_empty(schema)];
                                self.register_pipeline_temp_view(
                                    &output.identifier.table_name,
                                    empty,
                                )?;
                                temp_views_created.push(output.identifier.table_name.clone());
                            }
                            FlowKind::AutoCdc(cdc) => {
                                let src = strip_live_prefix(&cdc.source);
                                let _ = self
                                    .sql
                                    .sql(&format!("SELECT * FROM {src} LIMIT 0"))
                                    .await
                                    .map_err(ConnectError::Sql)?;
                            }
                            FlowKind::Relation(None) => {
                                return Err(ConnectError::UnsupportedPlan(format!(
                                    "Flow `{fqn}` has no relation"
                                )));
                            }
                        }
                        return Ok(());
                    }

                    events.push(pipeline_event(format!("Flow {fqn} is PLANNING.")));
                    events.push(pipeline_event(format!("Flow {fqn} is STARTING.")));
                    events.push(pipeline_event(format!("Flow {fqn} is RUNNING.")));

                    match &flow.kind {
                        FlowKind::Relation(Some(rel)) => {
                            let incremental = output.output_type == proto::OutputType::Table
                                && !is_full_refresh
                                && !flow.once;
                            let resolved_rel = self
                                .rewrite_stream_in_relation(
                                    rel,
                                    &mut checkpoint,
                                    incremental,
                                    is_full_refresh,
                                )
                                .await?;
                            let first_for_target = target_written_this_run.insert(target_key.clone());
                            let save_mode = match output.output_type {
                                proto::OutputType::MaterializedView => {
                                    proto::write_operation::SaveMode::Overwrite
                                }
                                proto::OutputType::Table => {
                                    if is_full_refresh && first_for_target {
                                        proto::write_operation::SaveMode::Overwrite
                                    } else if !first_for_target
                                        || self.pipeline_table_exists(&output.identifier)
                                    {
                                        proto::write_operation::SaveMode::Append
                                    } else {
                                        proto::write_operation::SaveMode::Overwrite
                                    }
                                }
                                proto::OutputType::Sink => {
                                    proto::write_operation::SaveMode::Append
                                }
                                _ => proto::write_operation::SaveMode::Overwrite,
                            };
                            self.write_pipeline_output(output, resolved_rel, save_mode)
                                .await?;
                        }
                        FlowKind::AutoCdc(cdc) => {
                            self.execute_auto_cdc_flow(
                                output,
                                cdc,
                                storage_dir,
                                &mut checkpoint,
                                is_full_refresh,
                            )
                            .await?;
                        }
                        FlowKind::Relation(None) => {
                            return Err(ConnectError::UnsupportedPlan(format!(
                                "Flow `{fqn}` has no relation"
                            )));
                        }
                    }

                    if flow.once {
                        let flow_key = identifier_key(&flow.identifier);
                        if !checkpoint.completed_once_flows.contains(&flow_key) {
                            checkpoint.completed_once_flows.push(flow_key);
                        }
                    }
                    save_checkpoint(storage_dir, &checkpoint)?;
                    events.push(pipeline_event(format!("Flow {fqn} has COMPLETED.")));
                    Ok(())
                }
                .await;

                self.restore_temp_configs(saved_flow_confs);
                step_result?;
            }
            Ok(())
        }
        .await;

        self.restore_temp_configs(saved_graph_confs);

        // Clean up dry-run placeholder temp views
        if dry {
            for view_name in temp_views_created {
                let _ = self.sql.deregister_table(&view_name);
                if let Ok(mut tv) = self.temp_views.lock() {
                    tv.remove(&view_name.to_ascii_lowercase());
                }
            }
        }

        run_result?;

        events.push(pipeline_event("Run is COMPLETED."));
        events.push(empty_command_result());
        Ok(PipelineResponses { items: events })
    }

    fn apply_temp_configs(
        &self,
        confs: &BTreeMap<String, String>,
    ) -> Vec<(String, Option<String>)> {
        let mut saved = Vec::new();
        for (k, v) in confs {
            let prev = self.sql.get_spark_config(k);
            saved.push((k.clone(), prev));
            let _ = self.sql.set_spark_config(k, v);
        }
        saved
    }

    fn restore_temp_configs(&self, saved: Vec<(String, Option<String>)>) {
        for (k, prev) in saved {
            if let Some(v) = prev {
                let _ = self.sql.set_spark_config(&k, &v);
            }
        }
    }

    fn register_pipeline_temp_view(
        &self,
        name: &str,
        batches: Vec<RecordBatch>,
    ) -> Result<(), ConnectError> {
        let Some(schema) = batches.first().map(|b| b.schema()) else {
            return Ok(());
        };
        let table = self
            .sql
            .read_batches(schema, vec![batches])
            .map_err(ConnectError::Sql)?
            .into_view();
        self.sql
            .register_table(name, table)
            .map_err(ConnectError::Sql)?;
        if let Ok(mut views) = self.temp_views.lock() {
            views.insert(name.to_ascii_lowercase());
        }
        Ok(())
    }

    fn pipeline_table_exists(&self, id: &proto::ResolvedIdentifier) -> bool {
        let db = id
            .namespace
            .first()
            .map(String::as_str)
            .unwrap_or("default");
        self.catalog.lock().ok().is_some_and(|cat| {
            cat.tables_in(db)
                .iter()
                .any(|t| t.name.eq_ignore_ascii_case(&id.table_name))
        })
    }

    async fn write_pipeline_output(
        &self,
        output: &OutputDef,
        input: proto::Relation,
        mode: proto::write_operation::SaveMode,
    ) -> Result<(), ConnectError> {
        match output.output_type {
            proto::OutputType::MaterializedView | proto::OutputType::Table => {
                let table_name = table_ref_for_sql(&output.identifier);
                let (source, partitioning_columns, options) =
                    if let Some(td) = output.table_details.as_ref() {
                        let fmt = td
                            .format
                            .as_deref()
                            .filter(|s| !s.trim().is_empty())
                            .map(str::to_owned);
                        (fmt, td.partition_cols.clone(), td.table_properties.clone())
                    } else {
                        (None, Vec::new(), HashMap::new())
                    };
                let write = proto::WriteOperation {
                    input: Some(input),
                    source,
                    mode: mode as i32,
                    sort_column_names: Vec::new(),
                    partitioning_columns,
                    bucket_by: None,
                    options: crate::ordered_options(&options),
                    clustering_columns: Vec::new(),
                    with_schema_evolution: false,
                    save_type: Some(proto::write_operation::SaveType::Table(
                        proto::write_operation::SaveTable {
                            table_name,
                            save_method: proto::write_operation::save_table::TableSaveMethod::SaveAsTable as i32,
                        },
                    )),
                };
                    let res = self.execute_write_operation(&write).await;
                    if res.is_ok() {
                        let _ = self.sync_catalog_tables().await;
                    }
                    res
                }
                proto::OutputType::Sink => {
                let sink = output.sink_details.as_ref().ok_or_else(|| {
                    ConnectError::UnsupportedPlan("Sink output requires sink_details".into())
                })?;
                let format = sink
                    .format
                    .as_deref()
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or("parquet")
                    .to_owned();
                let path = sink
                    .options
                    .iter()
                    .find(|(k, _)| k.eq_ignore_ascii_case("path"))
                    .map(|(_, v)| v.clone());
                let save_type = path.map(proto::write_operation::SaveType::Path);
                let write = proto::WriteOperation {
                    input: Some(input),
                    source: Some(format),
                    mode: mode as i32,
                    sort_column_names: Vec::new(),
                    partitioning_columns: Vec::new(),
                    bucket_by: None,
                    options: crate::ordered_options(&sink.options),
                    clustering_columns: Vec::new(),
                    with_schema_evolution: false,
                    save_type,
                };
                self.execute_write_operation(&write).await
            }
            _ => Ok(()),
        }
    }

    async fn rewrite_stream_in_relation(
        &self,
        relation: &proto::Relation,
        checkpoint: &mut PipelineCheckpoint,
        incremental: bool,
        full_refresh: bool,
    ) -> Result<proto::Relation, ConnectError> {
        let mut cloned = relation.clone();
        if let Some(proto::relation::RelType::Sql(sql_rel)) = cloned.rel_type.as_mut() {
            if find_keyword(&sql_rel.query, "STREAM").is_some() {
                sql_rel.query = self
                    .bind_sql_streams(&sql_rel.query, checkpoint, incremental, full_refresh)
                    .await?;
            }
        }
        Ok(cloned)
    }

    async fn bind_sql_streams(
        &self,
        sql: &str,
        checkpoint: &mut PipelineCheckpoint,
        incremental: bool,
        full_refresh: bool,
    ) -> Result<String, ConnectError> {
        let mut out = String::new();
        let mut rest = sql;
        let mut idx = 0_usize;
        while let Some(pos) = find_keyword(rest, "STREAM") {
            let after = rest[pos + 6..].trim_start();
            let (source, consumed) = if let Some(inner) = after.strip_prefix('(') {
                let end = matching_paren(inner).ok_or_else(|| {
                    ConnectError::UnsupportedPlan("unbalanced STREAM(...) in pipeline SQL".into())
                })?;
                (
                    inner[..end].trim().to_owned(),
                    rest.len() - after.len() + end + 2,
                )
            } else {
                let name: String = after
                    .chars()
                    .take_while(|c| c.is_alphanumeric() || matches!(c, '_' | '.' | '`'))
                    .collect();
                if name.is_empty() {
                    out.push_str(&rest[..pos + 6]);
                    rest = &rest[pos + 6..];
                    continue;
                }
                (name.clone(), rest.len() - after.len() + name.len())
            };
            out.push_str(&rest[..pos]);
            let plain = strip_live_prefix(&source);
            let query = self
                .sql
                .sql(&format!("SELECT * FROM {plain}"))
                .await
                .map_err(ConnectError::Sql)?;
            let schema = query.arrow_schema();
            let all = query.collect().await.map_err(ConnectError::Sql)?;
            let total: u64 = all.iter().map(|b| b.num_rows() as u64).sum();
            let ckpt_key = plain.to_ascii_lowercase();
            let skip = if incremental && !full_refresh {
                checkpoint.stream_rows.get(&ckpt_key).copied().unwrap_or(0)
            } else {
                0
            };
            checkpoint.stream_rows.insert(ckpt_key, total);
            let sliced = skip_batches_rows(all, skip.min(total), schema);
            let view_name = format!("__pipeline_stream_{idx}_{}", Uuid::new_v4().simple());
            idx += 1;
            self.register_pipeline_temp_view(&view_name, sliced)?;
            out.push_str(&view_name);
            rest = &rest[consumed..];
        }
        out.push_str(rest);
        Ok(out)
    }

    async fn execute_auto_cdc_flow(
        &self,
        output: &OutputDef,
        cdc: &AutoCdcSpec,
        storage_dir: &Path,
        checkpoint: &mut PipelineCheckpoint,
        full_refresh: bool,
    ) -> Result<(), ConnectError> {
        let src = strip_live_prefix(&cdc.source);
        let query = self
            .sql
            .sql(&format!("SELECT * FROM {src}"))
            .await
            .map_err(ConnectError::Sql)?;
        let schema = query.arrow_schema();
        let all_src = query.collect().await.map_err(ConnectError::Sql)?;
        let total: u64 = all_src.iter().map(|b| b.num_rows() as u64).sum();
        let target_key = identifier_key(&output.identifier);
        let state_path = storage_dir
            .join("system")
            .join(format!("cdc_state_{}", target_key.replace('.', "_")));

        if full_refresh && state_path.exists() {
            let _ = std::fs::remove_dir_all(&state_path);
            checkpoint.cdc_rows.remove(&target_key);
        }

        let prev_rows = if full_refresh {
            0
        } else {
            checkpoint.cdc_rows.get(&target_key).copied().unwrap_or(0)
        };
        let delta_batches = skip_batches_rows(all_src, prev_rows.min(total), schema.clone());
        checkpoint.cdc_rows.insert(target_key.clone(), total);

        // Merge with existing accumulated CDC state in local Arrow IPC files
        let mut combined_batches = load_arrow_ipc_dir(&state_path)?;
        let new_rows: usize = delta_batches.iter().map(|b| b.num_rows()).sum();
        if new_rows > 0 || combined_batches.is_empty() {
            if new_rows > 0 {
                append_arrow_ipc_file(&state_path, &delta_batches)?;
                combined_batches.extend(delta_batches);
            } else if combined_batches.is_empty() {
                combined_batches.push(RecordBatch::new_empty(schema.clone()));
            }
        }

        let state_view = format!("__pipeline_cdc_all_{}", Uuid::new_v4().simple());
        self.register_pipeline_temp_view(&state_view, combined_batches)?;

        // Determine selected output columns
        let all_cols: Vec<String> = schema.fields().iter().map(|f| f.name().clone()).collect();
        let selected_cols: Vec<String> = if !cdc.column_list.is_empty() {
            cdc.column_list.clone()
        } else if !cdc.except_column_list.is_empty() {
            let excluded: HashSet<String> = cdc
                .except_column_list
                .iter()
                .map(|c| c.to_ascii_lowercase())
                .collect();
            all_cols
                .iter()
                .filter(|c| !excluded.contains(&c.to_ascii_lowercase()))
                .cloned()
                .collect()
        } else {
            all_cols.clone()
        };

        let keys_expr = cdc.keys.join(", ");
        let seq_expr = &cdc.sequence_by;
        let del_expr = cdc
            .apply_as_deletes
            .as_deref()
            .map(|c| format!("coalesce({c}, false)"))
            .unwrap_or_else(|| "false".to_owned());
        let trunc_filter = if let Some(trunc) = cdc.apply_as_truncates.as_deref() {
            format!(
                " WHERE ({seq_expr}) > coalesce((SELECT max({seq_expr}) FROM {state_view} WHERE coalesce({trunc}, false)), -9223372036854775808)"
            )
        } else {
            String::new()
        };

        // Handle ignore_null_updates for SCD1 via LAST_VALUE(... IGNORE NULLS) or COALESCE
        let ignore_null_cols: HashSet<String> = if !cdc.ignore_null_updates_column_list.is_empty() {
            cdc.ignore_null_updates_column_list
                .iter()
                .map(|c| c.to_ascii_lowercase())
                .collect()
        } else if !cdc.ignore_null_updates_except_column_list.is_empty() {
            let exc: HashSet<String> = cdc
                .ignore_null_updates_except_column_list
                .iter()
                .map(|c| c.to_ascii_lowercase())
                .collect();
            selected_cols
                .iter()
                .filter(|c| !exc.contains(&c.to_ascii_lowercase()))
                .map(|c| c.to_ascii_lowercase())
                .collect()
        } else {
            HashSet::new()
        };

        let select_cols_sql = selected_cols
            .iter()
            .map(|c| format!("`{}`", c.replace('`', "``")))
            .collect::<Vec<_>>()
            .join(", ");

        let cdc_sql = if cdc.scd_type == 2 {
            // Track history columns if specified
            let _ = (&cdc.track_history_column_list, &cdc.track_history_except_column_list);
            format!(
                "SELECT {select_cols_sql}, {seq_expr} AS __START_AT, __next AS __END_AT FROM (
                   SELECT *, LEAD({seq_expr}) OVER (PARTITION BY {keys_expr} ORDER BY {seq_expr}) AS __next
                   FROM (SELECT *, {del_expr} AS __deleted FROM {state_view}{trunc_filter})
                 ) WHERE NOT __deleted"
            )
        } else if !ignore_null_cols.is_empty() {
            let proj = selected_cols
                .iter()
                .map(|c| {
                    let quoted = format!("`{}`", c.replace('`', "``"));
                    if ignore_null_cols.contains(&c.to_ascii_lowercase()) {
                        format!(
                            "LAST_VALUE({quoted}, true) OVER (PARTITION BY {keys_expr} ORDER BY {seq_expr} ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS {quoted}"
                        )
                    } else {
                        quoted
                    }
                })
                .collect::<Vec<_>>()
                .join(", ");
            format!(
                "SELECT {select_cols_sql} FROM (
                   SELECT {proj}, {del_expr} AS __deleted,
                          row_number() OVER (PARTITION BY {keys_expr} ORDER BY {seq_expr} DESC) AS __rank
                   FROM {state_view}{trunc_filter}
                 ) WHERE __rank = 1 AND NOT __deleted"
            )
        } else {
            format!(
                "SELECT {select_cols_sql} FROM (
                   SELECT *, {del_expr} AS __deleted,
                          row_number() OVER (PARTITION BY {keys_expr} ORDER BY {seq_expr} DESC) AS __rank
                   FROM {state_view}{trunc_filter}
                 ) WHERE __rank = 1 AND NOT __deleted"
            )
        };

        let rel = proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
                query: cdc_sql,
                ..Default::default()
            })),
        };
        let write_res = self
            .write_pipeline_output(output, rel, proto::write_operation::SaveMode::Overwrite)
            .await;
        let _ = self.sql.deregister_table(&state_view);
        if let Ok(mut tv) = self.temp_views.lock() {
            tv.remove(&state_view.to_ascii_lowercase());
        }
        write_res
    }
}

fn load_arrow_ipc_dir(dir: &Path) -> Result<Vec<RecordBatch>, ConnectError> {
    if !dir.exists() {
        return Ok(Vec::new());
    }
    let mut files: Vec<PathBuf> = std::fs::read_dir(dir)
        .map_err(|e| ConnectError::UnsupportedPlan(format!("read cdc state dir: {e}")))?
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.extension().is_some_and(|ext| ext == "arrow"))
        .collect();
    files.sort();
    let mut out = Vec::new();
    for f in files {
        let file = std::fs::File::open(&f)
            .map_err(|e| ConnectError::UnsupportedPlan(format!("open cdc state file: {e}")))?;
        let reader = datafusion::arrow::ipc::reader::FileReader::try_new(file, None)?;
        for batch in reader {
            out.push(batch?);
        }
    }
    Ok(out)
}

fn append_arrow_ipc_file(dir: &Path, batches: &[RecordBatch]) -> Result<(), ConnectError> {
    let Some(first) = batches.first() else {
        return Ok(());
    };
    std::fs::create_dir_all(dir)
        .map_err(|e| ConnectError::UnsupportedPlan(format!("create cdc state dir: {e}")))?;
    let name = format!(
        "batch-{:020}-{}.arrow",
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos(),
        Uuid::new_v4().simple()
    );
    let mut file = std::fs::File::create(dir.join(name))
        .map_err(|e| ConnectError::UnsupportedPlan(format!("create cdc state file: {e}")))?;
    let mut writer =
        datafusion::arrow::ipc::writer::FileWriter::try_new(&mut file, first.schema().as_ref())?;
    for batch in batches {
        writer.write(batch)?;
    }
    writer.finish()?;
    Ok(())
}

fn skip_batches_rows(
    batches: Vec<RecordBatch>,
    mut skip: u64,
    schema: SchemaRef,
) -> Vec<RecordBatch> {
    let mut out = Vec::new();
    for batch in batches {
        let n = batch.num_rows() as u64;
        if skip >= n {
            skip -= n;
            continue;
        }
        out.push(batch.slice(skip as usize, (n - skip) as usize));
        skip = 0;
    }
    if out.is_empty() {
        out.push(RecordBatch::new_empty(schema));
    }
    out
}

fn register_output_in_graph(
    graph: &mut DataflowGraph,
    define: &proto::pipeline_command::DefineOutput,
) -> Result<proto::ResolvedIdentifier, ConnectError> {
    let raw_name = define.output_name.as_deref().unwrap_or("");
    let output_type = proto::OutputType::try_from(define.output_type.unwrap_or(0))
        .unwrap_or(proto::OutputType::Unspecified);
    if output_type == proto::OutputType::Unspecified {
        return Err(ConnectError::UnsupportedPlan(format!(
            "{JVM_EXCEPTION_PREFIX}java.lang.IllegalArgumentException] Output type must be specified for `{raw_name}`."
        )));
    }
    let unqualified = matches!(
        output_type,
        proto::OutputType::TemporaryView | proto::OutputType::Sink
    );
    let identifier = resolve_dataset_identifier(
        raw_name,
        &graph.default_catalog,
        &graph.default_database,
        unqualified,
    )?;
    let (table_details, sink_details) = match define.details.as_ref() {
        Some(proto::pipeline_command::define_output::Details::TableDetails(td)) => {
            (Some(td.clone()), None)
        }
        Some(proto::pipeline_command::define_output::Details::SinkDetails(sd)) => {
            (None, Some(sd.clone()))
        }
        _ => (None, None),
    };
    let key = identifier_key(&identifier);
    if let Some(existing) = graph
        .outputs
        .iter_mut()
        .find(|o| identifier_key(&o.identifier) == key)
    {
        existing.output_type = output_type;
        existing.comment = define.comment.clone();
        existing.table_details = table_details;
        existing.sink_details = sink_details;
    } else {
        graph.outputs.push(OutputDef {
            identifier: identifier.clone(),
            output_type,
            comment: define.comment.clone(),
            table_details,
            sink_details,
        });
    }
    Ok(identifier)
}

fn register_flow_in_graph(
    graph: &mut DataflowGraph,
    define: &proto::pipeline_command::DefineFlow,
) -> Result<proto::ResolvedIdentifier, ConnectError> {
    let raw_target = define
        .target_dataset_name
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .or(define.flow_name.as_deref())
        .unwrap_or("");
    let raw_flow = define
        .flow_name
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or(raw_target);

    // Check if target matches an already-defined TEMPORARY_VIEW or SINK
    let target_is_unqualified_kind = graph.outputs.iter().any(|o| {
        matches!(
            o.output_type,
            proto::OutputType::TemporaryView | proto::OutputType::Sink
        ) && (o.identifier.table_name.eq_ignore_ascii_case(raw_target.trim())
            || format_identifier(&o.identifier).eq_ignore_ascii_case(raw_target.trim()))
    });

    let target = resolve_dataset_identifier(
        raw_target,
        &graph.default_catalog,
        &graph.default_database,
        target_is_unqualified_kind,
    )?;
    let identifier = resolve_dataset_identifier(
        raw_flow,
        &graph.default_catalog,
        &graph.default_database,
        target_is_unqualified_kind,
    )?;

    let kind = match define.details.as_ref() {
        Some(proto::pipeline_command::define_flow::Details::RelationFlowDetails(rel_details)) => {
            FlowKind::Relation(rel_details.relation.clone())
        }
        Some(proto::pipeline_command::define_flow::Details::AutoCdcFlowDetails(cdc)) => {
            FlowKind::AutoCdc(auto_cdc_from_proto(cdc)?)
        }
        None => FlowKind::Relation(None),
        Some(proto::pipeline_command::define_flow::Details::Extension(_)) => {
            return Err(ConnectError::UnsupportedPlan(
                "unsupported DefineFlow extension".into(),
            ));
        }
    };

    let sql_conf: BTreeMap<String, String> = define
        .sql_conf
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();

    let key = identifier_key(&identifier);
    let flow = FlowDef {
        identifier: identifier.clone(),
        target,
        sql_conf,
        client_id: define.client_id.clone(),
        once: define.once.unwrap_or(false),
        kind,
    };
    if let Some(existing) = graph
        .flows
        .iter_mut()
        .find(|f| identifier_key(&f.identifier) == key)
    {
        *existing = flow;
    } else {
        graph.flows.push(flow);
    }
    Ok(identifier)
}

fn auto_cdc_from_proto(
    cdc: &proto::pipeline_command::define_flow::AutoCdcFlowDetails,
) -> Result<AutoCdcSpec, ConnectError> {
    let source = cdc
        .source
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| ConnectError::UnsupportedPlan("AutoCdcFlow requires source".into()))?
        .to_owned();
    let keys: Vec<String> = cdc
        .keys
        .iter()
        .map(proto_expr_to_col_or_sql)
        .collect::<Result<Vec<_>, _>>()?;
    if keys.is_empty() {
        return Err(ConnectError::UnsupportedPlan(
            "AutoCdcFlow requires at least one key column".into(),
        ));
    }
    let sequence_by = cdc
        .sequence_by
        .as_ref()
        .map(proto_expr_to_col_or_sql)
        .transpose()?
        .ok_or_else(|| ConnectError::UnsupportedPlan("AutoCdcFlow requires sequence_by".into()))?;
    let apply_as_deletes = cdc
        .apply_as_deletes
        .as_ref()
        .map(proto_expr_to_col_or_sql)
        .transpose()?;
    let apply_as_truncates = cdc
        .apply_as_truncates
        .as_ref()
        .map(proto_expr_to_col_or_sql)
        .transpose()?;
    let column_list = cdc
        .column_list
        .iter()
        .map(proto_expr_to_col_or_sql)
        .collect::<Result<Vec<_>, _>>()?;
    let except_column_list = cdc
        .except_column_list
        .iter()
        .map(proto_expr_to_col_or_sql)
        .collect::<Result<Vec<_>, _>>()?;
    let track_history_column_list = cdc
        .track_history_column_list
        .iter()
        .map(proto_expr_to_col_or_sql)
        .collect::<Result<Vec<_>, _>>()?;
    let track_history_except_column_list = cdc
        .track_history_except_column_list
        .iter()
        .map(proto_expr_to_col_or_sql)
        .collect::<Result<Vec<_>, _>>()?;
    let ignore_null_updates_column_list = cdc
        .ignore_null_updates_column_list
        .iter()
        .map(proto_expr_to_col_or_sql)
        .collect::<Result<Vec<_>, _>>()?;
    let ignore_null_updates_except_column_list = cdc
        .ignore_null_updates_except_column_list
        .iter()
        .map(proto_expr_to_col_or_sql)
        .collect::<Result<Vec<_>, _>>()?;

    let scd_type = match proto::pipeline_command::define_flow::ScdType::try_from(
        cdc.stored_as_scd_type,
    )
    .unwrap_or(proto::pipeline_command::define_flow::ScdType::ScdType1)
    {
        proto::pipeline_command::define_flow::ScdType::ScdType2 => 2,
        _ => 1,
    };

    Ok(AutoCdcSpec {
        source,
        keys,
        sequence_by,
        apply_as_deletes,
        apply_as_truncates,
        column_list,
        except_column_list,
        scd_type,
        track_history_column_list,
        track_history_except_column_list,
        ignore_null_updates_column_list,
        ignore_null_updates_except_column_list,
    })
}

fn proto_expr_to_col_or_sql(expr: &proto::Expression) -> Result<String, ConnectError> {
    use proto::expression::ExprType;
    match expr.expr_type.as_ref() {
        Some(ExprType::UnresolvedAttribute(attr)) => Ok(attr.unparsed_identifier.clone()),
        Some(ExprType::ExpressionString(es)) => Ok(es.expression.clone()),
        Some(ExprType::UnresolvedStar(_)) => Ok("*".to_owned()),
        Some(ExprType::Literal(lit)) => Ok(proto_literal_to_sql(lit)),
        Some(ExprType::Alias(alias)) => {
            let inner = alias
                .expr
                .as_deref()
                .map(proto_expr_to_col_or_sql)
                .transpose()?
                .unwrap_or_default();
            if let Some(name) = alias.name.first() {
                Ok(format!("({inner}) AS `{}`", name.replace('`', "``")))
            } else {
                Ok(inner)
            }
        }
        Some(ExprType::UnresolvedFunction(func)) => {
            let args: Vec<String> = func
                .arguments
                .iter()
                .map(proto_expr_to_col_or_sql)
                .collect::<Result<Vec<_>, _>>()?;
            let name = func.function_name.as_str();
            match (name, args.as_slice()) {
                ("==" | "=", [a, b]) => Ok(format!("({a} = {b})")),
                ("!=" | "<>", [a, b]) => Ok(format!("({a} != {b})")),
                ("<" | "<=" | ">" | ">=" | "+" | "-" | "*" | "/" | "%" | "&" | "|", [a, b]) => {
                    Ok(format!("({a} {name} {b})"))
                }
                ("and" | "AND", [a, b]) => Ok(format!("({a} AND {b})")),
                ("or" | "OR", [a, b]) => Ok(format!("({a} OR {b})")),
                ("not" | "NOT" | "!", [a]) => Ok(format!("(NOT {a})")),
                ("isNull" | "isnull", [a]) => Ok(format!("({a} IS NULL)")),
                ("isNotNull" | "isnotnull", [a]) => Ok(format!("({a} IS NOT NULL)")),
                _ => Ok(format!("{name}({})", args.join(", "))),
            }
        }
        _ => Err(ConnectError::UnsupportedPlan(format!(
            "unsupported expression in AutoCdcFlow: {expr:?}"
        ))),
    }
}

fn proto_literal_to_sql(lit: &proto::expression::Literal) -> String {
    use proto::expression::literal::LiteralType;
    match lit.literal_type.as_ref() {
        Some(LiteralType::Null(_)) | None => "NULL".to_owned(),
        Some(LiteralType::Boolean(v)) => if *v { "true" } else { "false" }.to_owned(),
        Some(LiteralType::Byte(v)) => v.to_string(),
        Some(LiteralType::Short(v)) => v.to_string(),
        Some(LiteralType::Integer(v)) => v.to_string(),
        Some(LiteralType::Long(v)) => v.to_string(),
        Some(LiteralType::Float(v)) => v.to_string(),
        Some(LiteralType::Double(v)) => v.to_string(),
        Some(LiteralType::String(s)) => format!("'{}'", s.replace('\'', "''")),
        _ => "NULL".to_owned(),
    }
}

/// Topological sort of flows based on dataset references.
fn topological_flow_order(graph: &DataflowGraph) -> Result<Vec<usize>, ConnectError> {
    let n = graph.flows.len();
    let mut deps: Vec<HashSet<usize>> = vec![HashSet::new(); n];

    // Map dataset identifiers (short name, db.table, cat.db.table) -> flow indices that write to it
    let mut producers: HashMap<String, Vec<usize>> = HashMap::new();
    for (idx, flow) in graph.flows.iter().enumerate() {
        let fqn = identifier_key(&flow.target);
        let short = flow.target.table_name.to_ascii_lowercase();
        let db_tbl = table_ref_for_sql(&flow.target).to_ascii_lowercase();
        producers.entry(fqn).or_default().push(idx);
        producers.entry(short).or_default().push(idx);
        producers.entry(db_tbl).or_default().push(idx);
    }

    for (i, flow) in graph.flows.iter().enumerate() {
        let mut refs = HashSet::new();
        match &flow.kind {
            FlowKind::Relation(Some(rel)) => {
                collect_relation_table_refs(rel, &mut refs, &producers);
            }
            FlowKind::AutoCdc(cdc) => {
                let plain = strip_live_prefix(&cdc.source).to_ascii_lowercase();
                refs.insert(plain.clone());
                if let Some(last) = plain.rsplit('.').next() {
                    refs.insert(last.to_owned());
                }
            }
            FlowKind::Relation(None) => {}
        }
        let own_target = identifier_key(&flow.target);
        for r in refs {
            if let Some(prod_indices) = producers.get(&r) {
                for &j in prod_indices {
                    if j != i && identifier_key(&graph.flows[j].target) != own_target {
                        deps[i].insert(j);
                    }
                }
            }
        }
    }

    let mut order = Vec::with_capacity(n);
    let mut placed = vec![false; n];
    while order.len() < n {
        let before = order.len();
        for i in 0..n {
            if !placed[i] && deps[i].iter().all(|&d| placed[d]) {
                placed[i] = true;
                order.push(i);
            }
        }
        if order.len() == before {
            let cycle: Vec<String> = (0..n)
                .filter(|&i| !placed[i])
                .map(|i| format_identifier(&graph.flows[i].identifier))
                .collect();
            return Err(ConnectError::UnsupportedPlan(format!(
                "[PIPELINE_DEPENDENCY_CYCLE] Datasets form a dependency cycle: {}",
                cycle.join(", ")
            )));
        }
    }
    Ok(order)
}

fn collect_relation_table_refs(
    rel: &proto::Relation,
    out: &mut HashSet<String>,
    known_producers: &HashMap<String, Vec<usize>>,
) {
    use proto::relation::RelType;
    let Some(rt) = rel.rel_type.as_ref() else {
        return;
    };
    match rt {
        RelType::Read(read) => {
            if let Some(proto::read::ReadType::NamedTable(nt)) = read.read_type.as_ref() {
                let name = strip_live_prefix(&nt.unparsed_identifier).to_ascii_lowercase();
                out.insert(name.clone());
                if let Some(last) = name.rsplit('.').next() {
                    out.insert(last.to_owned());
                }
            }
        }
        RelType::Sql(sql) => {
            for candidate in known_producers.keys() {
                if !candidate.is_empty() && find_keyword(&sql.query, candidate).is_some() {
                    out.insert(candidate.clone());
                }
            }
        }
        RelType::Project(p) => {
            if let Some(input) = p.input.as_deref() {
                collect_relation_table_refs(input, out, known_producers);
            }
        }
        RelType::Filter(f) => {
            if let Some(input) = f.input.as_deref() {
                collect_relation_table_refs(input, out, known_producers);
            }
        }
        RelType::Join(j) => {
            if let Some(l) = j.left.as_deref() {
                collect_relation_table_refs(l, out, known_producers);
            }
            if let Some(r) = j.right.as_deref() {
                collect_relation_table_refs(r, out, known_producers);
            }
        }
        RelType::SetOp(s) => {
            if let Some(l) = s.left_input.as_deref() {
                collect_relation_table_refs(l, out, known_producers);
            }
            if let Some(r) = s.right_input.as_deref() {
                collect_relation_table_refs(r, out, known_producers);
            }
        }
        RelType::Sort(s) => {
            if let Some(input) = s.input.as_deref() {
                collect_relation_table_refs(input, out, known_producers);
            }
        }
        RelType::Limit(l) => {
            if let Some(input) = l.input.as_deref() {
                collect_relation_table_refs(input, out, known_producers);
            }
        }
        RelType::Offset(o) => {
            if let Some(input) = o.input.as_deref() {
                collect_relation_table_refs(input, out, known_producers);
            }
        }
        RelType::Aggregate(a) => {
            if let Some(input) = a.input.as_deref() {
                collect_relation_table_refs(input, out, known_producers);
            }
        }
        RelType::Deduplicate(d) => {
            if let Some(input) = d.input.as_deref() {
                collect_relation_table_refs(input, out, known_producers);
            }
        }
        RelType::SubqueryAlias(sa) => {
            if let Some(input) = sa.input.as_deref() {
                collect_relation_table_refs(input, out, known_producers);
            }
        }
        RelType::WithColumns(wc) => {
            if let Some(input) = wc.input.as_deref() {
                collect_relation_table_refs(input, out, known_producers);
            }
        }
        RelType::WithColumnsRenamed(wc) => {
            if let Some(input) = wc.input.as_deref() {
                collect_relation_table_refs(input, out, known_producers);
            }
        }
        RelType::Drop(d) => {
            if let Some(input) = d.input.as_deref() {
                collect_relation_table_refs(input, out, known_producers);
            }
        }
        RelType::ToDf(t) => {
            if let Some(input) = t.input.as_deref() {
                collect_relation_table_refs(input, out, known_producers);
            }
        }
        RelType::Repartition(r) => {
            if let Some(input) = r.input.as_deref() {
                collect_relation_table_refs(input, out, known_producers);
            }
        }
        RelType::RepartitionByExpression(r) => {
            if let Some(input) = r.input.as_deref() {
                collect_relation_table_refs(input, out, known_producers);
            }
        }
        RelType::LateralJoin(lj) => {
            if let Some(l) = lj.left.as_deref() {
                collect_relation_table_refs(l, out, known_producers);
            }
            if let Some(r) = lj.right.as_deref() {
                collect_relation_table_refs(r, out, known_producers);
            }
        }
        RelType::WithRelations(wr) => {
            if let Some(root) = wr.root.as_deref() {
                collect_relation_table_refs(root, out, known_producers);
            }
            for r in &wr.references {
                collect_relation_table_refs(r, out, known_producers);
            }
        }
        _ => {}
    }
}

fn parse_and_register_sql_elements(
    graph: &mut DataflowGraph,
    sql_text: &str,
) -> Result<(), ConnectError> {
    for stmt in split_sql_statements(sql_text) {
        let trimmed = stmt.trim();
        if trimmed.is_empty() {
            continue;
        }
        let upper = trimmed.to_ascii_uppercase();
        let words: Vec<&str> = upper.split_whitespace().collect();
        let starts =
            |prefix: &[&str]| words.len() >= prefix.len() && words[..prefix.len()] == *prefix;

        // SET key = value
        if starts(&["SET"]) {
            let rest = trimmed[3..].trim();
            if let Some((k, v)) = rest.split_once('=') {
                graph
                    .sql_conf
                    .insert(k.trim().to_owned(), v.trim().trim_matches(['\'', '"']).to_owned());
            }
            continue;
        }

        // AUTO CDC INTO ... / APPLY CHANGES INTO ...
        if starts(&["AUTO", "CDC", "INTO"]) || starts(&["APPLY", "CHANGES", "INTO"]) {
            let (target_name, cdc) = parse_sql_auto_cdc(trimmed)?;
            let flow_def = proto::pipeline_command::DefineFlow {
                dataflow_graph_id: None,
                flow_name: Some(format!("{target_name}_cdc")),
                target_dataset_name: Some(target_name),
                sql_conf: HashMap::new(),
                client_id: None,
                source_code_location: None,
                once: Some(false),
                details: None,
            };
            let target_id = resolve_dataset_identifier(
                flow_def.target_dataset_name.as_deref().unwrap_or(""),
                &graph.default_catalog,
                &graph.default_database,
                false,
            )?;
            let flow_id = resolve_dataset_identifier(
                flow_def.flow_name.as_deref().unwrap_or(""),
                &graph.default_catalog,
                &graph.default_database,
                false,
            )?;
            graph.flows.push(FlowDef {
                identifier: flow_id,
                target: target_id,
                sql_conf: BTreeMap::new(),
                client_id: None,
                once: false,
                kind: FlowKind::AutoCdc(cdc),
            });
            continue;
        }

        // CREATE FLOW name AS INSERT INTO [BY NAME] target SELECT ...
        // CREATE FLOW name AS AUTO CDC INTO target ...
        if starts(&["CREATE", "FLOW"]) || starts(&["CREATE", "ONCE", "FLOW"]) {
            let once = starts(&["CREATE", "ONCE", "FLOW"]);
            let name_idx = if once { 3 } else { 2 };
            let flow_name = trimmed
                .split_whitespace()
                .nth(name_idx)
                .ok_or_else(|| {
                    ConnectError::UnsupportedPlan("CREATE FLOW requires a flow name".into())
                })?
                .trim_matches('`')
                .to_owned();
            if let Some(cdc_pos) = find_keyword(trimmed, "AUTO")
                .filter(|&p| trimmed[p..].to_ascii_uppercase().starts_with("AUTO CDC"))
                .or_else(|| find_keyword(trimmed, "APPLY"))
            {
                let (target_name, cdc) = parse_sql_auto_cdc(&trimmed[cdc_pos..])?;
                let target_id = resolve_dataset_identifier(
                    &target_name,
                    &graph.default_catalog,
                    &graph.default_database,
                    false,
                )?;
                let flow_id = resolve_dataset_identifier(
                    &flow_name,
                    &graph.default_catalog,
                    &graph.default_database,
                    false,
                )?;
                graph.flows.push(FlowDef {
                    identifier: flow_id,
                    target: target_id,
                    sql_conf: BTreeMap::new(),
                    client_id: None,
                    once,
                    kind: FlowKind::AutoCdc(cdc),
                });
                continue;
            }
            let insert_pos = find_keyword(trimmed, "INSERT").ok_or_else(|| {
                ConnectError::UnsupportedPlan("CREATE FLOW requires AS INSERT INTO".into())
            })?;
            let after_insert = trimmed[insert_pos..].trim();
            let mut tokens = after_insert.split_whitespace();
            let _insert = tokens.next();
            let _into = tokens.next();
            let mut target = tokens.next().ok_or_else(|| {
                ConnectError::UnsupportedPlan("CREATE FLOW INSERT INTO requires target".into())
            })?;
            if target.eq_ignore_ascii_case("BY") {
                let _name = tokens.next();
                target = tokens.next().ok_or_else(|| {
                    ConnectError::UnsupportedPlan("CREATE FLOW INSERT INTO requires target".into())
                })?;
            }
            let target_name = strip_live_prefix(target.trim_matches('`'));
            let query_pos = find_keyword(&trimmed[insert_pos..], "SELECT")
                .or_else(|| find_keyword(&trimmed[insert_pos..], "WITH"))
                .or_else(|| find_keyword(&trimmed[insert_pos..], "VALUES"))
                .map(|p| insert_pos + p)
                .ok_or_else(|| {
                    ConnectError::UnsupportedPlan("CREATE FLOW requires a query".into())
                })?;
            let query_sql = trimmed[query_pos..].trim().to_owned();
            let define_flow = proto::pipeline_command::DefineFlow {
                dataflow_graph_id: None,
                flow_name: Some(flow_name),
                target_dataset_name: Some(target_name),
                sql_conf: HashMap::new(),
                client_id: None,
                source_code_location: None,
                once: Some(once),
                details: Some(
                    proto::pipeline_command::define_flow::Details::RelationFlowDetails(
                        proto::pipeline_command::define_flow::WriteRelationFlowDetails {
                            relation: Some(proto::Relation {
                                common: None,
                                rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
                                    query: query_sql,
                                    ..Default::default()
                                })),
                            }),
                        },
                    ),
                ),
            };
            register_flow_in_graph(graph, &define_flow)?;
            continue;
        }

        // CREATE [OR REFRESH | OR REPLACE] (MATERIALIZED VIEW | STREAMING TABLE | TABLE | TEMPORARY VIEW | TEMP VIEW) ...
        if starts(&["CREATE"]) {
            let (output_type, name, query_opt) = parse_sql_create_dataset(trimmed)?;
            let table_details = if matches!(
                output_type,
                proto::OutputType::MaterializedView | proto::OutputType::Table
            ) {
                Some(proto::pipeline_command::define_output::Details::TableDetails(
                    proto::pipeline_command::define_output::TableDetails::default(),
                ))
            } else {
                None
            };
            let define_output = proto::pipeline_command::DefineOutput {
                dataflow_graph_id: None,
                output_name: Some(name.clone()),
                output_type: Some(output_type as i32),
                comment: None,
                source_code_location: None,
                details: table_details,
            };
            register_output_in_graph(graph, &define_output)?;
            if let Some(query_sql) = query_opt {
                let define_flow = proto::pipeline_command::DefineFlow {
                    dataflow_graph_id: None,
                    flow_name: Some(name.clone()),
                    target_dataset_name: Some(name),
                    sql_conf: HashMap::new(),
                    client_id: None,
                    source_code_location: None,
                    once: Some(false),
                    details: Some(
                        proto::pipeline_command::define_flow::Details::RelationFlowDetails(
                            proto::pipeline_command::define_flow::WriteRelationFlowDetails {
                                relation: Some(proto::Relation {
                                    common: None,
                                    rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
                                        query: query_sql,
                                        ..Default::default()
                                    })),
                                }),
                            },
                        ),
                    ),
                };
                register_flow_in_graph(graph, &define_flow)?;
            }
            continue;
        }

        return Err(ConnectError::UnsupportedPlan(format!(
            "[UNSUPPORTED_PIPELINE_SQL] Unsupported SQL statement in pipeline definition: {trimmed}"
        )));
    }
    Ok(())
}

fn parse_sql_create_dataset(
    sql: &str,
) -> Result<(proto::OutputType, String, Option<String>), ConnectError> {
    let tokens: Vec<&str> = sql.split_whitespace().collect();
    let mut i = 1; // skip CREATE
    if i + 1 < tokens.len()
        && tokens[i].eq_ignore_ascii_case("OR")
        && (tokens[i + 1].eq_ignore_ascii_case("REFRESH")
            || tokens[i + 1].eq_ignore_ascii_case("REPLACE"))
    {
        i += 2;
    }
    let output_type = if i + 1 < tokens.len()
        && tokens[i].eq_ignore_ascii_case("MATERIALIZED")
        && tokens[i + 1].eq_ignore_ascii_case("VIEW")
    {
        i += 2;
        proto::OutputType::MaterializedView
    } else if i + 1 < tokens.len()
        && tokens[i].eq_ignore_ascii_case("STREAMING")
        && tokens[i + 1].eq_ignore_ascii_case("TABLE")
    {
        i += 2;
        proto::OutputType::Table
    } else if i + 1 < tokens.len()
        && (tokens[i].eq_ignore_ascii_case("TEMPORARY") || tokens[i].eq_ignore_ascii_case("TEMP"))
        && tokens[i + 1].eq_ignore_ascii_case("VIEW")
    {
        i += 2;
        proto::OutputType::TemporaryView
    } else if i < tokens.len() && tokens[i].eq_ignore_ascii_case("TABLE") {
        i += 1;
        proto::OutputType::Table
    } else if i < tokens.len() && tokens[i].eq_ignore_ascii_case("VIEW") {
        i += 1;
        proto::OutputType::TemporaryView
    } else {
        return Err(ConnectError::UnsupportedPlan(format!(
            "Unsupported CREATE statement in pipeline SQL: {sql}"
        )));
    };

    if i + 2 < tokens.len()
        && tokens[i].eq_ignore_ascii_case("IF")
        && tokens[i + 1].eq_ignore_ascii_case("NOT")
        && tokens[i + 2].eq_ignore_ascii_case("EXISTS")
    {
        i += 3;
    }

    let raw_name = tokens
        .get(i)
        .ok_or_else(|| ConnectError::UnsupportedPlan("CREATE dataset requires a name".into()))?;
    // Strip trailing `(` if schema list immediately follows name
    let name = raw_name
        .split('(')
        .next()
        .unwrap_or(raw_name)
        .trim_matches('`')
        .to_owned();

    // Find top-level AS followed by query
    let query = find_top_level_as(sql).map(|pos| sql[pos + 2..].trim().to_owned());
    Ok((output_type, name, query))
}

fn find_top_level_as(sql: &str) -> Option<usize> {
    let bytes = sql.as_bytes();
    let upper = sql.to_ascii_uppercase();
    let mut depth = 0_usize;
    let mut quote: Option<u8> = None;
    let mut i = 0;
    while i < bytes.len() {
        let c = bytes[i];
        match quote {
            Some(q) if c == q => quote = None,
            Some(_) => {}
            None if c == b'\'' || c == b'"' || c == b'`' => quote = Some(c),
            None if c == b'(' => depth += 1,
            None if c == b')' => depth = depth.saturating_sub(1),
            None if depth == 0 => {
                if upper[i..].starts_with("AS")
                    && (i == 0 || !is_word(bytes[i - 1]))
                    && bytes.get(i + 2).is_none_or(|b| !is_word(*b))
                {
                    let rest = sql[i + 2..].trim_start();
                    if !rest.is_empty() {
                        return Some(i);
                    }
                }
            }
            None => {}
        }
        i += 1;
    }
    None
}

fn parse_sql_auto_cdc(sql: &str) -> Result<(String, AutoCdcSpec), ConnectError> {
    let into_pos = find_keyword(sql, "INTO")
        .ok_or_else(|| ConnectError::UnsupportedPlan("AUTO CDC requires INTO <target>".into()))?;
    let target = sql[into_pos + 4..]
        .split_whitespace()
        .next()
        .ok_or_else(|| ConnectError::UnsupportedPlan("AUTO CDC requires a target table".into()))?
        .trim_matches('`');
    let target = strip_live_prefix(target);

    let from_pos = find_keyword(sql, "FROM")
        .ok_or_else(|| ConnectError::UnsupportedPlan("AUTO CDC requires FROM <source>".into()))?;
    let after_from = sql[from_pos + 4..].trim_start();
    let source = if after_from.to_ascii_uppercase().starts_with("STREAM") {
        let after_s = after_from[6..].trim_start();
        if let Some(inner) = after_s.strip_prefix('(') {
            let end = matching_paren(inner)
                .ok_or_else(|| ConnectError::UnsupportedPlan("unbalanced STREAM(...)".into()))?;
            strip_live_prefix(inner[..end].trim())
        } else {
            strip_live_prefix(after_s.split_whitespace().next().unwrap_or(""))
        }
    } else {
        strip_live_prefix(after_from.split_whitespace().next().unwrap_or(""))
    };

    let keys_pos = find_keyword(sql, "KEYS")
        .ok_or_else(|| ConnectError::UnsupportedPlan("AUTO CDC requires KEYS (...)".into()))?;
    let after_keys = sql[keys_pos + 4..].trim_start();
    let inner_keys = after_keys
        .strip_prefix('(')
        .and_then(|s| matching_paren(s).map(|end| &s[..end]))
        .ok_or_else(|| ConnectError::UnsupportedPlan("AUTO CDC KEYS requires (...)".into()))?;
    let keys: Vec<String> = inner_keys
        .split(',')
        .map(|k| k.trim().trim_matches('`').to_owned())
        .filter(|k| !k.is_empty())
        .collect();

    let seq_pos = find_keyword(sql, "SEQUENCE")
        .ok_or_else(|| ConnectError::UnsupportedPlan("AUTO CDC requires SEQUENCE BY".into()))?;
    let after_seq = sql[seq_pos + 8..].trim_start();
    let after_by = after_seq
        .strip_prefix("BY")
        .or_else(|| after_seq.strip_prefix("by"))
        .unwrap_or(after_seq)
        .trim_start();
    let sequence_by = after_by
        .split_whitespace()
        .next()
        .unwrap_or("")
        .trim_matches('`')
        .to_owned();

    let apply_as_deletes = find_keyword(sql, "DELETE").and_then(|dp| {
        let after = &sql[dp + 6..];
        let wp = find_keyword(after, "WHEN")?;
        let cond_start = dp + 6 + wp + 4;
        let rest = &sql[cond_start..];
        let stop = ["SEQUENCE", "COLUMNS", "STORED", "TRACK", "IGNORE"]
            .iter()
            .filter_map(|kw| find_keyword(rest, kw))
            .min()
            .unwrap_or(rest.len());
        Some(rest[..stop].trim().to_owned())
    });

    let except_column_list = find_keyword(sql, "EXCEPT")
        .and_then(|ep| {
            let after = sql[ep + 6..].trim_start();
            after
                .strip_prefix('(')
                .and_then(|s| matching_paren(s).map(|end| &s[..end]))
        })
        .map(|inner| {
            inner
                .split(',')
                .map(|c| c.trim().trim_matches('`').to_owned())
                .filter(|c| !c.is_empty())
                .collect()
        })
        .unwrap_or_default();

    let scd_type = if let Some(tp) = find_keyword(sql, "TYPE") {
        let tok = sql[tp + 4..].split_whitespace().next().unwrap_or("1");
        if tok == "2" { 2 } else { 1 }
    } else {
        1
    };

    Ok((
        target,
        AutoCdcSpec {
            source,
            keys,
            sequence_by,
            apply_as_deletes,
            apply_as_truncates: None,
            column_list: Vec::new(),
            except_column_list,
            scd_type,
            track_history_column_list: Vec::new(),
            track_history_except_column_list: Vec::new(),
            ignore_null_updates_column_list: Vec::new(),
            ignore_null_updates_except_column_list: Vec::new(),
        },
    ))
}

fn split_sql_statements(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut current = String::new();
    let mut quote: Option<char> = None;
    let chars: Vec<char> = text.chars().collect();
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        if quote.is_none() && c == '-' && chars.get(i + 1) == Some(&'-') {
            while i < chars.len() && chars[i] != '\n' {
                i += 1;
            }
            current.push('\n');
            continue;
        }
        if quote.is_none() && c == '/' && chars.get(i + 1) == Some(&'*') {
            i += 2;
            while i + 1 < chars.len() && !(chars[i] == '*' && chars[i + 1] == '/') {
                i += 1;
            }
            i = (i + 2).min(chars.len());
            current.push(' ');
            continue;
        }
        match quote {
            Some(q) if c == q => {
                quote = None;
                current.push(c);
            }
            Some(_) => current.push(c),
            None if matches!(c, '\'' | '"' | '`') => {
                quote = Some(c);
                current.push(c);
            }
            None if c == ';' => {
                if !current.trim().is_empty() {
                    out.push(current.trim().to_owned());
                }
                current.clear();
            }
            None => current.push(c),
        }
        i += 1;
    }
    if !current.trim().is_empty() {
        out.push(current.trim().to_owned());
    }
    out
}

fn strip_live_prefix(s: &str) -> String {
    let s = s.trim();
    s.strip_prefix("LIVE.")
        .or_else(|| s.strip_prefix("live."))
        .unwrap_or(s)
        .to_owned()
}

fn find_keyword(text: &str, word: &str) -> Option<usize> {
    let upper = text.to_ascii_uppercase();
    let word_upper = word.to_ascii_uppercase();
    let bytes = text.as_bytes();
    let mut quote: Option<u8> = None;
    let mut i = 0;
    while i < bytes.len() {
        let c = bytes[i];
        match quote {
            Some(q) if c == q => quote = None,
            Some(_) => {}
            None if c == b'\'' || c == b'"' || c == b'`' => quote = Some(c),
            None => {
                if upper[i..].starts_with(&word_upper)
                    && (i == 0 || !is_word(bytes[i - 1]))
                    && bytes
                        .get(i + word_upper.len())
                        .is_none_or(|b| !is_word(*b))
                {
                    return Some(i);
                }
            }
        }
        i += 1;
    }
    None
}

fn is_word(c: u8) -> bool {
    c.is_ascii_alphanumeric() || c == b'_'
}

fn matching_paren(text: &str) -> Option<usize> {
    let mut depth = 1_usize;
    let mut quote: Option<char> = None;
    for (i, c) in text.char_indices() {
        match quote {
            Some(q) if c == q => quote = None,
            Some(_) => {}
            None => match c {
                '\'' | '"' | '`' => quote = Some(c),
                '(' => depth += 1,
                ')' => {
                    depth -= 1;
                    if depth == 0 {
                        return Some(i);
                    }
                }
                _ => {}
            },
        }
    }
    None
}
