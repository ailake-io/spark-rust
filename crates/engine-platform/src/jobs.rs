//! Jobs: workflows of tasks in a DAG, scheduled by cron or run on demand,
//! with retries, timeouts, concurrency limits, cancellation, notifications
//! and run history. Served with the Databricks Jobs 2.2 API shapes
//! (`/api/2.2/jobs/...`).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::watch;

use crate::cron::Cron;
use crate::store::{JsonFile, now_ms};

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct JobSettings {
    pub name: String,
    #[serde(default)]
    pub tasks: Vec<TaskSettings>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schedule: Option<Schedule>,
    #[serde(default = "one")]
    pub max_concurrent_runs: usize,
    /// 0 = no limit.
    #[serde(default)]
    pub timeout_seconds: u64,
    #[serde(default)]
    pub parameters: Vec<JobParameter>,
    #[serde(default)]
    pub tags: BTreeMap<String, String>,
    #[serde(default)]
    pub webhook_notifications: Notifications,
}

fn one() -> usize {
    1
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct Schedule {
    pub quartz_cron_expression: String,
    #[serde(default = "utc")]
    pub timezone_id: String,
    /// `UNPAUSED` or `PAUSED`.
    #[serde(default = "unpaused")]
    pub pause_status: String,
}

fn utc() -> String {
    "UTC".into()
}
fn unpaused() -> String {
    "UNPAUSED".into()
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct JobParameter {
    pub name: String,
    #[serde(default)]
    pub default: String,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct Notifications {
    #[serde(default)]
    pub on_start: Vec<Webhook>,
    #[serde(default)]
    pub on_success: Vec<Webhook>,
    #[serde(default)]
    pub on_failure: Vec<Webhook>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct Webhook {
    /// URL that receives a JSON POST.
    pub id: String,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct TaskSettings {
    pub task_key: String,
    #[serde(default)]
    pub depends_on: Vec<TaskDependency>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sql_task: Option<SqlTask>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spark_python_task: Option<PythonTask>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pipeline_task: Option<PipelineTask>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notebook_task: Option<Value>,
    #[serde(default)]
    pub max_retries: u32,
    #[serde(default)]
    pub min_retry_interval_millis: u64,
    #[serde(default)]
    pub timeout_seconds: u64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct TaskDependency {
    pub task_key: String,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct SqlTask {
    /// SQL text, `;`-separated statements allowed.
    #[serde(default)]
    pub query: Option<String>,
    /// Or a file with the SQL.
    #[serde(default)]
    pub file: Option<String>,
    #[serde(default)]
    pub parameters: BTreeMap<String, String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct PythonTask {
    pub python_file: String,
    #[serde(default)]
    pub parameters: Vec<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct PipelineTask {
    pub pipeline_id: String,
    #[serde(default)]
    pub full_refresh: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Job {
    pub job_id: u64,
    pub created_time: i64,
    pub settings: JobSettings,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct RunState {
    /// `QUEUED`, `RUNNING`, `TERMINATED`, `SKIPPED`, `INTERNAL_ERROR`.
    pub life_cycle_state: String,
    /// `SUCCESS`, `FAILED`, `TIMEDOUT`, `CANCELED`, `SKIPPED`, `UPSTREAM_FAILED`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result_state: Option<String>,
    #[serde(default)]
    pub state_message: String,
}

impl RunState {
    fn new(life_cycle_state: &str) -> Self {
        Self {
            life_cycle_state: life_cycle_state.into(),
            result_state: None,
            state_message: String::new(),
        }
    }

    fn done(result: &str, message: impl Into<String>) -> Self {
        Self {
            life_cycle_state: "TERMINATED".into(),
            result_state: Some(result.into()),
            state_message: message.into(),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct TaskRun {
    pub task_key: String,
    pub attempt_number: u32,
    pub state: RunState,
    pub start_time: i64,
    pub end_time: i64,
    #[serde(default)]
    pub output: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Run {
    pub run_id: u64,
    pub job_id: u64,
    pub run_name: String,
    /// `PERIODIC`, `ONE_TIME`.
    pub trigger: String,
    pub state: RunState,
    pub start_time: i64,
    pub end_time: i64,
    pub job_parameters: BTreeMap<String, String>,
    pub tasks: Vec<TaskRun>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct JobsState {
    next_job_id: u64,
    next_run_id: u64,
    jobs: BTreeMap<u64, Job>,
    runs: BTreeMap<u64, Run>,
}

/// How tasks execute: SQL sessions, Python scripts and pipelines.
#[async_trait::async_trait]
pub trait TaskExecutor: Send + Sync {
    /// Run SQL statements; returns a short output summary.
    async fn run_sql(&self, sql: &str) -> Result<String, String>;
    /// Run a pipeline update.
    async fn run_pipeline(&self, pipeline_id: &str, full_refresh: bool) -> Result<String, String>;
    /// Python interpreter and Spark Connect URL (`SPARK_REMOTE`) for scripts.
    fn python(&self) -> (String, Option<String>);
}

#[derive(Clone)]
pub struct Jobs {
    state: Arc<Mutex<JsonFile<JobsState>>>,
    executor: Arc<dyn TaskExecutor>,
    /// Cancel signals of active runs.
    active: Arc<Mutex<HashMap<u64, watch::Sender<bool>>>>,
}

#[derive(Debug)]
pub struct JobsError(pub StatusCode, pub String);

impl IntoResponse for JobsError {
    fn into_response(self) -> Response {
        (
            self.0,
            Json(json!({"error_code": if self.0 == StatusCode::NOT_FOUND {"RESOURCE_DOES_NOT_EXIST"} else {"INVALID_PARAMETER_VALUE"}, "message": self.1})),
        )
            .into_response()
    }
}

fn invalid(message: impl Into<String>) -> JobsError {
    JobsError(StatusCode::BAD_REQUEST, message.into())
}

const MAX_RUNS_KEPT: usize = 5_000;

impl Jobs {
    pub fn open(dir: impl Into<PathBuf>, executor: Arc<dyn TaskExecutor>) -> std::io::Result<Self> {
        let state = JsonFile::open(dir.into().join("jobs.json"))?;
        let jobs = Self {
            state: Arc::new(Mutex::new(state)),
            executor,
            active: Arc::default(),
        };
        // Runs interrupted by a restart did not finish.
        let _ = jobs.update(|s| {
            for run in s.runs.values_mut() {
                if run.state.life_cycle_state != "TERMINATED"
                    && run.state.life_cycle_state != "SKIPPED"
                {
                    run.state = RunState::done("FAILED", "interrupted by a server restart");
                    run.end_time = now_ms();
                }
            }
        });
        Ok(jobs)
    }

    fn read<T>(&self, f: impl FnOnce(&JobsState) -> T) -> T {
        f(self.state.lock().expect("jobs lock").get())
    }

    fn update<T>(&self, f: impl FnOnce(&mut JobsState) -> T) -> std::io::Result<T> {
        let mut file = self.state.lock().expect("jobs lock");
        let mut copy = file.get().clone();
        let value = f(&mut copy);
        file.set(copy)?;
        Ok(value)
    }

    pub fn create(&self, settings: JobSettings) -> Result<u64, JobsError> {
        validate(&settings)?;
        self.update(|s| {
            s.next_job_id += 1;
            let job_id = s.next_job_id;
            s.jobs.insert(
                job_id,
                Job {
                    job_id,
                    created_time: now_ms(),
                    settings,
                },
            );
            job_id
        })
        .map_err(|e| invalid(e.to_string()))
    }

    pub fn reset(&self, job_id: u64, settings: JobSettings) -> Result<(), JobsError> {
        validate(&settings)?;
        self.update(|s| match s.jobs.get_mut(&job_id) {
            Some(job) => {
                job.settings = settings;
                Ok(())
            }
            None => Err(not_found_job(job_id)),
        })
        .map_err(|e| invalid(e.to_string()))?
    }

    pub fn delete(&self, job_id: u64) -> Result<(), JobsError> {
        self.update(|s| {
            s.jobs
                .remove(&job_id)
                .map(drop)
                .ok_or_else(|| not_found_job(job_id))
        })
        .map_err(|e| invalid(e.to_string()))?
    }

    pub fn list(&self) -> Vec<Job> {
        self.read(|s| s.jobs.values().cloned().collect())
    }

    pub fn get(&self, job_id: u64) -> Result<Job, JobsError> {
        self.read(|s| s.jobs.get(&job_id).cloned())
            .ok_or_else(|| not_found_job(job_id))
    }

    pub fn runs(&self, job_id: Option<u64>) -> Vec<Run> {
        self.read(|s| {
            s.runs
                .values()
                .rev()
                .filter(|r| job_id.is_none_or(|id| r.job_id == id))
                .cloned()
                .collect()
        })
    }

    pub fn run(&self, run_id: u64) -> Result<Run, JobsError> {
        self.read(|s| s.runs.get(&run_id).cloned()).ok_or_else(|| {
            JobsError(
                StatusCode::NOT_FOUND,
                format!("Run {run_id} does not exist."),
            )
        })
    }

    /// Next scheduled fire time of a job, if scheduled and not paused.
    pub fn next_fire(&self, job: &Job) -> Option<i64> {
        let schedule = job.settings.schedule.as_ref()?;
        if schedule.pause_status.eq_ignore_ascii_case("PAUSED") {
            return None;
        }
        Cron::parse(&schedule.quartz_cron_expression, &schedule.timezone_id)
            .ok()?
            .next_after(chrono::Utc::now())
            .map(|t| t.timestamp_millis())
    }

    /// Start a run now; returns its id. Respects `max_concurrent_runs`: a run
    /// beyond the limit is recorded as SKIPPED.
    pub fn run_now(
        &self,
        job_id: u64,
        parameters: BTreeMap<String, String>,
        trigger: &str,
    ) -> Result<u64, JobsError> {
        let job = self.get(job_id)?;
        let mut job_parameters: BTreeMap<String, String> = job
            .settings
            .parameters
            .iter()
            .map(|p| (p.name.clone(), p.default.clone()))
            .collect();
        job_parameters.extend(parameters);
        let active = self.read(|s| {
            s.runs
                .values()
                .filter(|r| {
                    r.job_id == job_id
                        && matches!(r.state.life_cycle_state.as_str(), "QUEUED" | "RUNNING")
                })
                .count()
        });
        let skipped = active >= job.settings.max_concurrent_runs.max(1);
        let run_id = self
            .update(|s| {
                s.next_run_id += 1;
                let run_id = s.next_run_id;
                let now = now_ms();
                s.runs.insert(
                    run_id,
                    Run {
                        run_id,
                        job_id,
                        run_name: job.settings.name.clone(),
                        trigger: trigger.into(),
                        state: if skipped {
                            RunState {
                                life_cycle_state: "SKIPPED".into(),
                                result_state: Some("SKIPPED".into()),
                                state_message: "skipped: max_concurrent_runs reached (concurrent)"
                                    .into(),
                            }
                        } else {
                            RunState::new("QUEUED")
                        },
                        start_time: now,
                        end_time: if skipped { now } else { 0 },
                        job_parameters,
                        tasks: Vec::new(),
                    },
                );
                let excess = s.runs.len().saturating_sub(MAX_RUNS_KEPT);
                let old: Vec<u64> = s.runs.keys().take(excess).copied().collect();
                for id in old {
                    s.runs.remove(&id);
                }
                run_id
            })
            .map_err(|e| invalid(e.to_string()))?;
        if !skipped {
            let (cancel, cancelled) = watch::channel(false);
            self.active
                .lock()
                .expect("active lock")
                .insert(run_id, cancel);
            let jobs = self.clone();
            tokio::spawn(async move { jobs.execute(run_id, job, cancelled).await });
        }
        Ok(run_id)
    }

    pub fn cancel(&self, run_id: u64) -> Result<(), JobsError> {
        self.run(run_id)?;
        if let Some(cancel) = self.active.lock().expect("active lock").get(&run_id) {
            let _ = cancel.send(true);
        }
        Ok(())
    }

    fn set_run(&self, run_id: u64, f: impl FnOnce(&mut Run)) {
        let _ = self.update(|s| {
            if let Some(run) = s.runs.get_mut(&run_id) {
                f(run);
            }
        });
    }

    async fn execute(&self, run_id: u64, job: Job, cancelled: watch::Receiver<bool>) {
        self.set_run(run_id, |r| r.state = RunState::new("RUNNING"));
        let parameters = self
            .run(run_id)
            .map(|r| r.job_parameters)
            .unwrap_or_default();
        notify(
            &job.settings.webhook_notifications.on_start,
            &job,
            run_id,
            "RUNNING",
        )
        .await;
        let run = self.run_tasks(run_id, &job, &parameters, cancelled.clone());
        let result = if job.settings.timeout_seconds > 0 {
            match tokio::time::timeout(Duration::from_secs(job.settings.timeout_seconds), run).await
            {
                Ok(result) => result,
                Err(_) => RunState::done(
                    "TIMEDOUT",
                    format!("job exceeded {}s", job.settings.timeout_seconds),
                ),
            }
        } else {
            run.await
        };
        let hooks = if result.result_state.as_deref() == Some("SUCCESS") {
            &job.settings.webhook_notifications.on_success
        } else {
            &job.settings.webhook_notifications.on_failure
        };
        let outcome = result.result_state.clone().unwrap_or_default();
        self.set_run(run_id, |r| {
            r.state = result;
            r.end_time = now_ms();
            for task in &mut r.tasks {
                if task.state.life_cycle_state != "TERMINATED" {
                    task.state = RunState::done("CANCELED", "run ended");
                    task.end_time = r.end_time;
                }
            }
        });
        self.active.lock().expect("active lock").remove(&run_id);
        notify(hooks, &job, run_id, &outcome).await;
    }

    /// Run tasks in dependency order; independent tasks run concurrently.
    async fn run_tasks(
        &self,
        run_id: u64,
        job: &Job,
        parameters: &BTreeMap<String, String>,
        cancelled: watch::Receiver<bool>,
    ) -> RunState {
        let tasks = &job.settings.tasks;
        let mut finished: HashMap<String, bool> = HashMap::new();
        let mut pending: Vec<&TaskSettings> = tasks.iter().collect();
        while !pending.is_empty() {
            if *cancelled.borrow() {
                return RunState::done("CANCELED", "run canceled");
            }
            let (ready, waiting): (Vec<_>, Vec<_>) = pending.into_iter().partition(|t| {
                t.depends_on
                    .iter()
                    .all(|d| finished.contains_key(&d.task_key))
            });
            pending = waiting;
            let mut batch = Vec::new();
            for task in ready {
                if task
                    .depends_on
                    .iter()
                    .any(|d| finished.get(&d.task_key) == Some(&false))
                {
                    let now = now_ms();
                    self.set_run(run_id, |r| {
                        r.tasks.push(TaskRun {
                            task_key: task.task_key.clone(),
                            attempt_number: 0,
                            state: RunState::done("UPSTREAM_FAILED", "an upstream task failed"),
                            start_time: now,
                            end_time: now,
                            output: String::new(),
                        })
                    });
                    finished.insert(task.task_key.clone(), false);
                    continue;
                }
                batch.push(self.run_task(run_id, task, parameters, cancelled.clone()));
            }
            for (key, ok) in futures_util::future::join_all(batch).await {
                finished.insert(key, ok);
            }
        }
        if *cancelled.borrow() {
            RunState::done("CANCELED", "run canceled")
        } else if finished.values().all(|ok| *ok) {
            RunState::done("SUCCESS", "")
        } else {
            RunState::done("FAILED", "one or more tasks failed")
        }
    }

    async fn run_task(
        &self,
        run_id: u64,
        task: &TaskSettings,
        parameters: &BTreeMap<String, String>,
        mut cancelled: watch::Receiver<bool>,
    ) -> (String, bool) {
        let mut attempt = 0;
        loop {
            let start = now_ms();
            let index = self
                .update(|s| {
                    let run = s.runs.get_mut(&run_id)?;
                    run.tasks.push(TaskRun {
                        task_key: task.task_key.clone(),
                        attempt_number: attempt,
                        state: RunState::new("RUNNING"),
                        start_time: start,
                        end_time: 0,
                        output: String::new(),
                    });
                    Some(run.tasks.len() - 1)
                })
                .ok()
                .flatten();
            let work = self.task_body(task, parameters);
            let limited = async {
                if task.timeout_seconds > 0 {
                    tokio::time::timeout(Duration::from_secs(task.timeout_seconds), work)
                        .await
                        .unwrap_or_else(|_| {
                            Err(format!("TIMEDOUT: task exceeded {}s", task.timeout_seconds))
                        })
                } else {
                    work.await
                }
            };
            let result = tokio::select! {
                result = limited => result,
                _ = cancelled.wait_for(|c| *c) => Err("CANCELED: run canceled".into()),
            };
            let (state, ok) = match &result {
                Ok(output) => (RunState::done("SUCCESS", ""), Some(output.clone())),
                Err(error) if error.starts_with("TIMEDOUT") => {
                    (RunState::done("TIMEDOUT", error), None)
                }
                Err(error) if error.starts_with("CANCELED") => {
                    (RunState::done("CANCELED", error), None)
                }
                Err(error) => (RunState::done("FAILED", error), None),
            };
            let result_state = state.result_state.clone().unwrap_or_default();
            if let Some(index) = index {
                self.set_run(run_id, |r| {
                    let task_run = &mut r.tasks[index];
                    task_run.state = state;
                    task_run.end_time = now_ms();
                    task_run.output = ok.clone().unwrap_or_default();
                });
            }
            if ok.is_some() {
                return (task.task_key.clone(), true);
            }
            if result_state == "CANCELED" || attempt >= task.max_retries {
                return (task.task_key.clone(), false);
            }
            attempt += 1;
            // Exponential backoff from min_retry_interval (default 10s), max 5 min.
            let base = if task.min_retry_interval_millis > 0 {
                task.min_retry_interval_millis
            } else {
                10_000
            };
            let wait = (base.saturating_mul(1 << (attempt - 1).min(16))).min(300_000);
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_millis(wait)) => {}
                _ = cancelled.wait_for(|c| *c) => return (task.task_key.clone(), false),
            }
        }
    }

    async fn task_body(
        &self,
        task: &TaskSettings,
        parameters: &BTreeMap<String, String>,
    ) -> Result<String, String> {
        if let Some(sql) = &task.sql_task {
            let text = match (&sql.query, &sql.file) {
                (Some(query), _) => query.clone(),
                (None, Some(file)) => tokio::fs::read_to_string(file)
                    .await
                    .map_err(|e| format!("cannot read {file}: {e}"))?,
                (None, None) => return Err("sql_task needs query or file".into()),
            };
            let mut values = parameters.clone();
            values.extend(sql.parameters.clone());
            return self.executor.run_sql(&substitute(&text, &values)).await;
        }
        if let Some(python) = &task.spark_python_task {
            return self.run_python(python, parameters).await;
        }
        if let Some(pipeline) = &task.pipeline_task {
            return self
                .executor
                .run_pipeline(&pipeline.pipeline_id, pipeline.full_refresh)
                .await;
        }
        if let Some(notebook) = &task.notebook_task {
            return self.run_notebook(notebook, parameters).await;
        }
        Err(format!("task '{}' has no task type", task.task_key))
    }

    /// `notebook_task: {notebook_path, base_parameters}`: the notebook runs
    /// as a Python script (see [`crate::notebook`]). Job parameters override
    /// `base_parameters`, as in Databricks.
    async fn run_notebook(
        &self,
        task: &Value,
        parameters: &BTreeMap<String, String>,
    ) -> Result<String, String> {
        let path = task["notebook_path"]
            .as_str()
            .ok_or("notebook_task needs notebook_path")?;
        let path = ["", ".ipynb", ".py", ".sql"]
            .iter()
            .map(|ext| format!("{path}{ext}"))
            .find(|p| std::path::Path::new(p).is_file())
            .ok_or_else(|| format!("notebook {path} not found (.ipynb, .py or .sql)"))?;
        let text = tokio::fs::read_to_string(&path)
            .await
            .map_err(|e| format!("cannot read {path}: {e}"))?;
        let mut values: BTreeMap<String, String> = task["base_parameters"]
            .as_object()
            .map(|o| {
                o.iter()
                    .map(|(k, v)| {
                        (
                            k.clone(),
                            v.as_str().map_or_else(|| v.to_string(), str::to_owned),
                        )
                    })
                    .collect()
            })
            .unwrap_or_default();
        values.extend(parameters.clone());
        let script = crate::notebook::to_script(&path, &text, &values)?;
        let file = tempfile_path("notebook", "py");
        write_new_private(&file, script.as_bytes())
            .map_err(|e| format!("cannot write notebook script: {e}"))?;
        let result = self
            .run_python(
                &PythonTask {
                    python_file: file.to_string_lossy().into_owned(),
                    parameters: Vec::new(),
                },
                parameters,
            )
            .await;
        let _ = tokio::fs::remove_file(&file).await;
        result
    }

    async fn run_python(
        &self,
        task: &PythonTask,
        parameters: &BTreeMap<String, String>,
    ) -> Result<String, String> {
        let (python, remote) = self.executor.python();
        let mut command = tokio::process::Command::new(python);
        command
            .arg(&task.python_file)
            .args(task.parameters.iter().map(|p| substitute(p, parameters)))
            .kill_on_drop(true)
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped());
        if let Some(remote) = remote {
            command.env("SPARK_REMOTE", remote);
        }
        for (name, value) in parameters {
            command.env(format!("JOB_PARAM_{}", name.to_ascii_uppercase()), value);
        }
        let output = command
            .output()
            .await
            .map_err(|e| format!("cannot start python: {e}"))?;
        let tail = |bytes: &[u8]| {
            let text = String::from_utf8_lossy(bytes);
            let start = text.len().saturating_sub(4000);
            text[text.floor_char_boundary(start)..].to_string()
        };
        if output.status.success() {
            Ok(tail(&output.stdout))
        } else {
            Err(format!(
                "python exited with {}: {}",
                output.status,
                tail(&output.stderr)
            ))
        }
    }

    /// Fire due schedules until `stop`; checks every second.
    pub async fn run_scheduler(self, mut stop: watch::Receiver<bool>) {
        let mut next: HashMap<u64, i64> = HashMap::new();
        loop {
            let now = now_ms();
            let jobs = self.list();
            let ids: HashSet<u64> = jobs.iter().map(|j| j.job_id).collect();
            next.retain(|id, _| ids.contains(id));
            for job in jobs {
                let Some(fire) = self.next_fire_from(&job, next.get(&job.job_id).copied()) else {
                    next.remove(&job.job_id);
                    continue;
                };
                if fire <= now {
                    let _ = self.run_now(job.job_id, BTreeMap::new(), "PERIODIC");
                    next.remove(&job.job_id);
                    // Schedule the following fire after this one.
                    if let Some(following) = self.next_fire_after(&job, fire) {
                        next.insert(job.job_id, following);
                    }
                } else {
                    next.insert(job.job_id, fire);
                }
            }
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                _ = stop.changed() => return,
            }
        }
    }

    fn next_fire_from(&self, job: &Job, known: Option<i64>) -> Option<i64> {
        let schedule = job.settings.schedule.as_ref()?;
        if schedule.pause_status.eq_ignore_ascii_case("PAUSED") {
            return None;
        }
        known.or_else(|| self.next_fire(job))
    }

    fn next_fire_after(&self, job: &Job, after_ms: i64) -> Option<i64> {
        let schedule = job.settings.schedule.as_ref()?;
        let after = chrono::DateTime::from_timestamp_millis(after_ms)?;
        Cron::parse(&schedule.quartz_cron_expression, &schedule.timezone_id)
            .ok()?
            .next_after(after)
            .map(|t| t.timestamp_millis())
    }
}

fn not_found_job(job_id: u64) -> JobsError {
    JobsError(
        StatusCode::NOT_FOUND,
        format!("Job {job_id} does not exist."),
    )
}

fn validate(settings: &JobSettings) -> Result<(), JobsError> {
    if settings.name.trim().is_empty() {
        return Err(invalid("job name is required"));
    }
    let keys: HashSet<&str> = settings.tasks.iter().map(|t| t.task_key.as_str()).collect();
    if keys.len() != settings.tasks.len() {
        return Err(invalid("task_key values must be unique"));
    }
    for task in &settings.tasks {
        for dependency in &task.depends_on {
            if !keys.contains(dependency.task_key.as_str()) {
                return Err(invalid(format!(
                    "task '{}' depends on unknown task '{}'",
                    task.task_key, dependency.task_key
                )));
            }
        }
        let kinds = [
            task.sql_task.is_some(),
            task.spark_python_task.is_some(),
            task.pipeline_task.is_some(),
            task.notebook_task.is_some(),
        ];
        if kinds.iter().filter(|k| **k).count() != 1 {
            return Err(invalid(format!(
                "task '{}' needs exactly one task type",
                task.task_key
            )));
        }
    }
    // Reject dependency cycles.
    let mut done: HashSet<&str> = HashSet::new();
    while done.len() < settings.tasks.len() {
        let before = done.len();
        for task in &settings.tasks {
            if task
                .depends_on
                .iter()
                .all(|d| done.contains(d.task_key.as_str()))
            {
                done.insert(&task.task_key);
            }
        }
        if done.len() == before {
            return Err(invalid("task dependencies form a cycle"));
        }
    }
    if let Some(schedule) = &settings.schedule {
        Cron::parse(&schedule.quartz_cron_expression, &schedule.timezone_id).map_err(invalid)?;
    }
    Ok(())
}

/// `{{job.parameters.x}}`, `{{x}}` and `:x` → value.
fn substitute(text: &str, values: &BTreeMap<String, String>) -> String {
    let mut out = text.to_string();
    for (name, value) in values {
        out = out
            .replace(&format!("{{{{job.parameters.{name}}}}}"), value)
            .replace(&format!("{{{{{name}}}}}"), value);
    }
    out
}

async fn notify(hooks: &[Webhook], job: &Job, run_id: u64, state: &str) {
    for hook in hooks {
        let body = json!({
            "event_type": format!("jobs.{}", state.to_ascii_lowercase()),
            "job_id": job.job_id,
            "job_name": job.settings.name,
            "run_id": run_id,
            "state": state,
        });
        let _ = reqwest::Client::new()
            .post(&hook.id)
            .timeout(Duration::from_secs(10))
            .json(&body)
            .send()
            .await;
    }
}

// ---- REST API (Databricks Jobs 2.2 shapes) --------------------------------

#[derive(Deserialize)]
struct JobId {
    job_id: u64,
}

#[derive(Deserialize)]
struct RunId {
    run_id: u64,
}

#[derive(Deserialize)]
struct ResetBody {
    job_id: u64,
    new_settings: JobSettings,
}

#[derive(Deserialize)]
struct RunNowBody {
    job_id: u64,
    #[serde(default)]
    job_parameters: BTreeMap<String, String>,
}

#[derive(Deserialize)]
struct RunsQuery {
    job_id: Option<u64>,
}

/// Routes mounted at `/api/2.2/jobs`.
pub fn router(jobs: Jobs) -> Router {
    Router::new()
        .route("/create", post(create_job))
        .route("/reset", post(reset_job))
        .route("/delete", post(delete_job))
        .route("/list", get(list_jobs))
        .route("/get", get(get_job))
        .route("/run-now", post(run_now))
        .route("/runs/list", get(list_runs))
        .route("/runs/get", get(get_run))
        .route("/runs/cancel", post(cancel_run))
        .with_state(jobs)
}

fn job_json(jobs: &Jobs, job: &Job) -> Value {
    json!({
        "job_id": job.job_id,
        "created_time": job.created_time,
        "settings": job.settings,
        "next_run_time": jobs.next_fire(job),
    })
}

async fn create_job(
    State(jobs): State<Jobs>,
    Json(settings): Json<JobSettings>,
) -> Result<Json<Value>, JobsError> {
    Ok(Json(json!({"job_id": jobs.create(settings)?})))
}
async fn reset_job(
    State(jobs): State<Jobs>,
    Json(body): Json<ResetBody>,
) -> Result<Json<Value>, JobsError> {
    jobs.reset(body.job_id, body.new_settings)?;
    Ok(Json(json!({})))
}
async fn delete_job(
    State(jobs): State<Jobs>,
    Json(body): Json<JobId>,
) -> Result<Json<Value>, JobsError> {
    jobs.delete(body.job_id)?;
    Ok(Json(json!({})))
}
async fn list_jobs(State(jobs): State<Jobs>) -> Json<Value> {
    let list: Vec<Value> = jobs.list().iter().map(|j| job_json(&jobs, j)).collect();
    Json(json!({"jobs": list}))
}
async fn get_job(
    State(jobs): State<Jobs>,
    Query(q): Query<JobId>,
) -> Result<Json<Value>, JobsError> {
    let job = jobs.get(q.job_id)?;
    Ok(Json(job_json(&jobs, &job)))
}
async fn run_now(
    State(jobs): State<Jobs>,
    Json(body): Json<RunNowBody>,
) -> Result<Json<Value>, JobsError> {
    let run_id = jobs.run_now(body.job_id, body.job_parameters, "ONE_TIME")?;
    Ok(Json(json!({"run_id": run_id})))
}
async fn list_runs(State(jobs): State<Jobs>, Query(q): Query<RunsQuery>) -> Json<Value> {
    Json(json!({"runs": jobs.runs(q.job_id)}))
}
async fn get_run(State(jobs): State<Jobs>, Query(q): Query<RunId>) -> Result<Json<Run>, JobsError> {
    jobs.run(q.run_id).map(Json)
}
async fn cancel_run(
    State(jobs): State<Jobs>,
    Json(body): Json<RunId>,
) -> Result<Json<Value>, JobsError> {
    jobs.cancel(body.run_id)?;
    Ok(Json(json!({})))
}

/// Runs job tasks on Spark sessions from `sessions` (local or on the
/// cluster), pipelines through `pipelines`, Python with `python`.
pub struct SessionTaskExecutor {
    pub sessions: crate::pipelines::SessionFactory,
    pub pipelines: Option<crate::pipelines::Pipelines>,
    pub python: String,
    /// `sc://host:port` given to Python tasks as `SPARK_REMOTE`.
    pub spark_remote: Option<String>,
}

#[async_trait::async_trait]
impl TaskExecutor for SessionTaskExecutor {
    async fn run_sql(&self, sql: &str) -> Result<String, String> {
        let session = (self.sessions)();
        let mut summary = String::new();
        for statement in crate::pipelines::split_statements(sql) {
            let batches = session
                .sql(&statement)
                .await
                .map_err(|e| e.to_string())?
                .collect()
                .await
                .map_err(|e| e.to_string())?;
            let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
            summary = format!("{rows} rows");
        }
        Ok(summary)
    }

    async fn run_pipeline(&self, pipeline_id: &str, full_refresh: bool) -> Result<String, String> {
        let pipelines = self.pipelines.as_ref().ok_or("pipelines are not enabled")?;
        let update = pipelines.run_once(pipeline_id, full_refresh).await?;
        Ok(format!("update {} {}", update.update_id, update.state))
    }

    fn python(&self) -> (String, Option<String>) {
        (self.python.clone(), self.spark_remote.clone())
    }
}

/// Create `path` exclusively (fails if anything, including a symlink, is
/// already there) with owner-only permissions, then write `bytes`.
fn write_new_private(path: &std::path::Path, bytes: &[u8]) -> std::io::Result<()> {
    use std::io::Write;
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    options.open(path)?.write_all(bytes)
}

/// A fresh path in the temp directory (process id + counter + time).
fn tempfile_path(prefix: &str, extension: &str) -> PathBuf {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    std::env::temp_dir().join(format!(
        "spark-rust-{prefix}-{}-{}-{}.{extension}",
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::Relaxed),
        now_ms()
    ))
}
