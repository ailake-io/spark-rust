//! Reattachable executions, as Spark Connect's `ExecuteResponseObserver`:
//! the operation runs apart from the RPC that started it, its responses
//! stay buffered until the client releases them, and `ReattachExecute`
//! resumes after the last response the client received.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tonic::Status;

use crate::proto;

type Item = Result<proto::ExecutePlanResponse, Status>;

/// Spark's `spark.connect.execute.reattachable.senderMaxStreamDuration`: a
/// stream with nothing to send ends after this, and the client reattaches
/// (keeping each RPC under the client's deadline).
const MAX_STREAM_WAIT: Duration = Duration::from_secs(120);
/// Spark's `spark.connect.execute.manager.detachedTimeout`: finished
/// operations nobody reads or releases for this long are dropped.
const DETACHED_TIMEOUT: Duration = Duration::from_secs(300);

#[derive(Default)]
struct State {
    /// By position; `None` once released.
    responses: Vec<Option<Item>>,
    ids: Vec<String>,
    complete: bool,
}

pub(crate) struct Operation {
    state: Mutex<State>,
    last_access: Mutex<Instant>,
    changed: tokio::sync::watch::Sender<usize>,
    /// Streams attached now.
    readers: std::sync::atomic::AtomicUsize,
    /// The task running the execution, aborted when it is abandoned.
    task: Mutex<Option<tokio::task::AbortHandle>>,
}

/// Counts an attached stream while it lives.
struct Reader(Arc<Operation>);

impl Reader {
    fn new(operation: Arc<Operation>) -> Self {
        operation.readers.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Self(operation)
    }
}

impl Drop for Reader {
    fn drop(&mut self) {
        self.0.touch();
        self.0.readers.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    }
}

impl Operation {
    fn new() -> Self {
        Self {
            state: Mutex::default(),
            last_access: Mutex::new(Instant::now()),
            changed: tokio::sync::watch::channel(0).0,
            readers: Default::default(),
            task: Mutex::default(),
        }
    }

    /// Records the task running this execution.
    pub(crate) fn set_task(&self, task: tokio::task::AbortHandle) {
        if let Ok(mut slot) = self.task.lock() {
            *slot = Some(task);
        }
    }

    /// Stops the execution if it still runs.
    fn abort(&self) {
        if let Some(task) = self.task.lock().ok().and_then(|mut slot| slot.take()) {
            task.abort();
        }
    }

    /// No stream attached and untouched for [`DETACHED_TIMEOUT`].
    fn abandoned(&self) -> bool {
        self.readers.load(std::sync::atomic::Ordering::SeqCst) == 0
            && self.last_access.lock().map(|at| at.elapsed() >= DETACHED_TIMEOUT).unwrap_or(true)
    }

    fn touch(&self) {
        if let Ok(mut at) = self.last_access.lock() {
            *at = Instant::now();
        }
    }

    /// Appends the execution's responses and marks it complete.
    pub(crate) fn finish(&self, items: Vec<Item>) {
        if let Ok(mut state) = self.state.lock() {
            for item in items {
                state.ids.push(item.as_ref().map(|r| r.response_id.clone()).unwrap_or_default());
                state.responses.push(Some(item));
            }
            state.complete = true;
            self.changed.send_replace(state.responses.len());
        }
    }

    /// Where a (re)attached stream starts: after `last_response_id`, or
    /// at the first response.
    fn start(&self, last_response_id: Option<&str>) -> Result<usize, Status> {
        let state = self.state.lock().map_err(|_| Status::internal("reattach buffer lock is poisoned"))?;
        let start = match last_response_id {
            None => 0,
            Some(id) => match state.ids.iter().position(|known| known == id) {
                Some(index) => index + 1,
                None => {
                    return Err(crate::server::spark_status(
                        tonic::Code::Internal,
                        format!("[INVALID_CURSOR.POSITION_NOT_FOUND] The cursor is invalid. The cursor position id {id} is not found. SQLSTATE: HY109"),
                    ))
                }
            },
        };
        if state.responses.get(start).is_some_and(Option::is_none) {
            let id = last_response_id.unwrap_or_default();
            return Err(crate::server::spark_status(
                tonic::Code::Internal,
                format!("[INVALID_CURSOR.POSITION_NOT_AVAILABLE] The cursor is invalid. The cursor position id {id} is no longer available at index {start}. SQLSTATE: HY109"),
            ));
        }
        Ok(start)
    }

    /// Drops the responses up to and including `response_id`.
    fn release_until(&self, response_id: &str) {
        if let Ok(mut state) = self.state.lock() {
            if let Some(index) = state.ids.iter().position(|id| id == response_id) {
                for slot in &mut state.responses[..=index] {
                    *slot = None;
                }
            }
        }
    }

    fn is_complete(&self) -> bool {
        self.state.lock().map(|state| state.complete).unwrap_or(true)
    }

    /// The responses from `start` as they arrive. Ends after the last one,
    /// or gracefully (no `ResultComplete`) when nothing arrives for
    /// [`MAX_STREAM_WAIT`], so the client reattaches.
    pub(crate) fn stream(
        self: Arc<Self>,
        start: usize,
    ) -> impl tokio_stream::Stream<Item = Item> + Send + 'static {
        let changed = self.changed.subscribe();
        let deadline = tokio::time::Instant::now() + MAX_STREAM_WAIT;
        let reader = Reader::new(self);
        futures::stream::unfold((reader, start, changed), move |(reader, index, mut changed)| async move {
            let operation = Arc::clone(&reader.0);
            loop {
                operation.touch();
                let next = {
                    let state = operation.state.lock().ok()?;
                    match state.responses.get(index) {
                        Some(Some(item)) => Some(item.clone()),
                        // Released under a reader still sending: stop.
                        Some(None) => return None,
                        None if state.complete => return None,
                        None => None,
                    }
                };
                if let Some(item) = next {
                    return Some((item, (reader, index + 1, changed)));
                }
                match tokio::time::timeout_at(deadline, changed.changed()).await {
                    Ok(Ok(())) => continue,
                    _ => return None,
                }
            }
        })
    }
}

type Key = (crate::server::SessionKey, String);

/// Drops abandoned operations (Spark's `detachedTimeout`), stopping the
/// ones still running.
fn sweep(operations: &mut HashMap<Key, Arc<Operation>>) {
    operations.retain(|_, operation| {
        if !operation.abandoned() {
            return true;
        }
        operation.abort();
        false
    });
}

/// Buffered operations by session and operation id.
#[derive(Clone, Default)]
pub(crate) struct Operations(Arc<Mutex<HashMap<Key, Arc<Operation>>>>);

impl Operations {
    /// Registers a new operation; `None` when the id is taken.
    pub(crate) fn insert(&self, key: Key) -> Option<Arc<Operation>> {
        self.start_sweeper();
        let mut operations = self.0.lock().ok()?;
        sweep(&mut operations);
        if operations.contains_key(&key) {
            return None;
        }
        let operation = Arc::new(Operation::new());
        operations.insert(key, Arc::clone(&operation));
        Some(operation)
    }

    /// Sweeps abandoned operations every minute while this registry lives.
    fn start_sweeper(&self) {
        static STARTED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
        let Ok(runtime) = tokio::runtime::Handle::try_current() else { return };
        if STARTED.swap(true, std::sync::atomic::Ordering::SeqCst) {
            return;
        }
        let registry = Arc::downgrade(&self.0);
        runtime.spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(60)).await;
                let Some(registry) = registry.upgrade() else { break };
                let mut operations = match registry.lock() {
                    Ok(operations) => operations,
                    Err(_) => break,
                };
                sweep(&mut operations);
            }
        });
    }

    /// `ReattachExecute`: the stream after `last_response_id`.
    pub(crate) fn reattach(
        &self,
        key: &Key,
        last_response_id: Option<&str>,
    ) -> Result<impl tokio_stream::Stream<Item = Item> + Send + 'static, Status> {
        let operation = self.0.lock().ok().and_then(|operations| operations.get(key).cloned());
        let Some(operation) = operation else {
            return Err(crate::server::spark_status(
                tonic::Code::Internal,
                format!(
                    "[INVALID_HANDLE.OPERATION_NOT_FOUND] The handle {} is invalid. Operation not found. SQLSTATE: HY000",
                    key.1
                ),
            ));
        };
        let start = operation.start(last_response_id)?;
        Ok(operation.stream(start))
    }

    /// `ReleaseExecute`: `until` one response, or (`None`) the whole
    /// operation; returns whether a still running one was released.
    pub(crate) fn release(&self, key: &Key, until: Option<&str>) -> bool {
        let Ok(mut operations) = self.0.lock() else { return false };
        match until {
            Some(id) => {
                if let Some(operation) = operations.get(key) {
                    operation.touch();
                    operation.release_until(id);
                }
                false
            }
            None => operations.remove(key).is_some_and(|operation| {
                operation.abort();
                !operation.is_complete()
            }),
        }
    }

    /// Drops every operation of `session`.
    pub(crate) fn release_session(&self, session: &crate::server::SessionKey) {
        if let Ok(mut operations) = self.0.lock() {
            operations.retain(|(owner, _), operation| {
                if owner == session {
                    operation.abort();
                }
                owner != session
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use tokio_stream::StreamExt;

    fn response(id: &str) -> super::Item {
        Ok(crate::proto::ExecutePlanResponse { response_id: id.into(), ..Default::default() })
    }

    #[tokio::test]
    async fn reattach_resumes_after_the_last_response() {
        let operations = super::Operations::default();
        let key = ((crate::server::SessionOwner::User("u".into(), false), "s".to_owned()), "op".to_owned());
        let operation = operations.insert(key.clone()).expect("new");
        assert!(operations.insert(key.clone()).is_none(), "ids are unique");
        operation.finish(vec![response("a"), response("b"), response("c")]);
        let ids = |stream: Vec<super::Item>| stream.into_iter().map(|r| r.unwrap().response_id).collect::<Vec<_>>();
        let all = operations.reattach(&key, None).unwrap().collect::<Vec<_>>().await;
        assert_eq!(ids(all), ["a", "b", "c"]);
        operations.release(&key, Some("a"));
        let rest = operations.reattach(&key, Some("a")).unwrap().collect::<Vec<_>>().await;
        assert_eq!(ids(rest), ["b", "c"]);
        assert!(operations.reattach(&key, None).is_err(), "released positions are gone");
        assert!(operations.reattach(&key, Some("zz")).is_err());
        operations.release(&key, None);
        let gone = operations.reattach(&key, Some("b")).err().expect("released");
        assert!(gone.message().contains("OPERATION_NOT_FOUND"));
    }

    #[tokio::test]
    async fn attached_streams_keep_an_operation_alive() {
        use std::sync::atomic::Ordering;
        let operation = std::sync::Arc::new(super::Operation::new());
        let stream = std::sync::Arc::clone(&operation).stream(0);
        assert_eq!(operation.readers.load(Ordering::SeqCst), 1);
        assert!(!operation.abandoned());
        drop(stream);
        assert_eq!(operation.readers.load(Ordering::SeqCst), 0);
        let task = tokio::spawn(std::future::pending::<()>());
        operation.set_task(task.abort_handle());
        operation.abort();
        assert!(task.await.unwrap_err().is_cancelled(), "abandoned executions stop");
    }
}
