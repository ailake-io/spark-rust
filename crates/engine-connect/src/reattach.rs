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
}

impl Operation {
    fn new() -> Self {
        Self {
            state: Mutex::default(),
            last_access: Mutex::new(Instant::now()),
            changed: tokio::sync::watch::channel(0).0,
        }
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
        futures::stream::unfold((self, start, changed), move |(operation, index, mut changed)| async move {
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
                    return Some((item, (operation, index + 1, changed)));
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

/// Buffered operations by session and operation id.
#[derive(Clone, Default)]
pub(crate) struct Operations(Arc<Mutex<HashMap<Key, Arc<Operation>>>>);

impl Operations {
    /// Registers a new operation; `None` when the id is taken.
    pub(crate) fn insert(&self, key: Key) -> Option<Arc<Operation>> {
        let mut operations = self.0.lock().ok()?;
        operations.retain(|_, operation| {
            !operation.is_complete()
                || operation.last_access.lock().map(|at| at.elapsed() < DETACHED_TIMEOUT).unwrap_or(false)
        });
        if operations.contains_key(&key) {
            return None;
        }
        let operation = Arc::new(Operation::new());
        operations.insert(key, Arc::clone(&operation));
        Some(operation)
    }

    pub(crate) fn contains(&self, key: &Key) -> bool {
        self.0.lock().map(|operations| operations.contains_key(key)).unwrap_or(false)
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
            None => operations.remove(key).is_some_and(|operation| !operation.is_complete()),
        }
    }

    /// Drops every operation of `session`.
    pub(crate) fn release_session(&self, session: &crate::server::SessionKey) {
        if let Ok(mut operations) = self.0.lock() {
            operations.retain(|(owner, _), _| owner != session);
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
}
