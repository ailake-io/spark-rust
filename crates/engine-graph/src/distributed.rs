//! Distributed Bulk-Synchronous Parallel (BSP) / Pregel message-passing runtime
//! for vertex-cut partitioned GraphX graphs.
//!
//! Each edge partition executes on its own worker thread (or network node via
//! [`TcpBspTransport`]), applies sender-side combiners before shipping messages
//! to vertex-owner partitions, synchronizes updated vertex attributes back to
//! replica partitions using the vertex routing table, and coordinates superstep
//! barriers until global quiescence or `max_iterations`.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Barrier, Mutex};
use std::time::Duration;

use crate::{
    ActiveDirection, Edge, EdgeTriplet, Graph, GraphError, GraphPartition, PartitionStrategy,
    PartitionedGraph, VertexId,
};

/// Canonical vertex owner partition (matching GraphX HashPartitioner).
pub fn vertex_owner_partition(vertex_id: VertexId, num_partitions: usize) -> usize {
    debug_assert!(num_partitions > 0);
    vertex_id.rem_euclid(num_partitions as i64) as usize
}

/// Wire codec for distributed BSP messages and replicated vertex attributes.
pub trait MessageCodec<T>: Send + Sync {
    fn encode(&self, value: &T) -> Result<Vec<u8>, GraphError>;
    fn decode(&self, bytes: &[u8]) -> Result<T, GraphError>;
}

/// Built-in binary codec for `i64` messages/attributes.
#[derive(Clone, Copy, Debug, Default)]
pub struct I64Codec;

impl MessageCodec<i64> for I64Codec {
    fn encode(&self, value: &i64) -> Result<Vec<u8>, GraphError> {
        Ok(value.to_le_bytes().to_vec())
    }
    fn decode(&self, bytes: &[u8]) -> Result<i64, GraphError> {
        let arr: [u8; 8] = bytes.try_into().map_err(|_| {
            GraphError::DistributedTransport(format!("invalid i64 frame length {}", bytes.len()))
        })?;
        Ok(i64::from_le_bytes(arr))
    }
}

/// Built-in binary codec for `f64` messages/attributes.
#[derive(Clone, Copy, Debug, Default)]
pub struct F64Codec;

impl MessageCodec<f64> for F64Codec {
    fn encode(&self, value: &f64) -> Result<Vec<u8>, GraphError> {
        Ok(value.to_le_bytes().to_vec())
    }
    fn decode(&self, bytes: &[u8]) -> Result<f64, GraphError> {
        let arr: [u8; 8] = bytes.try_into().map_err(|_| {
            GraphError::DistributedTransport(format!("invalid f64 frame length {}", bytes.len()))
        })?;
        Ok(f64::from_le_bytes(arr))
    }
}

/// Built-in binary codec for `(f64, f64)` pairs (e.g. PageRank `(rank, delta)`).
#[derive(Clone, Copy, Debug, Default)]
pub struct F64PairCodec;

impl MessageCodec<(f64, f64)> for F64PairCodec {
    fn encode(&self, value: &(f64, f64)) -> Result<Vec<u8>, GraphError> {
        let mut out = Vec::with_capacity(16);
        out.extend_from_slice(&value.0.to_le_bytes());
        out.extend_from_slice(&value.1.to_le_bytes());
        Ok(out)
    }
    fn decode(&self, bytes: &[u8]) -> Result<(f64, f64), GraphError> {
        if bytes.len() != 16 {
            return Err(GraphError::DistributedTransport(format!(
                "invalid (f64, f64) frame length {}",
                bytes.len()
            )));
        }
        let a = f64::from_le_bytes(bytes[0..8].try_into().expect("8 bytes"));
        let b = f64::from_le_bytes(bytes[8..16].try_into().expect("8 bytes"));
        Ok((a, b))
    }
}

/// Built-in binary codec for `usize` values.
#[derive(Clone, Copy, Debug, Default)]
pub struct UsizeCodec;

impl MessageCodec<usize> for UsizeCodec {
    fn encode(&self, value: &usize) -> Result<Vec<u8>, GraphError> {
        Ok((*value as u64).to_le_bytes().to_vec())
    }
    fn decode(&self, bytes: &[u8]) -> Result<usize, GraphError> {
        let arr: [u8; 8] = bytes.try_into().map_err(|_| {
            GraphError::DistributedTransport(format!("invalid usize frame length {}", bytes.len()))
        })?;
        Ok(u64::from_le_bytes(arr) as usize)
    }
}

/// Built-in JSON codec via `serde_json` for `BTreeMap<VertexId, usize>` (ShortestPaths).
#[derive(Clone, Copy, Debug, Default)]
pub struct DistanceMapCodec;

impl MessageCodec<BTreeMap<VertexId, usize>> for DistanceMapCodec {
    fn encode(&self, value: &BTreeMap<VertexId, usize>) -> Result<Vec<u8>, GraphError> {
        let mut out = Vec::with_capacity(4 + value.len() * 16);
        out.extend_from_slice(&(value.len() as u32).to_le_bytes());
        for (&k, &v) in value {
            out.extend_from_slice(&k.to_le_bytes());
            out.extend_from_slice(&(v as u64).to_le_bytes());
        }
        Ok(out)
    }

    fn decode(&self, bytes: &[u8]) -> Result<BTreeMap<VertexId, usize>, GraphError> {
        if bytes.len() < 4 {
            return Err(GraphError::DistributedTransport(
                "truncated DistanceMap frame".into(),
            ));
        }
        let count = u32::from_le_bytes(bytes[0..4].try_into().expect("4 bytes")) as usize;
        if bytes.len() != 4 + count * 16 {
            return Err(GraphError::DistributedTransport(format!(
                "invalid DistanceMap frame length {}",
                bytes.len()
            )));
        }
        let mut map = BTreeMap::new();
        for i in 0..count {
            let off = 4 + i * 16;
            let k = i64::from_le_bytes(bytes[off..off + 8].try_into().expect("8 bytes"));
            let v = u64::from_le_bytes(bytes[off + 8..off + 16].try_into().expect("8 bytes"));
            map.insert(k, v as usize);
        }
        Ok(map)
    }
}

/// Counters recorded during distributed BSP exchanges.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BspExchangeStats {
    pub frames_sent: u64,
    pub bytes_sent: u64,
    pub supersteps: u64,
}

/// Pluggable all-to-all BSP transport between graph partitions.
pub trait BspTransport: Send + Sync {
    fn num_partitions(&self) -> usize;

    /// Perform one synchronous all-to-all exchange round for `partition_id`.
    ///
    /// `outgoing` maps `dst_partition -> (vertex_id -> serialized_payload)`.
    /// Returns all `(vertex_id, serialized_payload)` entries sent to `partition_id`
    /// from all partitions (including self).
    fn exchange_bytes(
        &self,
        partition_id: usize,
        round: u64,
        outgoing: BTreeMap<usize, Vec<(VertexId, Vec<u8>)>>,
    ) -> Result<Vec<(VertexId, Vec<u8>)>, GraphError>;

    /// Barrier across all partitions with a global boolean reduction (true if
    /// ANY partition reported `local_active == true`).
    fn all_reduce_any_active(&self, partition_id: usize, round: u64, local_active: bool) -> bool;

    fn stats(&self) -> BspExchangeStats;
}

/// Multi-threaded in-process BSP transport with barrier synchronization.
pub struct InProcessBspTransport {
    num_partitions: usize,
    barrier: Barrier,
    /// Mailboxes indexed by `dst_partition`, cleared at end of each round.
    mailboxes: Vec<Mutex<Vec<(VertexId, Vec<u8>)>>>,
    active_votes: Mutex<Vec<bool>>,
    frames_sent: AtomicU64,
    bytes_sent: AtomicU64,
    supersteps: AtomicU64,
}

impl InProcessBspTransport {
    pub fn new(num_partitions: usize) -> Result<Self, GraphError> {
        if num_partitions == 0 {
            return Err(GraphError::InvalidPartitionCount);
        }
        let mailboxes = (0..num_partitions)
            .map(|_| Mutex::new(Vec::new()))
            .collect();
        Ok(Self {
            num_partitions,
            barrier: Barrier::new(num_partitions),
            mailboxes,
            active_votes: Mutex::new(vec![false; num_partitions]),
            frames_sent: AtomicU64::new(0),
            bytes_sent: AtomicU64::new(0),
            supersteps: AtomicU64::new(0),
        })
    }
}

impl BspTransport for InProcessBspTransport {
    fn num_partitions(&self) -> usize {
        self.num_partitions
    }

    fn exchange_bytes(
        &self,
        partition_id: usize,
        _round: u64,
        outgoing: BTreeMap<usize, Vec<(VertexId, Vec<u8>)>>,
    ) -> Result<Vec<(VertexId, Vec<u8>)>, GraphError> {
        for (dst, entries) in outgoing {
            if dst >= self.num_partitions {
                return Err(GraphError::InvalidEdgePartitionIndex {
                    index: dst,
                    partitions: self.num_partitions,
                });
            }
            let bytes: u64 = entries.iter().map(|(_, p)| 12 + p.len() as u64).sum();
            self.frames_sent.fetch_add(1, Ordering::Relaxed);
            self.bytes_sent.fetch_add(bytes, Ordering::Relaxed);
            let mut mbox = self.mailboxes[dst]
                .lock()
                .map_err(|_| GraphError::DistributedTransport("mailbox lock poisoned".into()))?;
            mbox.extend(entries);
        }
        if partition_id == 0 {
            self.supersteps.fetch_add(1, Ordering::Relaxed);
        }
        self.barrier.wait();
        let received = {
            let mut mbox = self.mailboxes[partition_id]
                .lock()
                .map_err(|_| GraphError::DistributedTransport("mailbox lock poisoned".into()))?;
            std::mem::take(&mut *mbox)
        };
        self.barrier.wait();
        Ok(received)
    }

    fn all_reduce_any_active(&self, partition_id: usize, _round: u64, local_active: bool) -> bool {
        if let Ok(mut votes) = self.active_votes.lock() {
            votes[partition_id] = local_active;
        }
        self.barrier.wait();
        let any = self
            .active_votes
            .lock()
            .map(|votes| votes.iter().any(|&v| v))
            .unwrap_or(false);
        self.barrier.wait();
        any
    }

    fn stats(&self) -> BspExchangeStats {
        BspExchangeStats {
            frames_sent: self.frames_sent.load(Ordering::Relaxed),
            bytes_sent: self.bytes_sent.load(Ordering::Relaxed),
            supersteps: self.supersteps.load(Ordering::Relaxed),
        }
    }
}

/// Real networked TCP BSP transport for one worker partition (can run across
/// separate processes or hosts).
///
/// Wire frame format (little-endian):
/// `[magic: b"SRGX"] [round: u64] [src_partition: u32] [flags: u8] [count: u32]`
/// followed by `count` entries of `[vertex_id: i64] [payload_len: u32] [payload: bytes]`.
pub struct TcpBspTransport {
    partition_id: usize,
    listener: TcpListener,
    peers: Vec<SocketAddr>,
    timeout: Duration,
    frames_sent: AtomicU64,
    bytes_sent: AtomicU64,
    supersteps: AtomicU64,
}

const TCP_FRAME_MAGIC: &[u8; 4] = b"SRGX";

impl TcpBspTransport {
    pub fn new(
        partition_id: usize,
        listener: TcpListener,
        peers: Vec<SocketAddr>,
    ) -> Result<Self, GraphError> {
        if peers.is_empty() || partition_id >= peers.len() {
            return Err(GraphError::InvalidPartitionCount);
        }
        Ok(Self {
            partition_id,
            listener,
            peers,
            timeout: Duration::from_secs(10),
            frames_sent: AtomicU64::new(0),
            bytes_sent: AtomicU64::new(0),
            supersteps: AtomicU64::new(0),
        })
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout.max(Duration::from_millis(50));
        self
    }

    pub fn local_addr(&self) -> Result<SocketAddr, GraphError> {
        self.listener
            .local_addr()
            .map_err(|e| GraphError::DistributedTransport(format!("local_addr: {e}")))
    }

    fn encode_frame(
        round: u64,
        src_partition: u32,
        flag: u8,
        entries: &[(VertexId, Vec<u8>)],
    ) -> Vec<u8> {
        let total_payload: usize = entries.iter().map(|(_, b)| 12 + b.len()).sum();
        let mut buf = Vec::with_capacity(21 + total_payload);
        buf.extend_from_slice(TCP_FRAME_MAGIC);
        buf.extend_from_slice(&round.to_le_bytes());
        buf.extend_from_slice(&src_partition.to_le_bytes());
        buf.push(flag);
        buf.extend_from_slice(&(entries.len() as u32).to_le_bytes());
        for (vid, payload) in entries {
            buf.extend_from_slice(&vid.to_le_bytes());
            buf.extend_from_slice(&(payload.len() as u32).to_le_bytes());
            buf.extend_from_slice(payload);
        }
        buf
    }

    fn read_frame(stream: &mut TcpStream) -> Result<(u64, u32, u8, Vec<(VertexId, Vec<u8>)>), GraphError> {
        let mut hdr = [0u8; 21];
        stream
            .read_exact(&mut hdr)
            .map_err(|e| GraphError::DistributedTransport(format!("tcp read header: {e}")))?;
        if &hdr[0..4] != TCP_FRAME_MAGIC {
            return Err(GraphError::DistributedTransport(
                "invalid TCP BSP frame magic".into(),
            ));
        }
        let round = u64::from_le_bytes(hdr[4..12].try_into().expect("8 bytes"));
        let src = u32::from_le_bytes(hdr[12..16].try_into().expect("4 bytes"));
        let flag = hdr[16];
        let count = u32::from_le_bytes(hdr[17..21].try_into().expect("4 bytes")) as usize;
        let mut entries = Vec::with_capacity(count);
        for _ in 0..count {
            let mut item_hdr = [0u8; 12];
            stream
                .read_exact(&mut item_hdr)
                .map_err(|e| GraphError::DistributedTransport(format!("tcp read item: {e}")))?;
            let vid = i64::from_le_bytes(item_hdr[0..8].try_into().expect("8 bytes"));
            let len = u32::from_le_bytes(item_hdr[8..12].try_into().expect("4 bytes")) as usize;
            let mut payload = vec![0u8; len];
            stream
                .read_exact(&mut payload)
                .map_err(|e| GraphError::DistributedTransport(format!("tcp read payload: {e}")))?;
            entries.push((vid, payload));
        }
        Ok((round, src, flag, entries))
    }

    fn send_to_peer(addr: SocketAddr, frame: &[u8], timeout: Duration) -> Result<(), GraphError> {
        let mut stream = TcpStream::connect_timeout(&addr, timeout)
            .map_err(|e| GraphError::DistributedTransport(format!("tcp connect {addr}: {e}")))?;
        let _ = stream.set_write_timeout(Some(timeout));
        stream
            .write_all(frame)
            .map_err(|e| GraphError::DistributedTransport(format!("tcp write {addr}: {e}")))?;
        stream
            .flush()
            .map_err(|e| GraphError::DistributedTransport(format!("tcp flush {addr}: {e}")))?;
        Ok(())
    }

    fn accept_with_timeout(
        listener: &TcpListener,
        timeout: Duration,
    ) -> Result<TcpStream, GraphError> {
        let deadline = std::time::Instant::now() + timeout;
        listener
            .set_nonblocking(true)
            .map_err(|e| GraphError::DistributedTransport(format!("tcp nonblocking: {e}")))?;
        loop {
            match listener.accept() {
                Ok((stream, _)) => {
                    let _ = stream.set_nonblocking(false);
                    let _ = stream.set_read_timeout(Some(timeout));
                    return Ok(stream);
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    if std::time::Instant::now() >= deadline {
                        return Err(GraphError::DistributedTransport(format!(
                            "tcp accept timed out after {}ms waiting for peer",
                            timeout.as_millis()
                        )));
                    }
                    std::thread::sleep(Duration::from_millis(5));
                }
                Err(e) => {
                    return Err(GraphError::DistributedTransport(format!(
                        "tcp accept: {e}"
                    )));
                }
            }
        }
    }

    /// Execute one real TCP all-to-all round between this worker and all `peers`.
    pub fn exchange_round_tcp(
        &self,
        round: u64,
        flag: u8,
        mut outgoing: BTreeMap<usize, Vec<(VertexId, Vec<u8>)>>,
    ) -> Result<(Vec<(VertexId, Vec<u8>)>, bool), GraphError> {
        let num_peers = self.peers.len();
        let mut local_inbox = outgoing.remove(&self.partition_id).unwrap_or_default();
        let mut any_flag = flag != 0;

        let peers_to_send: Vec<(SocketAddr, Vec<u8>)> = (0..num_peers)
            .filter(|&dst| dst != self.partition_id)
            .map(|dst| {
                let entries = outgoing.remove(&dst).unwrap_or_default();
                let frame = Self::encode_frame(round, self.partition_id as u32, flag, &entries);
                (self.peers[dst], frame)
            })
            .collect();

        let expected_incoming = num_peers - 1;
        let frames_sent = &self.frames_sent;
        let bytes_sent = &self.bytes_sent;
        let listener = &self.listener;
        let timeout = self.timeout;

        let (send_res, recv_res) = std::thread::scope(|scope| {
            let sender = scope.spawn(move || -> Result<(), GraphError> {
                for (addr, frame) in peers_to_send {
                    frames_sent.fetch_add(1, Ordering::Relaxed);
                    bytes_sent.fetch_add(frame.len() as u64, Ordering::Relaxed);
                    Self::send_to_peer(addr, &frame, timeout)?;
                }
                Ok(())
            });
            let receiver = scope.spawn(move || -> Result<(Vec<(VertexId, Vec<u8>)>, bool), GraphError> {
                let mut inbox = Vec::new();
                let mut remote_flag = false;
                for _ in 0..expected_incoming {
                    let mut stream = Self::accept_with_timeout(listener, timeout)?;
                    let (_r, _src, f, entries) = Self::read_frame(&mut stream)?;
                    if f != 0 {
                        remote_flag = true;
                    }
                    inbox.extend(entries);
                }
                Ok((inbox, remote_flag))
            });
            (
                sender
                    .join()
                    .map_err(|_| GraphError::DistributedTransport("tcp sender panicked".into()))
                    .and_then(|r| r),
                receiver
                    .join()
                    .map_err(|_| GraphError::DistributedTransport("tcp receiver panicked".into()))
                    .and_then(|r| r),
            )
        });

        send_res?;
        let (remote_inbox, remote_flag) = recv_res?;
        local_inbox.extend(remote_inbox);
        any_flag |= remote_flag;
        if self.partition_id == 0 {
            self.supersteps.fetch_add(1, Ordering::Relaxed);
        }
        Ok((local_inbox, any_flag))
    }

    pub fn stats(&self) -> BspExchangeStats {
        BspExchangeStats {
            frames_sent: self.frames_sent.load(Ordering::Relaxed),
            bytes_sent: self.bytes_sent.load(Ordering::Relaxed),
            supersteps: self.supersteps.load(Ordering::Relaxed),
        }
    }
}

/// Endpoint descriptor for a cluster worker participating in GraphX BSP/Pregel.
///
/// Maps directly from Ballista scheduler worker records (`host`, `bsp_port`) so
/// GraphX partitions can run across multiple distinct hosts.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BspWorkerEndpoint {
    pub worker_id: String,
    pub host: String,
    pub bsp_port: u16,
}

impl BspWorkerEndpoint {
    pub fn new(worker_id: impl Into<String>, host: impl Into<String>, bsp_port: u16) -> Self {
        Self {
            worker_id: worker_id.into(),
            host: host.into(),
            bsp_port,
        }
    }

    /// Resolve `host:bsp_port` into a [`SocketAddr`].
    pub fn resolve_addr(&self) -> Result<SocketAddr, GraphError> {
        use std::net::ToSocketAddrs;
        let target = format!("{}:{}", self.host, self.bsp_port);
        target
            .to_socket_addrs()
            .map_err(|e| GraphError::DistributedTransport(format!("resolve {target}: {e}")))?
            .next()
            .ok_or_else(|| GraphError::DistributedTransport(format!("no address for {target}")))
    }
}

/// Partition-to-worker placement produced from scheduler worker metadata.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BspClusterPlacement {
    pub partition_workers: Vec<BspWorkerEndpoint>,
    pub peer_addrs: Vec<SocketAddr>,
}

/// Compute round-robin partition placement across Ballista scheduler workers.
pub fn plan_cluster_placement(
    workers: &[BspWorkerEndpoint],
    num_partitions: usize,
) -> Result<BspClusterPlacement, GraphError> {
    if workers.is_empty() || num_partitions == 0 {
        return Err(GraphError::InvalidPartitionCount);
    }
    let mut partition_workers = Vec::with_capacity(num_partitions);
    let mut peer_addrs = Vec::with_capacity(num_partitions);
    for pid in 0..num_partitions {
        let base = &workers[pid % workers.len()];
        let port_offset = (pid / workers.len()) as u16;
        let endpoint = BspWorkerEndpoint {
            worker_id: base.worker_id.clone(),
            host: base.host.clone(),
            bsp_port: if base.bsp_port == 0 {
                0
            } else {
                base.bsp_port.saturating_add(port_offset)
            },
        };
        let addr = endpoint.resolve_addr()?;
        partition_workers.push(endpoint);
        peer_addrs.push(addr);
    }
    Ok(BspClusterPlacement {
        partition_workers,
        peer_addrs,
    })
}

/// A cluster of `P` TCP BSP worker endpoints bound on local or multi-host sockets.
pub struct TcpBspCluster {
    workers: Vec<TcpBspTransport>,
    barrier: Barrier,
}

impl TcpBspCluster {
    /// Bind `num_partitions` real TCP worker sockets on `127.0.0.1:0`.
    pub fn bind_local(num_partitions: usize) -> Result<Self, GraphError> {
        let addrs: Vec<SocketAddr> = (0..num_partitions)
            .map(|_| SocketAddr::from(([127, 0, 0, 1], 0)))
            .collect();
        Self::bind_hosts(&addrs, None)
    }

    /// Bind TCP worker sockets on explicit bind addresses (supporting distinct
    /// hosts/interfaces) and optional advertised peer addresses (for NAT/multi-host).
    pub fn bind_hosts(
        bind_addrs: &[SocketAddr],
        advertised_peers: Option<Vec<SocketAddr>>,
    ) -> Result<Self, GraphError> {
        let num_partitions = bind_addrs.len();
        if num_partitions == 0 {
            return Err(GraphError::InvalidPartitionCount);
        }
        let mut listeners = Vec::with_capacity(num_partitions);
        let mut bound_addrs = Vec::with_capacity(num_partitions);
        for &bind_addr in bind_addrs {
            let listener = TcpListener::bind(bind_addr).map_err(|e| {
                GraphError::DistributedTransport(format!("tcp bind {bind_addr}: {e}"))
            })?;
            let addr = listener.local_addr().map_err(|e| {
                GraphError::DistributedTransport(format!("tcp local_addr: {e}"))
            })?;
            listeners.push(listener);
            bound_addrs.push(addr);
        }
        let peers = match advertised_peers {
            Some(adv) => {
                if adv.len() != num_partitions {
                    return Err(GraphError::InvalidPartitionCount);
                }
                adv
            }
            None => bound_addrs,
        };
        let workers = listeners
            .into_iter()
            .enumerate()
            .map(|(pid, listener)| TcpBspTransport::new(pid, listener, peers.clone()))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self {
            workers,
            barrier: Barrier::new(num_partitions),
        })
    }

    /// Bind a cluster directly from scheduler-discovered [`BspWorkerEndpoint`]s.
    pub fn from_scheduler_workers(
        workers: &[BspWorkerEndpoint],
        num_partitions: usize,
    ) -> Result<(Self, BspClusterPlacement), GraphError> {
        let placement = plan_cluster_placement(workers, num_partitions)?;
        let cluster = Self::bind_hosts(&placement.peer_addrs, None)?;
        let actual = cluster.peer_addrs();
        let resolved = BspClusterPlacement {
            partition_workers: placement.partition_workers,
            peer_addrs: actual,
        };
        Ok((cluster, resolved))
    }

    pub fn peer_addrs(&self) -> Vec<SocketAddr> {
        self.workers
            .iter()
            .filter_map(|w| w.local_addr().ok())
            .collect()
    }
}

impl BspTransport for TcpBspCluster {
    fn num_partitions(&self) -> usize {
        self.workers.len()
    }

    fn exchange_bytes(
        &self,
        partition_id: usize,
        round: u64,
        outgoing: BTreeMap<usize, Vec<(VertexId, Vec<u8>)>>,
    ) -> Result<Vec<(VertexId, Vec<u8>)>, GraphError> {
        self.barrier.wait();
        let (inbox, _) = self.workers[partition_id].exchange_round_tcp(round, 0, outgoing)?;
        self.barrier.wait();
        Ok(inbox)
    }

    fn all_reduce_any_active(&self, partition_id: usize, round: u64, local_active: bool) -> bool {
        self.barrier.wait();
        let res = self.workers[partition_id]
            .exchange_round_tcp(round, u8::from(local_active), BTreeMap::new())
            .map(|(_, any)| any)
            .unwrap_or(false);
        self.barrier.wait();
        res
    }

    fn stats(&self) -> BspExchangeStats {
        let mut total = BspExchangeStats::default();
        for w in &self.workers {
            let s = w.stats();
            total.frames_sent += s.frames_sent;
            total.bytes_sent += s.bytes_sent;
            total.supersteps = total.supersteps.max(s.supersteps);
        }
        total
    }
}

/// Build the vertex-to-replica-partitions routing table from a partitioned graph.
fn build_replica_routing<V, E>(
    partitions: &[GraphPartition<V, E>],
) -> BTreeMap<VertexId, Vec<usize>> {
    let mut routing: BTreeMap<VertexId, Vec<usize>> = BTreeMap::new();
    for (pid, part) in partitions.iter().enumerate() {
        for &vid in part.vertices().keys() {
            routing.entry(vid).or_default().push(pid);
        }
    }
    routing
}

impl<V, E> PartitionedGraph<V, E> {
    /// Distributed `aggregateMessages` across all partitions using `transport`.
    ///
    /// Each edge partition evaluates `send` in parallel on its own edges,
    /// applies sender-side `merge` combiners per `(owner_partition, vertex_id)`,
    /// exchanges combined messages over `transport`, and applies receiver-side
    /// `merge` on each vertex's canonical owner partition.
    pub fn distributed_aggregate_messages<M, SendFn, MergeFn, Codec>(
        &self,
        transport: &dyn BspTransport,
        codec: &Codec,
        send: SendFn,
        merge: MergeFn,
    ) -> Result<BTreeMap<VertexId, M>, GraphError>
    where
        V: Sync,
        E: Sync,
        M: Send,
        SendFn: Fn(EdgeTriplet<'_, V, E>) -> Vec<(VertexId, M)> + Sync,
        MergeFn: Fn(M, M) -> M + Sync,
        Codec: MessageCodec<M>,
    {
        let num_parts = self.num_partitions();
        if num_parts == 0 || transport.num_partitions() != num_parts {
            return Err(GraphError::InvalidPartitionCount);
        }
        let all_vertices: BTreeSet<VertexId> = self
            .partitions()
            .iter()
            .flat_map(|p| p.vertices().keys().copied())
            .collect();

        let partial_results: Vec<Result<BTreeMap<VertexId, M>, GraphError>> =
            std::thread::scope(|scope| {
                let mut handles = Vec::with_capacity(num_parts);
                for pid in 0..num_parts {
                    let part = self.partition(pid);
                    let all_vertices = &all_vertices;
                    let send = &send;
                    let merge = &merge;
                    handles.push(scope.spawn(move || -> Result<BTreeMap<VertexId, M>, GraphError> {
                        // Sender-side combiner per (owner_partition, vertex_id)
                        let mut per_dst: BTreeMap<usize, BTreeMap<VertexId, M>> = BTreeMap::new();
                        for edge in part.edges() {
                            let (Some(src_attr), Some(dst_attr)) = (
                                part.vertices().get(&edge.src_id),
                                part.vertices().get(&edge.dst_id),
                            ) else {
                                continue;
                            };
                            let triplet = EdgeTriplet {
                                src_id: edge.src_id,
                                src_attr,
                                dst_id: edge.dst_id,
                                dst_attr,
                                edge_attr: &edge.attr,
                            };
                            for (target, msg) in send(triplet) {
                                if !all_vertices.contains(&target) {
                                    continue;
                                }
                                let owner = vertex_owner_partition(target, num_parts);
                                let bucket = per_dst.entry(owner).or_default();
                                match bucket.remove(&target) {
                                    Some(existing) => {
                                        bucket.insert(target, merge(existing, msg));
                                    }
                                    None => {
                                        bucket.insert(target, msg);
                                    }
                                }
                            }
                        }
                        let mut outgoing: BTreeMap<usize, Vec<(VertexId, Vec<u8>)>> =
                            BTreeMap::new();
                        for (dst, map) in per_dst {
                            let mut items = Vec::with_capacity(map.len());
                            for (vid, msg) in map {
                                items.push((vid, codec.encode(&msg)?));
                            }
                            outgoing.insert(dst, items);
                        }
                        let inbox = transport.exchange_bytes(pid, 0, outgoing)?;
                        let mut merged: BTreeMap<VertexId, M> = BTreeMap::new();
                        for (vid, bytes) in inbox {
                            let msg = codec.decode(&bytes)?;
                            match merged.remove(&vid) {
                                Some(existing) => {
                                    merged.insert(vid, merge(existing, msg));
                                }
                                None => {
                                    merged.insert(vid, msg);
                                }
                            }
                        }
                        Ok(merged)
                    }));
                }
                handles
                    .into_iter()
                    .map(|h| {
                        h.join().map_err(|_| {
                            GraphError::DistributedTransport("worker thread panicked".into())
                        })?
                    })
                    .collect()
            });

        let mut global = BTreeMap::new();
        for part in partial_results {
            global.extend(part?);
        }
        Ok(global)
    }

    /// Distributed Bulk-Synchronous Parallel Pregel over `transport`.
    ///
    /// - Each vertex is owned by `vertex_owner_partition(vid, P)` and replicated
    ///   to edge partitions listed in the routing table.
    /// - Every superstep:
    ///   1. Edge partitions evaluate `send_message` in parallel on active edges,
    ///      combine locally, and ship messages to owner partitions via `transport`.
    ///   2. Owner partitions merge incoming messages, run `vertex_program` on
    ///      vertices receiving messages, and ship updated vertex values back to
    ///      all replica partitions via `transport`.
    ///   3. Global active-vertex reduction (`all_reduce_any_active`) detects
    ///      convergence without collecting the graph onto a single node.
    #[allow(clippy::too_many_arguments)]
    pub fn distributed_pregel<M, VProg, SendMsg, MergeMsg, VCodec, MCodec>(
        &self,
        transport: &dyn BspTransport,
        vertex_codec: &VCodec,
        msg_codec: &MCodec,
        initial_message: M,
        max_iterations: i32,
        active_direction: ActiveDirection,
        vertex_program: VProg,
        send_message: SendMsg,
        merge_message: MergeMsg,
    ) -> Result<Graph<V, E>, GraphError>
    where
        V: Clone + Send + Sync,
        E: Clone + Send + Sync,
        M: Clone + Send + Sync,
        VProg: Fn(VertexId, &V, &M) -> V + Sync,
        SendMsg: Fn(EdgeTriplet<'_, V, E>) -> Vec<(VertexId, M)> + Sync,
        MergeMsg: Fn(M, M) -> M + Sync,
        VCodec: MessageCodec<V>,
        MCodec: MessageCodec<M>,
    {
        if max_iterations <= 0 {
            return Err(GraphError::InvalidPregelIterationCount(max_iterations));
        }
        let num_parts = self.num_partitions();
        if num_parts == 0 || transport.num_partitions() != num_parts {
            return Err(GraphError::InvalidPartitionCount);
        }
        let routing = build_replica_routing(self.partitions());
        let all_vertices: BTreeSet<VertexId> = routing.keys().copied().collect();

        // Build canonical owned vertex map per owner partition (handles isolated vertices too).
        let mut owned_init: Vec<BTreeMap<VertexId, V>> = vec![BTreeMap::new(); num_parts];
        for part in self.partitions() {
            for (&vid, val) in part.vertices() {
                let owner = vertex_owner_partition(vid, num_parts);
                owned_init[owner]
                    .entry(vid)
                    .or_insert_with(|| vertex_program(vid, val, &initial_message));
            }
        }
        let initial_replicas_all: BTreeMap<VertexId, V> = owned_init
            .iter()
            .flat_map(|m| m.iter().map(|(&k, v)| (k, v.clone())))
            .collect();

        let worker_results: Vec<Result<BTreeMap<VertexId, V>, GraphError>> =
            std::thread::scope(|scope| {
                let mut handles = Vec::with_capacity(num_parts);
                for (pid, owned_vertices_init) in owned_init.into_iter().enumerate() {
                    let part = self.partition(pid);
                    let routing = &routing;
                    let all_vertices = &all_vertices;
                    let vertex_program = &vertex_program;
                    let send_message = &send_message;
                    let merge_message = &merge_message;
                    let initial_replicas: BTreeMap<VertexId, V> = part
                        .vertices()
                        .keys()
                        .filter_map(|vid| {
                            initial_replicas_all
                                .get(vid)
                                .map(|val| (*vid, val.clone()))
                        })
                        .collect();

                    handles.push(scope.spawn(move || -> Result<BTreeMap<VertexId, V>, GraphError> {
                        let mut owned = owned_vertices_init;
                        let mut replicas = initial_replicas;
                        let mut active: BTreeSet<VertexId> =
                            replicas.keys().copied().collect();
                        let mut round = 0u64;

                        for _iter in 0..(max_iterations as usize) {
                            // Phase 1: generate + locally combine messages for active triplets
                            let mut per_dst: BTreeMap<usize, BTreeMap<VertexId, M>> =
                                BTreeMap::new();
                            for edge in part.edges() {
                                let src_active = active.contains(&edge.src_id);
                                let dst_active = active.contains(&edge.dst_id);
                                let should_send = match active_direction {
                                    ActiveDirection::Out => src_active,
                                    ActiveDirection::In => dst_active,
                                    ActiveDirection::Either => src_active || dst_active,
                                    ActiveDirection::Both => src_active && dst_active,
                                };
                                if !should_send {
                                    continue;
                                }
                                let (Some(src_attr), Some(dst_attr)) =
                                    (replicas.get(&edge.src_id), replicas.get(&edge.dst_id))
                                else {
                                    continue;
                                };
                                let triplet = EdgeTriplet {
                                    src_id: edge.src_id,
                                    src_attr,
                                    dst_id: edge.dst_id,
                                    dst_attr,
                                    edge_attr: &edge.attr,
                                };
                                for (target, msg) in send_message(triplet) {
                                    if !all_vertices.contains(&target) {
                                        continue;
                                    }
                                    let owner = vertex_owner_partition(target, num_parts);
                                    let bucket = per_dst.entry(owner).or_default();
                                    match bucket.remove(&target) {
                                        Some(existing) => {
                                            bucket.insert(target, merge_message(existing, msg));
                                        }
                                        None => {
                                            bucket.insert(target, msg);
                                        }
                                    }
                                }
                            }

                            let mut outgoing_msgs: BTreeMap<usize, Vec<(VertexId, Vec<u8>)>> =
                                BTreeMap::new();
                            for (dst, map) in per_dst {
                                let mut items = Vec::with_capacity(map.len());
                                for (vid, msg) in map {
                                    items.push((vid, msg_codec.encode(&msg)?));
                                }
                                outgoing_msgs.insert(dst, items);
                            }

                            // Exchange messages across workers to vertex owners
                            let inbox = transport.exchange_bytes(pid, round, outgoing_msgs)?;
                            round += 1;

                            let mut received: BTreeMap<VertexId, M> = BTreeMap::new();
                            for (vid, bytes) in inbox {
                                let msg = msg_codec.decode(&bytes)?;
                                match received.remove(&vid) {
                                    Some(existing) => {
                                        received.insert(vid, merge_message(existing, msg));
                                    }
                                    None => {
                                        received.insert(vid, msg);
                                    }
                                }
                            }

                            // Check global termination (did ANY owner receive a message?)
                            let any_messages = transport.all_reduce_any_active(
                                pid,
                                round,
                                !received.is_empty(),
                            );
                            round += 1;
                            if !any_messages {
                                break;
                            }

                            // Phase 2: apply vertex_program on owned vertices that received messages
                            // and ship updated vertex attributes to all replica partitions.
                            let mut vertex_updates: BTreeMap<usize, Vec<(VertexId, Vec<u8>)>> =
                                BTreeMap::new();
                            for (vid, msg) in received {
                                if let Some(current) = owned.get(&vid) {
                                    let updated = vertex_program(vid, current, &msg);
                                    let encoded = vertex_codec.encode(&updated)?;
                                    owned.insert(vid, updated);
                                    if let Some(targets) = routing.get(&vid) {
                                        for &dst_part in targets {
                                            vertex_updates
                                                .entry(dst_part)
                                                .or_default()
                                                .push((vid, encoded.clone()));
                                        }
                                    }
                                }
                            }

                            // Exchange updated vertex attributes to edge-partition replicas
                            let synced = transport.exchange_bytes(pid, round, vertex_updates)?;
                            round += 1;
                            active.clear();
                            for (vid, bytes) in synced {
                                let val = vertex_codec.decode(&bytes)?;
                                replicas.insert(vid, val);
                                active.insert(vid);
                            }
                        }
                        Ok(owned)
                    }));
                }
                handles
                    .into_iter()
                    .map(|h| {
                        h.join().map_err(|_| {
                            GraphError::DistributedTransport("pregel worker panicked".into())
                        })?
                    })
                    .collect()
            });

        let mut final_vertices: BTreeMap<VertexId, V> = BTreeMap::new();
        for owned in worker_results {
            final_vertices.extend(owned?);
        }
        let final_edges: Vec<Edge<E>> = self
            .partitions()
            .iter()
            .flat_map(|p| p.edges().iter().cloned())
            .collect();
        Ok(Graph::from_raw_parts(final_vertices, final_edges))
    }
}

/// Durable snapshot of a completed Pregel superstep for worker failure recovery.
#[derive(Clone, Debug)]
pub struct SuperstepCheckpoint<V> {
    pub superstep: usize,
    pub vertices: BTreeMap<VertexId, V>,
    pub active_vertices: BTreeSet<VertexId>,
}

/// Configuration for fault-tolerant distributed Pregel execution.
#[derive(Clone, Copy, Debug)]
pub struct FaultTolerantPregelConfig {
    /// Save a superstep checkpoint every `checkpoint_interval` supersteps (>= 1).
    pub checkpoint_interval: usize,
    /// Maximum worker/transport failure recoveries before failing the job.
    pub max_retries: usize,
}

impl Default for FaultTolerantPregelConfig {
    fn default() -> Self {
        Self {
            checkpoint_interval: 1,
            max_retries: 3,
        }
    }
}

/// Execution telemetry from a fault-tolerant distributed Pregel run.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FaultTolerantPregelReport {
    pub supersteps_completed: usize,
    pub checkpoints_saved: usize,
    pub recoveries_performed: usize,
    pub stats: BspExchangeStats,
}

impl<V, E> PartitionedGraph<V, E> {
    /// Fault-tolerant distributed Pregel with periodic superstep checkpointing
    /// and automatic worker/transport failover.
    ///
    /// On any [`GraphError::DistributedTransport`] failure mid-superstep (such
    /// as a dropped peer socket or crashed worker), rolls back all partitions to
    /// the latest completed [`SuperstepCheckpoint`], invokes `build_transport`
    /// with the next attempt index to rebind/reassign healthy workers, and
    /// resumes cleanly from the checkpointed superstep until convergence.
    #[allow(clippy::too_many_arguments)]
    pub fn distributed_pregel_fault_tolerant<
        T,
        BuildTransport,
        M,
        VProg,
        SendMsg,
        MergeMsg,
        VCodec,
        MCodec,
    >(
        &self,
        config: FaultTolerantPregelConfig,
        mut build_transport: BuildTransport,
        vertex_codec: &VCodec,
        msg_codec: &MCodec,
        initial_message: M,
        max_iterations: i32,
        active_direction: ActiveDirection,
        vertex_program: VProg,
        send_message: SendMsg,
        merge_message: MergeMsg,
    ) -> Result<(Graph<V, E>, FaultTolerantPregelReport), GraphError>
    where
        T: BspTransport,
        BuildTransport: FnMut(usize) -> Result<T, GraphError>,
        V: Clone + Send + Sync,
        E: Clone + Send + Sync,
        M: Clone + Send + Sync,
        VProg: Fn(VertexId, &V, &M) -> V + Sync,
        SendMsg: Fn(EdgeTriplet<'_, V, E>) -> Vec<(VertexId, M)> + Sync,
        MergeMsg: Fn(M, M) -> M + Sync,
        VCodec: MessageCodec<V>,
        MCodec: MessageCodec<M>,
    {
        if max_iterations <= 0 {
            return Err(GraphError::InvalidPregelIterationCount(max_iterations));
        }
        let num_partitions = self.num_partitions();
        let checkpoint_interval = config.checkpoint_interval.max(1);

        // Superstep 0: initialize vertex attributes with `initial_message`
        let mut initial_vertices: BTreeMap<VertexId, V> = BTreeMap::new();
        for part in self.partitions() {
            for (&vid, val) in part.vertices() {
                initial_vertices
                    .entry(vid)
                    .or_insert_with(|| vertex_program(vid, val, &initial_message));
            }
        }
        let mut checkpoint = SuperstepCheckpoint {
            superstep: 0,
            vertices: initial_vertices,
            active_vertices: BTreeSet::new(),
        };
        checkpoint.active_vertices = checkpoint.vertices.keys().copied().collect();

        let routing = build_replica_routing(self.partitions());
        let mut report = FaultTolerantPregelReport::default();
        let mut attempt = 0usize;

        loop {
            let transport = build_transport(attempt)?;
            if transport.num_partitions() != num_partitions {
                return Err(GraphError::InvalidPartitionCount);
            }
            let mut vertices = checkpoint.vertices.clone();
            let mut active = checkpoint.active_vertices.clone();
            let mut step = checkpoint.superstep;
            let mut round = (step as u64) * 3;
            let mut failed: Option<GraphError> = None;

            while (step as i32) < max_iterations {
                // Execute one BSP superstep across all partitions in parallel.
                let step_result: Result<
                    (BTreeMap<VertexId, V>, BTreeSet<VertexId>, bool),
                    GraphError,
                > = (|| {
                    let worker_outcomes: Vec<
                        Result<(BTreeMap<VertexId, V>, BTreeSet<VertexId>, bool), GraphError>,
                    > = std::thread::scope(|scope| {
                        let mut handles = Vec::with_capacity(num_partitions);
                        for pid in 0..num_partitions {
                            let part = &self.partitions()[pid];
                            let routing_ref = &routing;
                            let transport_ref = &transport;
                            let vprog_ref = &vertex_program;
                            let send_ref = &send_message;
                            let merge_ref = &merge_message;
                            let v_ref = &vertices;
                            let a_ref = &active;

                            handles.push(scope.spawn(move || {
                                // 1. Edge-partition send_message + sender-side combiner
                                let mut combined: BTreeMap<(usize, VertexId), M> = BTreeMap::new();
                                for edge in part.edges() {
                                    let src_active = a_ref.contains(&edge.src_id);
                                    let dst_active = a_ref.contains(&edge.dst_id);
                                    let should_send = match active_direction {
                                        ActiveDirection::Out => src_active,
                                        ActiveDirection::In => dst_active,
                                        ActiveDirection::Either => src_active || dst_active,
                                        ActiveDirection::Both => src_active && dst_active,
                                    };
                                    if !should_send {
                                        continue;
                                    }
                                    let (Some(src_attr), Some(dst_attr)) =
                                        (v_ref.get(&edge.src_id), v_ref.get(&edge.dst_id))
                                    else {
                                        continue;
                                    };
                                    let triplet = EdgeTriplet {
                                        src_id: edge.src_id,
                                        dst_id: edge.dst_id,
                                        src_attr,
                                        dst_attr,
                                        edge_attr: &edge.attr,
                                    };
                                    for (dst_vid, msg) in send_ref(triplet) {
                                        let owner = vertex_owner_partition(dst_vid, num_partitions);
                                        match combined.entry((owner, dst_vid)) {
                                            std::collections::btree_map::Entry::Vacant(slot) => {
                                                slot.insert(msg);
                                            }
                                            std::collections::btree_map::Entry::Occupied(
                                                mut slot,
                                            ) => {
                                                let prev = slot.get().clone();
                                                slot.insert(merge_ref(prev, msg));
                                            }
                                        }
                                    }
                                }

                                let mut outgoing: BTreeMap<usize, Vec<(VertexId, Vec<u8>)>> =
                                    BTreeMap::new();
                                for ((owner, dst_vid), msg) in combined {
                                    outgoing
                                        .entry(owner)
                                        .or_default()
                                        .push((dst_vid, msg_codec.encode(&msg)?));
                                }

                                // 2. Exchange messages across transport
                                let inbox = transport_ref.exchange_bytes(pid, round, outgoing)?;
                                let mut local_msgs: BTreeMap<VertexId, M> = BTreeMap::new();
                                for (dst_vid, bytes) in inbox {
                                    let msg = msg_codec.decode(&bytes)?;
                                    match local_msgs.entry(dst_vid) {
                                        std::collections::btree_map::Entry::Vacant(slot) => {
                                            slot.insert(msg);
                                        }
                                        std::collections::btree_map::Entry::Occupied(mut slot) => {
                                            let prev = slot.get().clone();
                                            slot.insert(merge_ref(prev, msg));
                                        }
                                    }
                                }

                                let any_active = transport_ref.all_reduce_any_active(
                                    pid,
                                    round + 1,
                                    !local_msgs.is_empty(),
                                );
                                if !any_active {
                                    return Ok((BTreeMap::new(), BTreeSet::new(), false));
                                }

                                // 3. Apply vertex_program on owned vertices & exchange updates
                                let mut owned_updates: BTreeMap<VertexId, V> = BTreeMap::new();
                                let mut next_active: BTreeSet<VertexId> = BTreeSet::new();
                                let mut replica_msgs: BTreeMap<usize, Vec<(VertexId, Vec<u8>)>> =
                                    BTreeMap::new();
                                for (vid, msg) in local_msgs {
                                    if let Some(old_val) = v_ref.get(&vid) {
                                        let new_val = vprog_ref(vid, old_val, &msg);
                                        let encoded = vertex_codec.encode(&new_val)?;
                                        if let Some(targets) = routing_ref.get(&vid) {
                                            for &target_pid in targets {
                                                replica_msgs
                                                    .entry(target_pid)
                                                    .or_default()
                                                    .push((vid, encoded.clone()));
                                            }
                                        }
                                        owned_updates.insert(vid, new_val);
                                        next_active.insert(vid);
                                    }
                                }
                                let _synced =
                                    transport_ref.exchange_bytes(pid, round + 2, replica_msgs)?;
                                Ok((owned_updates, next_active, true))
                            }));
                        }
                        handles
                            .into_iter()
                            .map(|h| {
                                h.join().map_err(|_| {
                                    GraphError::DistributedTransport(
                                        "pregel worker panicked".into(),
                                    )
                                })?
                            })
                            .collect()
                    });

                    let mut next_vertices = vertices.clone();
                    let mut next_active = BTreeSet::new();
                    let mut continued = false;
                    for outcome in worker_outcomes {
                        let (updates, act, any) = outcome?;
                        next_vertices.extend(updates);
                        next_active.extend(act);
                        continued |= any;
                    }
                    Ok((next_vertices, next_active, continued))
                })();

                match step_result {
                    Ok((next_v, next_a, continued)) => {
                        round += 3;
                        if !continued {
                            break;
                        }
                        vertices = next_v;
                        active = next_a;
                        step += 1;
                        report.supersteps_completed = step;
                        if step % checkpoint_interval == 0 {
                            checkpoint = SuperstepCheckpoint {
                                superstep: step,
                                vertices: vertices.clone(),
                                active_vertices: active.clone(),
                            };
                            report.checkpoints_saved += 1;
                        }
                    }
                    Err(err @ GraphError::DistributedTransport(_)) => {
                        failed = Some(err);
                        break;
                    }
                    Err(err) => return Err(err),
                }
            }

            let t_stats = transport.stats();
            report.stats.frames_sent += t_stats.frames_sent;
            report.stats.bytes_sent += t_stats.bytes_sent;
            report.stats.supersteps += t_stats.supersteps;

            if let Some(err) = failed {
                if report.recoveries_performed >= config.max_retries {
                    return Err(err);
                }
                report.recoveries_performed += 1;
                attempt += 1;
                continue;
            }

            let final_edges: Vec<Edge<E>> = self
                .partitions()
                .iter()
                .flat_map(|p| p.edges().iter().cloned())
                .collect();
            return Ok((Graph::from_raw_parts(vertices, final_edges), report));
        }
    }
}

impl<V, E> Graph<V, E> {
    /// Partition this graph using `strategy` and run distributed Pregel over
    /// real localhost TCP worker sockets (`TcpBspCluster`), returning both the
    /// resulting graph and TCP transport statistics.
    #[allow(clippy::too_many_arguments)]
    pub fn pregel_distributed_tcp<M, VProg, SendMsg, MergeMsg, VCodec, MCodec>(
        &self,
        strategy: PartitionStrategy,
        num_partitions: usize,
        vertex_codec: &VCodec,
        msg_codec: &MCodec,
        initial_message: M,
        max_iterations: i32,
        active_direction: ActiveDirection,
        vertex_program: VProg,
        send_message: SendMsg,
        merge_message: MergeMsg,
    ) -> Result<(Graph<V, E>, BspExchangeStats), GraphError>
    where
        V: Clone + Send + Sync,
        E: Clone + Send + Sync,
        M: Clone + Send + Sync,
        VProg: Fn(VertexId, &V, &M) -> V + Sync,
        SendMsg: Fn(EdgeTriplet<'_, V, E>) -> Vec<(VertexId, M)> + Sync,
        MergeMsg: Fn(M, M) -> M + Sync,
        VCodec: MessageCodec<V>,
        MCodec: MessageCodec<M>,
    {
        let partitioned = self.partition_by(strategy, num_partitions)?;
        let cluster = TcpBspCluster::bind_local(num_partitions)?;
        let result = partitioned.distributed_pregel(
            &cluster,
            vertex_codec,
            msg_codec,
            initial_message,
            max_iterations,
            active_direction,
            vertex_program,
            send_message,
            merge_message,
        )?;
        Ok((result, cluster.stats()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Edge;

    fn sample_graph() -> Graph<i64, i64> {
        let vertices = vec![
            (1, 1),
            (2, 2),
            (3, 3),
            (4, 4),
            (5, 5),
            (6, 6),
            (7, 7),
            (8, 8),
        ];
        let edges = vec![
            Edge::new(1, 2, 1),
            Edge::new(2, 3, 1),
            Edge::new(3, 4, 1),
            Edge::new(4, 1, 1),
            Edge::new(5, 6, 1),
            Edge::new(6, 7, 1),
            Edge::new(7, 8, 1),
        ];
        Graph::from_vertices_and_edges(vertices, edges, 0)
    }

    #[test]
    fn distributed_aggregate_messages_in_process_and_tcp_match_local() {
        let graph = sample_graph();
        let local = graph.aggregate_messages_map(
            |_src_id, src_attr, _dst_id, dst_attr, _edge_attr| (Some(*dst_attr), Some(*src_attr)),
            |a, b| a + b,
        );

        let partitioned = graph.partition_by(PartitionStrategy::EdgePartition2D, 4).unwrap();
        let in_proc = InProcessBspTransport::new(4).unwrap();
        let dist_in_proc = partitioned
            .distributed_aggregate_messages(
                &in_proc,
                &I64Codec,
                |t| vec![(t.dst_id, *t.src_attr), (t.src_id, *t.dst_attr)],
                |a, b| a + b,
            )
            .unwrap();
        assert_eq!(dist_in_proc, local);
        assert!(in_proc.stats().frames_sent > 0);

        let tcp = TcpBspCluster::bind_local(4).unwrap();
        let dist_tcp = partitioned
            .distributed_aggregate_messages(
                &tcp,
                &I64Codec,
                |t| vec![(t.dst_id, *t.src_attr), (t.src_id, *t.dst_attr)],
                |a, b| a + b,
            )
            .unwrap();
        assert_eq!(dist_tcp, local);
        assert!(tcp.stats().frames_sent >= 12);
        assert!(tcp.stats().bytes_sent > 0);
    }

    #[test]
    fn distributed_pregel_connected_components_over_tcp_matches_local() {
        let graph = sample_graph();
        let local = graph
            .pregel(
                i64::MAX,
                20,
                ActiveDirection::Either,
                |id, attr, msg| (*attr).min(*msg).min(id),
                |t| {
                    let mut out = Vec::new();
                    if t.src_attr < t.dst_attr {
                        out.push((t.dst_id, *t.src_attr));
                    } else if t.dst_attr < t.src_attr {
                        out.push((t.src_id, *t.dst_attr));
                    }
                    out
                },
                |a, b| a.min(b),
            )
            .unwrap();

        let (dist, stats) = graph
            .pregel_distributed_tcp(
                PartitionStrategy::RandomVertexCut,
                4,
                &I64Codec,
                &I64Codec,
                i64::MAX,
                20,
                ActiveDirection::Either,
                |id, attr, msg| (*attr).min(*msg).min(id),
                |t| {
                    let mut out = Vec::new();
                    if t.src_attr < t.dst_attr {
                        out.push((t.dst_id, *t.src_attr));
                    } else if t.dst_attr < t.src_attr {
                        out.push((t.src_id, *t.dst_attr));
                    }
                    out
                },
                |a, b| a.min(b),
            )
            .unwrap();

        assert_eq!(dist.vertices(), local.vertices());
        assert_eq!(dist.vertices().get(&4), Some(&1));
        assert_eq!(dist.vertices().get(&8), Some(&5));
        assert!(stats.bytes_sent > 0);
        assert!(stats.supersteps >= 2);
    }

    #[test]
    fn distributed_pregel_shortest_paths_over_tcp_matches_local() {
        let base = sample_graph();
        let landmarks = [1_i64, 5_i64];
        let sp_vertices: Vec<(VertexId, BTreeMap<VertexId, usize>)> = base
            .vertices()
            .keys()
            .map(|&id| {
                let mut m = BTreeMap::new();
                if landmarks.contains(&id) {
                    m.insert(id, 0usize);
                }
                (id, m)
            })
            .collect();
        let sp_graph =
            Graph::from_vertices_and_edges(sp_vertices, base.edges().to_vec(), BTreeMap::new());

        let merge_maps = |mut a: BTreeMap<VertexId, usize>, b: BTreeMap<VertexId, usize>| {
            for (k, v) in b {
                a.entry(k)
                    .and_modify(|cur| *cur = (*cur).min(v))
                    .or_insert(v);
            }
            a
        };

        let local = sp_graph
            .pregel(
                BTreeMap::new(),
                20,
                ActiveDirection::Either,
                |_id, attr, msg| merge_maps(attr.clone(), msg.clone()),
                |t| {
                    let mut out = Vec::new();
                    let inc_dst: BTreeMap<VertexId, usize> =
                        t.dst_attr.iter().map(|(&k, &d)| (k, d + 1)).collect();
                    let merged = merge_maps(t.src_attr.clone(), inc_dst.clone());
                    if merged != *t.src_attr {
                        out.push((t.src_id, inc_dst));
                    }
                    out
                },
                merge_maps,
            )
            .unwrap();

        let (dist, stats) = sp_graph
            .pregel_distributed_tcp(
                PartitionStrategy::EdgePartition2D,
                3,
                &DistanceMapCodec,
                &DistanceMapCodec,
                BTreeMap::new(),
                20,
                ActiveDirection::Either,
                |_id, attr, msg| merge_maps(attr.clone(), msg.clone()),
                |t| {
                    let mut out = Vec::new();
                    let inc_dst: BTreeMap<VertexId, usize> =
                        t.dst_attr.iter().map(|(&k, &d)| (k, d + 1)).collect();
                    let merged = merge_maps(t.src_attr.clone(), inc_dst.clone());
                    if merged != *t.src_attr {
                        out.push((t.src_id, inc_dst));
                    }
                    out
                },
                merge_maps,
            )
            .unwrap();

        assert_eq!(dist.vertices(), local.vertices());
        assert!(stats.frames_sent > 0);
    }

    #[test]
    fn multi_host_bind_and_scheduler_worker_placement_execute_pregel() {
        let workers = vec![
            BspWorkerEndpoint::new("worker-a", "127.0.0.1", 0),
            BspWorkerEndpoint::new("worker-b", "127.0.0.1", 0),
        ];
        let (cluster, placement) =
            TcpBspCluster::from_scheduler_workers(&workers, 4).expect("bind scheduler workers");
        assert_eq!(placement.partition_workers.len(), 4);
        assert_eq!(placement.partition_workers[0].worker_id, "worker-a");
        assert_eq!(placement.partition_workers[1].worker_id, "worker-b");
        assert_eq!(placement.partition_workers[2].worker_id, "worker-a");
        assert_eq!(placement.partition_workers[3].worker_id, "worker-b");
        assert_eq!(placement.peer_addrs.len(), 4);
        assert!(placement.peer_addrs.iter().all(|a| a.port() != 0));

        let g = sample_graph();
        let local = g
            .pregel(
                i64::MAX,
                10,
                ActiveDirection::Either,
                |_id, attr, msg| (*attr).min(*msg),
                |t| {
                    let mut out = Vec::new();
                    if t.src_attr < t.dst_attr {
                        out.push((t.dst_id, *t.src_attr));
                    } else if t.dst_attr < t.src_attr {
                        out.push((t.src_id, *t.dst_attr));
                    }
                    out
                },
                |a, b| a.min(b),
            )
            .unwrap();

        let partitioned = g.partition_by(PartitionStrategy::EdgePartition2D, 4).unwrap();
        let dist = partitioned
            .distributed_pregel(
                &cluster,
                &I64Codec,
                &I64Codec,
                i64::MAX,
                10,
                ActiveDirection::Either,
                |_id, attr, msg| (*attr).min(*msg),
                |t| {
                    let mut out = Vec::new();
                    if t.src_attr < t.dst_attr {
                        out.push((t.dst_id, *t.src_attr));
                    } else if t.dst_attr < t.src_attr {
                        out.push((t.src_id, *t.dst_attr));
                    }
                    out
                },
                |a, b| a.min(b),
            )
            .unwrap();
        assert_eq!(dist.vertices(), local.vertices());
        assert!(cluster.stats().frames_sent > 0);
    }

    #[test]
    fn fault_tolerant_pregel_recovers_from_mid_superstep_worker_crash() {
        /// Wraps a real `TcpBspCluster` and injects a simulated worker socket
        /// failure on round >= 3 during attempt 0 so recovery must roll back
        /// to the superstep checkpoint and converge on a freshly bound cluster.
        struct CrashInjectingTransport {
            inner: TcpBspCluster,
            fail_on_round: Option<u64>,
        }

        impl BspTransport for CrashInjectingTransport {
            fn num_partitions(&self) -> usize {
                self.inner.num_partitions()
            }

            fn exchange_bytes(
                &self,
                partition_id: usize,
                round: u64,
                outgoing: BTreeMap<usize, Vec<(VertexId, Vec<u8>)>>,
            ) -> Result<Vec<(VertexId, Vec<u8>)>, GraphError> {
                if self.fail_on_round.is_some_and(|r| round >= r) {
                    return Err(GraphError::DistributedTransport(format!(
                        "simulated worker crash on partition {partition_id} round {round}"
                    )));
                }
                self.inner.exchange_bytes(partition_id, round, outgoing)
            }

            fn all_reduce_any_active(
                &self,
                partition_id: usize,
                round: u64,
                local_active: bool,
            ) -> bool {
                self.inner
                    .all_reduce_any_active(partition_id, round, local_active)
            }

            fn stats(&self) -> BspExchangeStats {
                self.inner.stats()
            }
        }

        let g = sample_graph();
        let local = g
            .pregel(
                i64::MAX,
                10,
                ActiveDirection::Either,
                |_id, attr, msg| (*attr).min(*msg),
                |t| {
                    let mut out = Vec::new();
                    if t.src_attr < t.dst_attr {
                        out.push((t.dst_id, *t.src_attr));
                    } else if t.dst_attr < t.src_attr {
                        out.push((t.src_id, *t.dst_attr));
                    }
                    out
                },
                |a, b| a.min(b),
            )
            .unwrap();

        let partitioned = g.partition_by(PartitionStrategy::EdgePartition2D, 3).unwrap();
        let (recovered, report) = partitioned
            .distributed_pregel_fault_tolerant(
                FaultTolerantPregelConfig {
                    checkpoint_interval: 1,
                    max_retries: 2,
                },
                |attempt| {
                    Ok(CrashInjectingTransport {
                        inner: TcpBspCluster::bind_local(3)?,
                        fail_on_round: if attempt == 0 { Some(3) } else { None },
                    })
                },
                &I64Codec,
                &I64Codec,
                i64::MAX,
                10,
                ActiveDirection::Either,
                |_id, attr, msg| (*attr).min(*msg),
                |t| {
                    let mut out = Vec::new();
                    if t.src_attr < t.dst_attr {
                        out.push((t.dst_id, *t.src_attr));
                    } else if t.dst_attr < t.src_attr {
                        out.push((t.src_id, *t.dst_attr));
                    }
                    out
                },
                |a, b| a.min(b),
            )
            .expect("fault-tolerant pregel recovers and converges");

        assert_eq!(recovered.vertices(), local.vertices());
        assert_eq!(report.recoveries_performed, 1);
        assert!(report.checkpoints_saved >= 1);
        assert!(report.stats.frames_sent > 0);
    }
}
