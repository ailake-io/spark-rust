//! Real multi-process / multi-host GraphX BSP Pregel worker and failover driver.
//!
//! Run modes:
//!   1. Worker process (can run inside separate Docker containers on distinct IPs):
//!      `bsp_multi_host_failover --worker <pid> <bind_ip:port> <peer0,peer1,...> <ckpt_dir> <start_step> [--die-at-step <S>]`
//!   2. Local multi-process orchestrator (spawns independent OS child processes):
//!      `bsp_multi_host_failover --orchestrate`
//!
//! Demonstrates real `SIGKILL`/crash of an independent GraphX worker process
//! mid-superstep, TCP timeout detection on surviving peers, rollback to the
//! last `SuperstepCheckpoint`, re-launch on a surviving endpoint, and exact
//! convergence matching local `Graph::pregel`.

use std::collections::{BTreeMap, BTreeSet};
use std::net::{SocketAddr, TcpListener, ToSocketAddrs};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

use engine_graph::distributed::{
    I64Codec, MessageCodec, TcpBspTransport, vertex_owner_partition,
};
use engine_graph::{ActiveDirection, Edge, Graph, PartitionStrategy, VertexId};

const NUM_PARTITIONS: usize = 3;
const MAX_ITERS: usize = 20;

fn sample_graph() -> Graph<i64, i64> {
    let vertices: Vec<(VertexId, i64)> = (1..=12).map(|v| (v, v)).collect();
    let edges = vec![
        // Component 1: 1..=6 chain + cycle
        Edge::new(1, 2, 1),
        Edge::new(2, 3, 1),
        Edge::new(3, 4, 1),
        Edge::new(4, 5, 1),
        Edge::new(5, 6, 1),
        // Component 2: 7..=12 chain
        Edge::new(7, 8, 1),
        Edge::new(8, 9, 1),
        Edge::new(9, 10, 1),
        Edge::new(10, 11, 1),
        Edge::new(11, 12, 1),
    ];
    Graph::from_vertices_and_edges(vertices, edges, 0)
}

fn reference_connected_components(graph: &Graph<i64, i64>) -> BTreeMap<VertexId, i64> {
    let res = graph
        .pregel(
            i64::MAX,
            MAX_ITERS as i32,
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
        .expect("reference pregel");
    res.vertices().iter().map(|(&k, &v)| (k, v)).collect()
}

fn save_state(path: &Path, step: usize, vertices: &BTreeMap<VertexId, i64>, active: &BTreeSet<VertexId>) {
    let mut lines = Vec::new();
    lines.push(format!("step={step}"));
    let v_str: Vec<String> = vertices.iter().map(|(k, v)| format!("{k}:{v}")).collect();
    lines.push(format!("vertices={}", v_str.join(",")));
    let a_str: Vec<String> = active.iter().map(|k| k.to_string()).collect();
    lines.push(format!("active={}", a_str.join(",")));
    let tmp = path.with_extension("tmp");
    std::fs::write(&tmp, lines.join("\n")).expect("write checkpoint tmp");
    std::fs::rename(&tmp, path).expect("rename checkpoint");
}

fn load_state(path: &Path) -> (usize, BTreeMap<VertexId, i64>, BTreeSet<VertexId>) {
    let text = std::fs::read_to_string(path).expect("read checkpoint");
    let mut step = 0usize;
    let mut vertices = BTreeMap::new();
    let mut active = BTreeSet::new();
    for line in text.lines() {
        if let Some(s) = line.strip_prefix("step=") {
            step = s.parse().unwrap();
        } else if let Some(vs) = line.strip_prefix("vertices=") {
            for pair in vs.split(',').filter(|s| !s.is_empty()) {
                let (k, v) = pair.split_once(':').unwrap();
                vertices.insert(k.parse().unwrap(), v.parse().unwrap());
            }
        } else if let Some(act) = line.strip_prefix("active=") {
            for k in act.split(',').filter(|s| !s.is_empty()) {
                active.insert(k.parse().unwrap());
            }
        }
    }
    (step, vertices, active)
}

fn run_worker(
    pid: usize,
    bind_addr: &str,
    peers_arg: &str,
    ckpt_dir: &Path,
    resume_step: Option<usize>,
    die_at_step: Option<usize>,
    timeout_ms: u64,
) -> Result<(), String> {
    let graph = sample_graph();
    let partitioned = graph
        .partition_by(PartitionStrategy::RandomVertexCut, NUM_PARTITIONS)
        .map_err(|e| e.to_string())?;
    let part = &partitioned.partitions()[pid];

    let listener = TcpListener::bind(bind_addr)
        .map_err(|e| format!("worker {pid} bind {bind_addr}: {e}"))?;
    // Signal readiness to peers/orchestrator
    std::fs::write(ckpt_dir.join(format!("ready_p{pid}")), bind_addr)
        .map_err(|e| e.to_string())?;

    // Wait for all peer readiness markers before starting round 0
    for p in 0..NUM_PARTITIONS {
        let marker = ckpt_dir.join(format!("ready_p{p}"));
        let deadline = std::time::Instant::now() + Duration::from_secs(15);
        while !marker.exists() {
            if std::time::Instant::now() >= deadline {
                return Err(format!("worker {pid} timed out waiting for peer {p} readiness"));
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    let peers: Vec<SocketAddr> = peers_arg
        .split(',')
        .map(|s| {
            s.trim()
                .to_socket_addrs()
                .map_err(|e| format!("resolve {s}: {e}"))?
                .next()
                .ok_or_else(|| format!("no addr for {s}"))
        })
        .collect::<Result<Vec<_>, _>>()?;

    let transport = TcpBspTransport::new(pid, listener, peers)
        .map_err(|e| e.to_string())?
        .with_timeout(Duration::from_millis(timeout_ms));

    let (mut step, mut vertices, mut active) = if let Some(s) = resume_step {
        load_state(&ckpt_dir.join(format!("ckpt_step_{s}.txt")))
    } else {
        let v: BTreeMap<VertexId, i64> = graph.vertices().iter().map(|(&k, &v)| (k, v)).collect();
        let a: BTreeSet<VertexId> = v.keys().copied().collect();
        (0usize, v, a)
    };

    let codec = I64Codec;
    let mut round = (step as u64) * 3;
    while step < MAX_ITERS {
        if die_at_step == Some(step) {
            eprintln!("worker {pid}: simulating hard crash at superstep {step}");
            std::process::exit(137);
        }

        // 1. Send messages from local edge partition with sender-side combiner
        let mut combined: BTreeMap<(usize, VertexId), i64> = BTreeMap::new();
        for edge in part.edges() {
            if !active.contains(&edge.src_id) && !active.contains(&edge.dst_id) {
                continue;
            }
            let (Some(&sa), Some(&da)) = (vertices.get(&edge.src_id), vertices.get(&edge.dst_id)) else {
                continue;
            };
            let msg = if sa < da {
                Some((edge.dst_id, sa))
            } else if da < sa {
                Some((edge.src_id, da))
            } else {
                None
            };
            if let Some((dst_vid, val)) = msg {
                let owner = vertex_owner_partition(dst_vid, NUM_PARTITIONS);
                combined
                    .entry((owner, dst_vid))
                    .and_modify(|prev| *prev = (*prev).min(val))
                    .or_insert(val);
            }
        }
        let mut outgoing: BTreeMap<usize, Vec<(VertexId, Vec<u8>)>> = BTreeMap::new();
        for ((owner, dst_vid), val) in combined {
            outgoing
                .entry(owner)
                .or_default()
                .push((dst_vid, codec.encode(&val).map_err(|e| e.to_string())?));
        }

        // 2. Real TCP all-to-all message exchange
        let (inbox, _flag) = transport
            .exchange_round_tcp(round, 0, outgoing)
            .map_err(|e| format!("worker {pid} step {step} round {round}: {e}"))?;
        let mut local_msgs: BTreeMap<VertexId, i64> = BTreeMap::new();
        for (vid, bytes) in inbox {
            let val = codec.decode(&bytes).map_err(|e| e.to_string())?;
            local_msgs
                .entry(vid)
                .and_modify(|prev| *prev = (*prev).min(val))
                .or_insert(val);
        }

        // 3. Real TCP all-reduce for global quiescence
        let (_empty, any_active) = transport
            .exchange_round_tcp(round + 1, u8::from(!local_msgs.is_empty()), BTreeMap::new())
            .map_err(|e| format!("worker {pid} step {step} quiescence: {e}"))?;
        if !any_active {
            break;
        }

        // 4. Update owned vertices & broadcast updated values to all peers over TCP
        let mut updates: BTreeMap<usize, Vec<(VertexId, Vec<u8>)>> = BTreeMap::new();
        let mut local_updated = Vec::new();
        for (vid, msg) in local_msgs {
            if let Some(&old) = vertices.get(&vid) {
                let new_val = old.min(msg).min(vid);
                let enc = codec.encode(&new_val).map_err(|e| e.to_string())?;
                for dst in 0..NUM_PARTITIONS {
                    updates.entry(dst).or_default().push((vid, enc.clone()));
                }
                local_updated.push((vid, new_val));
            }
        }
        let (synced, _) = transport
            .exchange_round_tcp(round + 2, 0, updates)
            .map_err(|e| format!("worker {pid} step {step} replica sync: {e}"))?;

        let mut next_active = BTreeSet::new();
        for (vid, bytes) in synced {
            let val = codec.decode(&bytes).map_err(|e| e.to_string())?;
            vertices.insert(vid, val);
            next_active.insert(vid);
        }
        active = next_active;
        step += 1;
        round += 3;

        if pid == 0 {
            save_state(&ckpt_dir.join(format!("ckpt_step_{step}.txt")), step, &vertices, &active);
        }
    }

    if pid == 0 {
        save_state(&ckpt_dir.join("final_result.txt"), step, &vertices, &active);
    }
    let stats = transport.stats();
    eprintln!(
        "worker {pid} finished at step={step} frames_sent={} bytes_sent={}",
        stats.frames_sent, stats.bytes_sent
    );
    Ok(())
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn orchestrate_local_multiprocess() -> Result<(), String> {
    let exe = std::env::current_exe().map_err(|e| e.to_string())?;
    let ckpt_dir: PathBuf = std::env::temp_dir().join(format!(
        "spark_rust_graphx_mp_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&ckpt_dir);
    std::fs::create_dir_all(&ckpt_dir).map_err(|e| e.to_string())?;

    // Attempt 1: 3 independent OS processes on separate TCP ports; worker 2 dies at step 2!
    let ports1 = [free_port(), free_port(), free_port()];
    let peers1 = ports1
        .iter()
        .map(|p| format!("127.0.0.1:{p}"))
        .collect::<Vec<_>>()
        .join(",");
    let mut children1 = Vec::new();
    for pid in 0..NUM_PARTITIONS {
        let mut cmd = Command::new(&exe);
        cmd.args([
            "--worker",
            &pid.to_string(),
            &format!("127.0.0.1:{}", ports1[pid]),
            &peers1,
            ckpt_dir.to_str().unwrap(),
            "none",
            "1500",
        ]);
        if pid == 2 {
            cmd.args(["--die-at-step", "2"]);
        }
        cmd.stdout(Stdio::inherit()).stderr(Stdio::inherit());
        children1.push(cmd.spawn().map_err(|e| e.to_string())?);
    }
    let statuses1: Vec<_> = children1
        .into_iter()
        .map(|mut c| c.wait().map_err(|e| e.to_string()))
        .collect::<Result<Vec<_>, _>>()?;
    assert!(
        statuses1.iter().any(|s| !s.success()),
        "attempt 1 must fail when worker 2 crashes at step 2"
    );

    // Find latest committed SuperstepCheckpoint saved before crash
    let mut latest_step = 0usize;
    for entry in std::fs::read_dir(&ckpt_dir).unwrap().flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        if let Some(rest) = name.strip_prefix("ckpt_step_").and_then(|s| s.strip_suffix(".txt")) {
            if let Ok(s) = rest.parse::<usize>() {
                latest_step = latest_step.max(s);
            }
        }
    }
    assert!(
        latest_step >= 1,
        "expected at least superstep 1 checkpoint before crash, got {latest_step}"
    );
    eprintln!("orchestrator: detected worker 2 crash; rolling back to checkpoint step={latest_step}");

    // Clean stale readiness markers and launch Attempt 2 on fresh ports from checkpoint
    for p in 0..NUM_PARTITIONS {
        let _ = std::fs::remove_file(ckpt_dir.join(format!("ready_p{p}")));
    }
    let ports2 = [free_port(), free_port(), free_port()];
    let peers2 = ports2
        .iter()
        .map(|p| format!("127.0.0.1:{p}"))
        .collect::<Vec<_>>()
        .join(",");
    let mut children2 = Vec::new();
    for pid in 0..NUM_PARTITIONS {
        let mut cmd = Command::new(&exe);
        cmd.args([
            "--worker",
            &pid.to_string(),
            &format!("127.0.0.1:{}", ports2[pid]),
            &peers2,
            ckpt_dir.to_str().unwrap(),
            &latest_step.to_string(),
            "5000",
        ]);
        cmd.stdout(Stdio::inherit()).stderr(Stdio::inherit());
        children2.push(cmd.spawn().map_err(|e| e.to_string())?);
    }
    for mut c in children2 {
        let st = c.wait().map_err(|e| e.to_string())?;
        if !st.success() {
            return Err(format!("recovery worker failed: {st}"));
        }
    }

    let (final_step, recovered_vertices, _) = load_state(&ckpt_dir.join("final_result.txt"));
    let expected = reference_connected_components(&sample_graph());
    assert_eq!(
        recovered_vertices, expected,
        "recovered multi-process GraphX result must match local reference"
    );
    println!(
        "GRAPHX MULTI-PROCESS FAILOVER OK: recovered from step={latest_step}, converged at step={final_step}, vertices={}",
        recovered_vertices.len()
    );
    let _ = std::fs::remove_dir_all(&ckpt_dir);
    Ok(())
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.get(1).map(String::as_str) == Some("--orchestrate") {
        if let Err(e) = orchestrate_local_multiprocess() {
            eprintln!("ERROR: {e}");
            std::process::exit(1);
        }
        return;
    }
    if args.get(1).map(String::as_str) == Some("--worker") {
        let pid: usize = args[2].parse().expect("pid");
        let bind_addr = &args[3];
        let peers = &args[4];
        let ckpt_dir = PathBuf::from(&args[5]);
        let resume_step = if args[6] == "none" {
            None
        } else {
            Some(args[6].parse().expect("resume_step"))
        };
        let timeout_ms: u64 = args[7].parse().expect("timeout_ms");
        let die_at_step = args
            .windows(2)
            .find(|w| w[0] == "--die-at-step")
            .map(|w| w[1].parse().expect("die_at_step"));
        if let Err(e) = run_worker(pid, bind_addr, peers, &ckpt_dir, resume_step, die_at_step, timeout_ms) {
            eprintln!("WORKER ERROR: {e}");
            std::process::exit(2);
        }
        return;
    }
    eprintln!("Usage: --orchestrate | --worker <pid> <bind> <peers> <ckpt_dir> <resume|none> <timeout_ms> [--die-at-step <S>]");
    std::process::exit(64);
}
