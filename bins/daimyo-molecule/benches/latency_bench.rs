//! Phase 6 latency comparison benchmark: `orion-molecule` fresh cold start,
//! cold resume (workspace + serialized session state restore), and hot turn
//! against the real compiled `molecule-agent.wasm` + `bash.wasm` +
//! `coreutils.wasm` + `js.wasm` components.
//!
//! Run with:
//! ```sh
//! MOLECULE_COMPONENTS_DIR=~/src/molecule-wt-orion-parity/target/components \
//!   cargo test -p daimyo-molecule --bench latency_bench -- --ignored --nocapture
//! ```

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::time::{Duration, Instant};

use axum::response::IntoResponse;
use chrono::Utc;
use daimyo_a2a::{KIND_MESSAGE, Message, Part, Role, StreamResult, TaskState};
use daimyo_launcher::{LaunchSpec, LaunchTarget, Runtime};
use daimyo_molecule::config::RunnerConfig;
use daimyo_molecule::pool::Pool;
use daimyo_types::contract::{
    SessionContext, SessionHistoryEntry, SessionRole, TaskContext, TaskMessage,
};
use daimyo_types::crd::Resources;
use daimyo_types::grants::{GrantsFile, IssuedGrant, SecretString};
use daimyo_types::ids::{
    AgentName, OperationName, OrgName, ProjectName, RevisionId, SessionId, TaskId,
};
use daimyo_types::task::{TriggerInfo, TriggerKind};
use daimyo_types::workload::Workload;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

fn median_ms(samples: &mut [Duration]) -> f64 {
    samples.sort();
    let n = samples.len();
    if n % 2 == 1 {
        samples[n / 2].as_secs_f64() * 1000.0
    } else {
        (samples[n / 2 - 1].as_secs_f64() + samples[n / 2].as_secs_f64()) * 500.0
    }
}

fn p95_ms(samples: &mut [Duration]) -> f64 {
    samples.sort();
    let idx = ((samples.len() as f64) * 0.95).ceil() as usize;
    samples[idx.saturating_sub(1).min(samples.len() - 1)].as_secs_f64() * 1000.0
}

fn build_components_staging(src: &Path) -> (PathBuf, String) {
    let dir =
        std::env::temp_dir().join(format!("daimyo-mol-bench-comp-{}", ulid::Ulid::generate()));
    std::fs::create_dir_all(dir.join("agents")).unwrap();
    for entry in std::fs::read_dir(src).unwrap() {
        let entry = entry.unwrap();
        let path = entry.path();
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if name == "molecule-agent.wasm" {
            std::fs::copy(&path, dir.join("agents/molecule-agent.wasm")).unwrap();
        } else if name.ends_with(".wasm") || name.ends_with(".names") {
            std::fs::copy(&path, dir.join(name)).unwrap();
        }
    }
    let agent_bytes = std::fs::read(dir.join("agents/molecule-agent.wasm")).unwrap();
    let digest = hex::encode(Sha256::digest(&agent_bytes));
    (dir, format!("molecule-agent@sha256:{digest}"))
}

fn mock_orion_bundle() -> Value {
    let mut skills = serde_json::Map::new();
    for skill in [
        "grounded-citations",
        "llm-wiki",
        "orion-a2ui",
        "orion-diagrams",
        "orion-visuals",
        "pharos-library",
        "polymarket",
        "research-health",
        "shopping",
        "snapotter",
        "youtube-content",
    ] {
        skills.insert(
            skill.to_owned(),
            json!({
                "SKILL.md": format!("---\nname: {skill}\ndescription: Orion {skill} skill\n---\nInstructions for {skill}.\n")
            }),
        );
    }
    json!({
        "harness": {
            "kind": "molecule",
            "model": "moira/strong",
            "systemPrompt": "You are Orion, a helpful personal assistant.",
            "systemPromptMode": "replace",
            "timezone": "America/Toronto",
            "skills": skills,
            "tools": { "bash": true, "files": true, "web": false },
            "maxTurns": 200,
            "operations": [
                { "name": "chat", "structured": false }
            ]
        }
    })
}

fn make_spec(
    session: &SessionId,
    image: &str,
    model_url: &str,
    restore: Option<url::Url>,
) -> LaunchSpec {
    let workload = Workload::Session(session.clone());
    let grants = GrantsFile::new(
        workload,
        vec![IssuedGrant::Model {
            name: "models".to_owned(),
            upstream: model_url.parse().unwrap(),
            token: SecretString::new("bench-key"),
            fallbacks: Default::default(),
            gateway: false,
            models: Vec::new(),
        }],
    );
    LaunchSpec {
        runtime: Runtime::Molecule,
        target: LaunchTarget {
            org: OrgName::new("personal").unwrap(),
            project: ProjectName::new("personal").unwrap(),
            agent: AgentName::new("orion-molecule").unwrap(),
            workload: Workload::Session(session.clone()),
        },
        image: image.to_owned(),
        resources: serde_json::from_value::<Resources>(json!({
            "cpu": "2",
            "memory": "2Gi",
            "workspace": "2Gi",
            "requests": { "cpu": "100m", "memory": "768Mi" }
        }))
        .unwrap(),
        env: BTreeMap::new(),
        grants,
        config_bundle: mock_orion_bundle(),
        deadline: Utc::now() + chrono::TimeDelta::minutes(30),
        sidecar_image: "sidecar@sha256:0000".to_owned(),
        namespace: "org-personal-tasks".to_owned(),
        restore,
        journal_restore: None,
        files: None,
        memory_fetch: None,
        workspace_readonly_in_sidecar: false,
        readonly_input_slots: Vec::new(),
        mounts: Vec::new(),
        workspace: daimyo_launcher::WorkspaceVolume::EmptyDir,
        cache_affinity: None,
    }
}

fn chat_message(session: &SessionId, turn: u32, resumed: bool, prompt: &str) -> Message {
    let history = resumed.then(|| {
        vec![
            SessionHistoryEntry {
                turn: 1,
                role: SessionRole::User,
                input: Some(json!({ "prompt": "Hello Orion" })),
                result: None,
                provenance: None,
            },
            SessionHistoryEntry {
                turn: 1,
                role: SessionRole::Agent,
                input: None,
                result: Some(json!({ "text": "Hello from molecule!" })),
                provenance: None,
            },
        ]
    });
    let task_message = TaskMessage {
        operation: OperationName::new("chat").unwrap(),
        input: json!({ "prompt": prompt }),
        task: TaskContext {
            id: TaskId::generate(),
            org: OrgName::new("personal").unwrap(),
            project: ProjectName::new("personal").unwrap(),
            agent: AgentName::new("orion-molecule").unwrap(),
            revision: RevisionId::from_number(1).unwrap(),
            config_version: 15,
            deadline: Utc::now() + chrono::TimeDelta::minutes(10),
            trigger: TriggerInfo::new(TriggerKind::Api, "bench-user"),
            session: Some(SessionContext {
                id: session.clone(),
                turn,
                resumed,
                checkpoint: None,
                history,
                background_jobs: None,
            }),
            resume: None,
            model: None,
            reasoning_effort: None,
            attribution: std::collections::BTreeMap::new(),
        },
    };
    let payload = serde_json::to_value(task_message).unwrap();
    Message {
        kind: KIND_MESSAGE.to_owned(),
        role: Role::User,
        parts: vec![Part::data(payload).unwrap()],
        message_id: ulid::Ulid::generate().to_string(),
        task_id: None,
        context_id: None,
        metadata: None,
        extensions: Vec::new(),
        reference_task_ids: Vec::new(),
    }
}

async fn run_turn_and_measure(
    run: &Arc<daimyo_molecule::run::Run>,
    msg: Message,
) -> (Duration, Duration) {
    let delivered = Instant::now();
    let (replay, live) = run.start_turn(msg).await.unwrap();
    let mut first_output: Option<Duration> = None;
    for item in replay {
        if let StreamResult::StatusUpdate(ev) = item {
            if first_output.is_none()
                && let Some(msg) = &ev.status.message
                && let Some(data) = msg.parts.iter().find_map(Part::data_value)
                && matches!(
                    data.get("type").and_then(Value::as_str),
                    Some("text_delta" | "message")
                )
            {
                first_output = Some(delivered.elapsed());
            }
            if ev.is_final {
                assert_eq!(
                    ev.status.state,
                    TaskState::Completed,
                    "turn failed: {:?}",
                    ev.status.message
                );
                let total = delivered.elapsed();
                return (first_output.unwrap_or(total), total);
            }
        }
    }
    let mut rx = live.expect("live turn receiver");
    loop {
        match rx.recv().await {
            Ok(StreamResult::StatusUpdate(ev)) => {
                if first_output.is_none()
                    && let Some(msg) = &ev.status.message
                    && let Some(data) = msg.parts.iter().find_map(Part::data_value)
                    && matches!(
                        data.get("type").and_then(Value::as_str),
                        Some("text_delta" | "message")
                    )
                {
                    first_output = Some(delivered.elapsed());
                }
                if ev.is_final {
                    assert_eq!(
                        ev.status.state,
                        TaskState::Completed,
                        "turn failed: {:?}",
                        ev.status.message
                    );
                    let total = delivered.elapsed();
                    return (first_output.unwrap_or(total), total);
                }
            }
            Ok(_) => {}
            Err(err) => panic!("stream recv error: {err}"),
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires prebuilt molecule wasm components (set MOLECULE_COMPONENTS_DIR)"]
async fn benchmark_orion_molecule_fresh_resumed_and_hot_latency() {
    let src = std::env::var("MOLECULE_COMPONENTS_DIR")
        .map(PathBuf::from)
        .expect("set MOLECULE_COMPONENTS_DIR");
    let (comp_dir, image) = build_components_staging(&src);
    let runs_dir =
        std::env::temp_dir().join(format!("daimyo-mol-bench-runs-{}", ulid::Ulid::generate()));

    let snapshot_bytes = Arc::new(std::sync::Mutex::new(Vec::<u8>::new()));
    let snap_get = snapshot_bytes.clone();
    let snap_put = snapshot_bytes.clone();
    let model_calls = Arc::new(AtomicUsize::new(0));
    let model_calls_c = model_calls.clone();

    let app = axum::Router::new()
        .route(
            "/v1/chat/completions",
            axum::routing::post(move || {
                let calls = model_calls_c.clone();
                async move {
                    calls.fetch_add(1, SeqCst);
                    let sse = concat!(
                        "data: {\"id\":\"chatcmpl-bench\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"Hello from molecule!\"},\"finish_reason\":null}]}\n\n",
                        "data: {\"id\":\"chatcmpl-bench\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":120,\"completion_tokens\":4,\"total_tokens\":124}}\n\n",
                        "data: [DONE]\n\n"
                    );
                    (
                        [(axum::http::header::CONTENT_TYPE, "text/event-stream")],
                        sse,
                    )
                        .into_response()
                }
            }),
        )
        .route(
            "/snapshot.tar.zst",
            axum::routing::put(move |body: bytes::Bytes| {
                let snap = snap_put.clone();
                async move {
                    *snap.lock().unwrap() = body.to_vec();
                    axum::http::StatusCode::OK
                }
            })
            .get(move || {
                let snap = snap_get.clone();
                async move {
                    let bytes = snap.lock().unwrap().clone();
                    (
                        [(axum::http::header::CONTENT_TYPE, "application/octet-stream")],
                        bytes,
                    )
                        .into_response()
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.ok();
    });

    let load_start = Instant::now();
    let cfg = RunnerConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        metrics_addr: None,
        token_file: PathBuf::from("/dev/null"),
        name: "bench-runner".to_owned(),
        components: comp_dir.clone(),
        runs: runs_dir.clone(),
        max_runs: 64,
        context_window: 200_000,
        spawn_max_depth: 2,
        spawn_max_concurrency: 4,
        drain_timeout_secs: 150,
        max_run_disk_bytes: 0,
        max_total_memory_bytes: 0,
        mounts: Vec::new(),
        cache: Default::default(),
    };
    let pool = Pool::load(&cfg).expect("load real wasm components into Pool");
    let pool_load_ms = load_start.elapsed().as_secs_f64() * 1000.0;

    let model_url = format!("http://{addr}/v1");
    let snapshot_url: url::Url = format!("http://{addr}/snapshot.tar.zst").parse().unwrap();

    const ITERATIONS: usize = 7;
    let mut fresh_ready = Vec::with_capacity(ITERATIONS);
    let mut fresh_post_delivery = Vec::with_capacity(ITERATIONS);
    let mut fresh_total = Vec::with_capacity(ITERATIONS);
    let mut hot_post_delivery = Vec::with_capacity(ITERATIONS);
    let mut resume_ready = Vec::with_capacity(ITERATIONS);
    let mut resume_post_delivery = Vec::with_capacity(ITERATIONS);
    let mut resume_total = Vec::with_capacity(ITERATIONS);

    // 1 warm-up iteration.
    {
        let s = SessionId::generate();
        let run = pool
            .create(make_spec(&s, &image, &model_url, None))
            .await
            .unwrap();
        let _ = run_turn_and_measure(&run, chat_message(&s, 1, false, "warmup")).await;
        pool.remove(&run.workload).await;
    }

    for i in 0..ITERATIONS {
        let session = SessionId::generate();

        // 1. Fresh cold start
        let t0 = Instant::now();
        let run = pool
            .create(make_spec(&session, &image, &model_url, None))
            .await
            .unwrap();
        let ready = t0.elapsed();
        let (first_out, _) = run_turn_and_measure(
            &run,
            chat_message(&session, 1, false, &format!("fresh {i}")),
        )
        .await;
        fresh_ready.push(ready);
        fresh_post_delivery.push(first_out);
        fresh_total.push(ready + first_out);

        // 2. Hot turn
        let (hot_first, _) =
            run_turn_and_measure(&run, chat_message(&session, 2, false, &format!("hot {i}"))).await;
        hot_post_delivery.push(hot_first);

        // Snapshot `/work` (including `.daimyo/molecule/turns/1.bin` & `2.bin`), then delete run.
        let snap_out = daimyo_molecule::files::exec(
            &run,
            &[
                "snapshot".to_owned(),
                "--url".to_owned(),
                snapshot_url.to_string(),
            ],
        )
        .await;
        assert_eq!(snap_out.code, 0, "snapshot failed: {}", snap_out.stderr);
        let workload = run.workload.clone();
        drop(run);
        pool.remove(&workload).await;

        // 3. Cold resume (HTTP restore + turn 3 loading persisted session state)
        let r0 = Instant::now();
        let resumed_run = pool
            .create(make_spec(
                &session,
                &image,
                &model_url,
                Some(snapshot_url.clone()),
            ))
            .await
            .unwrap();
        let r_ready = r0.elapsed();
        let (r_first_out, _) = run_turn_and_measure(
            &resumed_run,
            chat_message(&session, 3, true, &format!("resumed {i}")),
        )
        .await;
        resume_ready.push(r_ready);
        resume_post_delivery.push(r_first_out);
        resume_total.push(r_ready + r_first_out);

        let workload = resumed_run.workload.clone();
        drop(resumed_run);
        pool.remove(&workload).await;
    }

    let snap_size = snapshot_bytes.lock().unwrap().len();
    println!("\n=== ORION-MOLECULE REAL WASM LATENCY BENCHMARK (N={ITERATIONS}) ===");
    println!("Pool startup (precompile all wasm components once): {pool_load_ms:.1} ms");
    println!("Snapshot archive size (with serialized turns 1+2): {snap_size} bytes");
    println!(
        "FRESH   run ready:            median {:6.2} ms (p95 {:6.2} ms)",
        median_ms(&mut fresh_ready),
        p95_ms(&mut fresh_ready)
    );
    println!(
        "FRESH   delivery->1st output: median {:6.2} ms (p95 {:6.2} ms)",
        median_ms(&mut fresh_post_delivery),
        p95_ms(&mut fresh_post_delivery)
    );
    println!(
        "FRESH   total msg->1st out:   median {:6.2} ms (p95 {:6.2} ms)",
        median_ms(&mut fresh_total),
        p95_ms(&mut fresh_total)
    );
    println!(
        "RESUMED run ready (restore):  median {:6.2} ms (p95 {:6.2} ms)",
        median_ms(&mut resume_ready),
        p95_ms(&mut resume_ready)
    );
    println!(
        "RESUMED delivery->1st output: median {:6.2} ms (p95 {:6.2} ms)",
        median_ms(&mut resume_post_delivery),
        p95_ms(&mut resume_post_delivery)
    );
    println!(
        "RESUMED total msg->1st out:   median {:6.2} ms (p95 {:6.2} ms)",
        median_ms(&mut resume_total),
        p95_ms(&mut resume_total)
    );
    println!(
        "HOT     delivery->1st output: median {:6.2} ms (p95 {:6.2} ms)",
        median_ms(&mut hot_post_delivery),
        p95_ms(&mut hot_post_delivery)
    );
    println!(
        "Total real LLM turns completed: {}",
        model_calls.load(SeqCst)
    );

    let _ = std::fs::remove_dir_all(&comp_dir);
    let _ = std::fs::remove_dir_all(&runs_dir);
}
