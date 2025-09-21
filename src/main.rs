use chrono::{DateTime, Utc};
use futures_util::TryStreamExt;
use octocrab::{
    Octocrab,
    models::{RunId, workflows::WorkflowListArtifact},
};
use reqwest::header::AUTHORIZATION;
use rusqlite::{Connection, OptionalExtension, params};
use serde::Deserialize;
use serde_json::Value;
use std::sync::atomic::Ordering;
use std::{fs, pin::pin, sync::atomic::AtomicBool};
use tokio::fs as tokio_fs;
use tokio::io::AsyncWriteExt;
use tokio::task;
use tokio::task::JoinHandle;
use zip::ZipArchive;

#[derive(Deserialize)]
struct TestResult {
    flaky: bool,
    path: String,
    issues: Vec<Value>,
}

fn sizeof_fmt(num: usize) -> String {
    let suffixes = ["B", "Ki", "Mi", "Gi", "Ti", "Pi", "Ei", "Zi"];
    let mut i = 0;
    let mut n = num as f64;
    while n >= 1024.0 && i < suffixes.len() - 1 {
        n /= 1024.0;
        i += 1;
    }
    format!("{:.1}{}", n, suffixes[i])
}

async fn async_http_download(url: &str, dest: &str, token: &str) -> anyhow::Result<()> {
    let client = reqwest::Client::builder()
        .user_agent("servo-intermittent-detector/0.1")
        .build()?;
    let mut resp = client
        .get(url)
        .header(AUTHORIZATION, format!("Bearer {}", token))
        .send()
        .await?;
    let mut file = tokio_fs::File::create(dest).await?;
    while let Some(chunk) = resp.chunk().await? {
        file.write_all(&chunk).await?;
    }
    Ok(())
}

struct Row {
    workflow_id: u64,
    test_name: String,
    issue_number: Option<i64>,
    timestamp: DateTime<Utc>,
}

async fn handle_artifact_download(
    run_id: RunId,
    created_at: DateTime<Utc>,
    artifact: WorkflowListArtifact,
    token: &str,
    tx: tokio::sync::mpsc::UnboundedSender<Row>,
) -> anyhow::Result<()> {
    if SHUTDOWN_SIGNAL.load(std::sync::atomic::Ordering::SeqCst) {
        return Ok(());
    }
    let run_id = run_id.0;
    println!(
        "Downloading artifact: {}, Size: {}",
        artifact.name,
        sizeof_fmt(artifact.size_in_bytes)
    );
    let url = artifact.archive_download_url.as_ref();
    tokio_fs::create_dir_all("zips").await?;
    let zip_path = format!("zips/{}.zip", run_id);
    async_http_download(url, &zip_path, token).await?;
    let extract_dir = format!("./tmp-extraction/{}", run_id);
    tokio_fs::create_dir_all(&extract_dir).await?;
    let file = fs::File::open(&zip_path)?;
    let mut archive = ZipArchive::new(file)?;
    archive.extract(&extract_dir)?;
    tokio_fs::remove_file(&zip_path).await?;
    let linux_dir = format!("{}/linux", extract_dir);
    if SHUTDOWN_SIGNAL.load(std::sync::atomic::Ordering::SeqCst) {
        tokio_fs::remove_dir_all(&extract_dir).await?;
        return Ok(());
    }
    for entry in fs::read_dir(&linux_dir)? {
        let entry = entry?;
        let path = entry.path();
        if path.extension().and_then(|s| s.to_str()) == Some("json") {
            let data = tokio_fs::read_to_string(&path).await?;
            let tests: Vec<TestResult> = serde_json::from_str(&data)?;
            for test in tests {
                if test.flaky {
                    let issue_num = test.issues.get(0).and_then(Value::as_i64);
                    tx.send(Row {
                        workflow_id: run_id,
                        test_name: test.path,
                        issue_number: issue_num,
                        timestamp: created_at,
                    })?;
                }
            }
        }
    }
    tokio_fs::remove_dir_all(&extract_dir).await?;
    Ok(())
}

static SHUTDOWN_SIGNAL: AtomicBool = AtomicBool::new(false);

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    ctrlc::set_handler(move || {
        if SHUTDOWN_SIGNAL.load(Ordering::SeqCst) {
            println!("Force exiting...");
            std::process::exit(1);
        }
        println!("Received Ctrl+C, shutting down...");
        SHUTDOWN_SIGNAL.store(true, Ordering::SeqCst);
    })
    .expect("Error setting Ctrl-C handler");
    let db_path = "intermittent_results.db";
    let conn = Connection::open(db_path)?;
    conn.execute(
        "CREATE TABLE IF NOT EXISTS intermittent_result (
            workflow_id INTEGER NOT NULL,
            test_name TEXT NOT NULL,
            issue_number INTEGER,
            timestamp DATETIME NOT NULL,
            PRIMARY KEY(workflow_id, test_name)
        )",
        [],
    )?;
    let token = std::env::var("GH_TOKEN").unwrap();
    let octocrab = Octocrab::builder()
        .personal_token(token.to_string())
        .build()?;
    let owner = "servo";
    let repo = "servo";

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<Row>();
    task::spawn_blocking(move || {
        let mut conn = Connection::open(db_path)?;
        loop {
            let batch_size: usize = 100;
            let mut messages = Vec::with_capacity(batch_size);
            rx.blocking_recv_many(&mut messages, batch_size);
            let tx = conn.transaction()?;
            for message in messages {
                tx.execute(
                    "INSERT OR IGNORE INTO intermittent_result (workflow_id, test_name, issue_number, timestamp) VALUES (?1, ?2, ?3, ?4)",
                    params![message.workflow_id, message.test_name, message.issue_number, message.timestamp],
                )?;
            }
            tx.commit()?;
        }
        Ok::<(), anyhow::Error>(())
    });
    let runs = octocrab
        .workflows(owner, repo)
        .list_runs("main.yml")
        .branch("main")
        .per_page(100)
        .page(1_u32)
        .send()
        .await?
        .into_stream(&octocrab);
    let mut runs = pin!(runs);
    let mut task_handles: Vec<JoinHandle<anyhow::Result<()>>> = Vec::new();
    while let Some(run) = runs.try_next().await? {
        if SHUTDOWN_SIGNAL.load(std::sync::atomic::Ordering::SeqCst) {
            break;
        }
        println!(
            "Workflow ID: {}, Status: {:?}, Created at: {}",
            run.id.0, run.status, run.created_at
        );
        let exists: bool = conn
            .query_row(
                "SELECT 1 FROM intermittent_result WHERE workflow_id = ?1",
                params![run.id.0],
                |_| Ok(()),
            )
            .optional()
            .map(|opt| opt.is_some())
            .unwrap_or(false);
        if exists {
            println!(
                "Workflow {} already exists in the database, skipping...",
                run.id.0
            );
            continue;
        }
        let artifacts = octocrab
            .actions()
            .list_workflow_run_artifacts(owner, repo, run.id)
            .send()
            .await?
            .value
            .unwrap()
            .into_stream(&octocrab);
        let mut artifacts = pin!(artifacts);
        if SHUTDOWN_SIGNAL.load(std::sync::atomic::Ordering::SeqCst) {
            break;
        }
        while let Some(artifact) = artifacts.try_next().await? {
            if artifact.name == "wpt-filtered-logs-linux" {
                if task_handles.len() >= 16 {
                    task_handles.retain(|t| !t.is_finished());
                    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                }
                let task = tokio::task::spawn({
                    handle_artifact_download(run.id, run.created_at, artifact, &token, tx.clone())
                });
                task_handles.push(task);
                break;
            }
        }
        task_handles.retain(|t| !t.is_finished());
    }
    for handle in task_handles {
        if let Err(e) = handle.await? {
            eprintln!("Error in task: {:?}", e);
        }
    }
    Ok(())
}
