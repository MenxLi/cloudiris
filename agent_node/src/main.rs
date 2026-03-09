mod config;
mod image_fetcher;
mod lfss_client;
mod protocol;
mod service_client;

use crate::config::{GlobalConfig, load_config};
use crate::image_fetcher::{fetch_image, image_extension_from_mime};
use crate::lfss_client::LfssClient;
use crate::protocol::{ExecuteResult, ImageData, ImageRecordSimple};
use crate::service_client::{IndexClient, JournalClient, JudgeClient};
use clap::Parser;
use reqwest::{Client, redirect::Policy};
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};
use tokio::sync::{Mutex, mpsc};
use tokio::time::{Duration, Instant, sleep, timeout};
use tracing::{error, info, warn};

type FetchResultWithImage = (ExecuteResult, ImageData);

#[derive(Debug, Parser)]
#[command(
    name = "agent_node",
    about = "Rust worker node for distributed crawler"
)]
struct Args {
    #[arg(short, long, value_name = "FILE")]
    config: Option<String>,

    #[arg(
        long,
        value_name = "FILTER",
        help = "Tracing filter, e.g. agent_node=info"
    )]
    log: Option<String>,
}

#[derive(Clone)]
struct GlobalState {
    image_record_tx: mpsc::Sender<ImageRecordSimple>,
    image_record_rx: Arc<Mutex<mpsc::Receiver<ImageRecordSimple>>>,

    result_pending_tx: mpsc::Sender<ExecuteResult>,
    result_pending_rx: Arc<Mutex<mpsc::Receiver<ExecuteResult>>>,

    judge_pending_tx: mpsc::Sender<FetchResultWithImage>,
    judge_pending_rx: Arc<Mutex<mpsc::Receiver<FetchResultWithImage>>>,

    lfss_upload_tx: mpsc::Sender<FetchResultWithImage>,
    lfss_upload_rx: Arc<Mutex<mpsc::Receiver<FetchResultWithImage>>>,

    image_record_len: Arc<AtomicU64>,
    result_pending_len: Arc<AtomicU64>,
    judge_pending_len: Arc<AtomicU64>,
    lfss_upload_len: Arc<AtomicU64>,

    image_record_cap: usize,
    result_pending_cap: usize,
    judge_pending_cap: usize,
    lfss_upload_cap: usize,
}

fn build_state(config: &GlobalConfig) -> GlobalState {
    let (image_record_tx, image_record_rx) = mpsc::channel(config.image_record_queue_size);
    let (result_pending_tx, result_pending_rx) = mpsc::channel(config.result_pending_queue_size);
    let (judge_pending_tx, judge_pending_rx) = mpsc::channel(config.judge_pending_queue_size);
    let (lfss_upload_tx, lfss_upload_rx) = mpsc::channel(config.lfss_upload_queue_size);

    GlobalState {
        image_record_tx,
        image_record_rx: Arc::new(Mutex::new(image_record_rx)),
        result_pending_tx,
        result_pending_rx: Arc::new(Mutex::new(result_pending_rx)),
        judge_pending_tx,
        judge_pending_rx: Arc::new(Mutex::new(judge_pending_rx)),
        lfss_upload_tx,
        lfss_upload_rx: Arc::new(Mutex::new(lfss_upload_rx)),
        image_record_len: Arc::new(AtomicU64::new(0)),
        result_pending_len: Arc::new(AtomicU64::new(0)),
        judge_pending_len: Arc::new(AtomicU64::new(0)),
        lfss_upload_len: Arc::new(AtomicU64::new(0)),
        image_record_cap: config.image_record_queue_size,
        result_pending_cap: config.result_pending_queue_size,
        judge_pending_cap: config.judge_pending_queue_size,
        lfss_upload_cap: config.lfss_upload_queue_size,
    }
}

impl GlobalState {
    fn queue_len(len: &AtomicU64) -> usize {
        len.load(Ordering::Relaxed) as usize
    }

    fn print_queue_capacity(&self) {
        let q1 = Self::queue_len(&self.image_record_len);
        let q2 = Self::queue_len(&self.result_pending_len);
        let q3 = Self::queue_len(&self.judge_pending_len);
        let q4 = Self::queue_len(&self.lfss_upload_len);
        info!(
            img = format!(
                "{q1}/{} ({:.1}%)",
                self.image_record_cap,
                pct(q1, self.image_record_cap)
            ),
            res = format!(
                "{q2}/{} ({:.1}%)",
                self.result_pending_cap,
                pct(q2, self.result_pending_cap)
            ),
            jdg = format!(
                "{q3}/{} ({:.1}%)",
                self.judge_pending_cap,
                pct(q3, self.judge_pending_cap)
            ),
            upl = format!(
                "{q4}/{} ({:.1}%)",
                self.lfss_upload_cap,
                pct(q4, self.lfss_upload_cap)
            ),
            "queue capacities",
        );
    }
}

fn pct(v: usize, max: usize) -> f64 {
    if max == 0 {
        return 0.0;
    }
    (v as f64 / max as f64) * 100.0
}

fn backoff_secs(mut n_failed: u32) -> u64 {
    // first 2 failures wait for 1s,
    let mut secs = 1u64;
    n_failed = if n_failed < 3 { 0 } else { n_failed - 2 };
    // then double the wait time for each subsequent failure, up to 60s
    for _ in 0..n_failed {
        secs = secs.saturating_mul(2);
        if secs >= 60 {
            return 60;
        }
    }
    secs.min(60)
}

async fn queue_send<T>(tx: &mpsc::Sender<T>, len: &AtomicU64, value: T) -> anyhow::Result<()> {
    tx.send(value)
        .await
        .map_err(|_| anyhow::anyhow!("channel send failed"))?;
    len.fetch_add(1, Ordering::Relaxed);
    Ok(())
}

async fn queue_recv<T>(rx: &Arc<Mutex<mpsc::Receiver<T>>>, len: &AtomicU64) -> Option<T> {
    let mut guard = rx.lock().await;
    let item = guard.recv().await;
    if item.is_some() {
        len.fetch_sub(1, Ordering::Relaxed);
    }
    item
}

async fn queue_recv_timeout<T>(
    rx: &Arc<Mutex<mpsc::Receiver<T>>>,
    len: &AtomicU64,
    wait: Duration,
) -> Option<T> {
    let mut guard = rx.lock().await;
    let item = timeout(wait, guard.recv()).await.ok().flatten();
    if item.is_some() {
        len.fetch_sub(1, Ordering::Relaxed);
    }
    item
}

async fn index_task(client: Client, state: GlobalState, config: Arc<GlobalConfig>) {
    let index_client = match IndexClient::new(client, &config.index_service_url) {
        Ok(c) => c,
        Err(err) => {
            error!(error = %err, "index task init failed");
            return;
        }
    };

    let mut n_failed = 0u32;
    loop {
        let free_slots = state
            .image_record_cap
            .saturating_sub(GlobalState::queue_len(&state.image_record_len));
        if free_slots <= config.index_batch_size / 2 {
            sleep(Duration::from_secs_f64(config.index_idle_sleep_secs)).await;
            continue;
        }

        let fetch_count = config.index_batch_size.min(free_slots);
        match index_client.get_next(fetch_count).await {
            Ok(records) => {
                for record in records {
                    if let Err(err) =
                        queue_send(&state.image_record_tx, &state.image_record_len, record).await
                    {
                        warn!(error = %err, "image record queue closed");
                        return;
                    }
                    tokio::task::yield_now().await;
                }
                n_failed = 0;
            }
            Err(err) => {
                n_failed += 1;
                let delay = backoff_secs(n_failed);
                warn!(error = %err, delay_secs = delay, "error fetching records, retrying");
                sleep(Duration::from_secs(delay)).await;
            }
        }
    }
}

async fn fetch_task(client: Client, state: GlobalState, config: Arc<GlobalConfig>) {
    let mut success_rate = 0.5f64;
    let alpha = 0.95f64;
    let mut next_print = config.fetch_stats_interval.max(1) as i64;
    let mut prev_print = Instant::now();

    loop {
        let Some(record) = queue_recv(&state.image_record_rx, &state.image_record_len).await else {
            warn!("image record queue closed");
            return;
        };

        let (exec_res, img_data) = fetch_image(&client, &record).await;
        if let Some(img) = img_data {
            if let Err(err) = queue_send(
                &state.judge_pending_tx,
                &state.judge_pending_len,
                (exec_res, img),
            )
            .await
            {
                warn!(error = %err, "judge pending queue closed");
                return;
            }
            success_rate = alpha * success_rate + (1.0 - alpha);
        } else {
            if let Err(err) = queue_send(
                &state.result_pending_tx,
                &state.result_pending_len,
                exec_res,
            )
            .await
            {
                warn!(error = %err, "result pending queue closed");
                return;
            }
            success_rate = alpha * success_rate;
        }

        next_print -= 1;
        if next_print <= 0 {
            let elapsed = prev_print.elapsed();
            prev_print = Instant::now();
            info!(
                success_rate_pct = format!("{:.2}%", success_rate * 100.0),
                group_elapsed = format!("{:.2}s", elapsed.as_secs_f64()),
                "fetch stats"
            );
            next_print = config.fetch_stats_interval.max(1) as i64;
        }
        tokio::task::yield_now().await;
    }
}

async fn result_upload_task(client: Client, state: GlobalState, config: Arc<GlobalConfig>) {
    let journal_client = match JournalClient::new(
        client, 
        &config.result_upload_service_url, 
        std::env::var("LFSS_TOKEN").ok()    // use LFSS_TOKEN for simplicity
    ) {
        Ok(c) => c,
        Err(err) => {
            error!(error = %err, "result upload task journal client init failed");
            return;
        }
    };

    let mut n_failed = 0u32;
    let mut batch = Vec::with_capacity(config.result_upload_batch_size);

    loop {
        if batch.len() < config.result_upload_batch_size {
            if let Some(item) = queue_recv_timeout(
                &state.result_pending_rx,
                &state.result_pending_len,
                Duration::from_secs_f64(config.result_upload_wait_timeout_secs),
            )
            .await
            {
                batch.push(item);
                continue;
            }
        }

        if batch.is_empty() {
            continue;
        }

        match journal_client.log_results(&batch).await {
            Ok(()) => {
                batch.clear();
                n_failed = 0;
            }
            Err(err) => {
                n_failed += 1;
                let delay = backoff_secs(n_failed);
                let sample_ids = batch
                    .iter()
                    .take(3)
                    .map(|x| x.sample_id.clone())
                    .collect::<Vec<_>>();
                warn!(
                    error = %err,
                    delay_secs = delay,
                    batch_size = batch.len(),
                    sample_ids = ?sample_ids,
                    "error uploading results, retrying"
                );
                sleep(Duration::from_secs(delay)).await;
            }
        }
    }
}

async fn judge_task(client: Client, state: GlobalState, config: Arc<GlobalConfig>) {
    let judge_client = match JudgeClient::new(client, &config.judge_service_url) {
        Ok(c) => c,
        Err(err) => {
            error!(error = %err, "judge task init failed");
            return;
        }
    };

    let mut n_failed = 0u32;
    let mut batch = Vec::with_capacity(config.judge_batch_size);

    loop {
        if batch.len() < config.judge_batch_size {
            if let Some(item) = queue_recv_timeout(
                &state.judge_pending_rx,
                &state.judge_pending_len,
                Duration::from_secs_f64(config.judge_wait_timeout_secs),
            )
            .await
            {
                batch.push(item);
                continue;
            }
        }

        if batch.is_empty() {
            continue;
        }

        let transport_images = batch
            .iter()
            .map(|(_, img)| img.transport_data.clone())
            .collect::<Vec<_>>();

        match judge_client.classify(&transport_images).await {
            Ok(classifications) => {
                if classifications.len() != batch.len() {
                    n_failed += 1;
                    let delay = backoff_secs(n_failed);
                    warn!(
                        returned = classifications.len(),
                        expected = batch.len(),
                        delay_secs = delay,
                        "judge returned mismatched batch length"
                    );
                    sleep(Duration::from_secs(delay)).await;
                    continue;
                }

                for ((exec_res, img_data), is_valid) in batch.drain(..).zip(classifications) {
                    let send_res = if !is_valid {
                        queue_send(
                            &state.result_pending_tx,
                            &state.result_pending_len,
                            exec_res,
                        )
                        .await
                    } else {
                        queue_send(
                            &state.lfss_upload_tx,
                            &state.lfss_upload_len,
                            (exec_res, img_data),
                        )
                        .await
                    };

                    if let Err(err) = send_res {
                        warn!(error = %err, "downstream queue closed");
                        return;
                    }
                }
                n_failed = 0;
            }
            Err(err) => {
                n_failed += 1;
                let delay = backoff_secs(n_failed);
                let sample_ids = batch
                    .iter()
                    .take(3)
                    .map(|item| item.0.sample_id.clone())
                    .collect::<Vec<_>>();
                warn!(
                    error = %err,
                    delay_secs = delay,
                    batch_size = batch.len(),
                    sample_ids = ?sample_ids,
                    "error in judge task, retrying"
                );
                sleep(Duration::from_secs(delay)).await;
            }
        }
    }
}

async fn lfss_upload_task(client: Client, state: GlobalState, config: Arc<GlobalConfig>) {
    let index_client = match IndexClient::new(client.clone(), &config.index_service_url) {
        Ok(c) => c,
        Err(err) => {
            error!(error = %err, "lfss upload task index client init failed");
            return;
        }
    };
    let journal_client = match JournalClient::new(
        client.clone(), 
        &config.result_upload_service_url, 
        std::env::var("LFSS_TOKEN").ok()    // use LFSS_TOKEN for simplicity
    ) {
        Ok(c) => c,
        Err(err) => {
            error!(error = %err, "result upload task journal client init failed");
            return;
        }
    };
    let lfss_client = match LfssClient::from_env(client) {
        Ok(c) => c,
        Err(err) => {
            error!(error = %err, "lfss upload task client init failed");
            return;
        }
    };

    let mut n_failed = 0u32;
    loop {
        let Some((exec_res, img_data)) =
            queue_recv(&state.lfss_upload_rx, &state.lfss_upload_len).await
        else {
            warn!("lfss upload queue closed");
            return;
        };

        loop {
            let file_extension = image_extension_from_mime(&img_data.mime_type);
            let image_filename = format!(
                "{}{}/{}.{}",
                config.lfss_upload_dir, exec_res.chunk_id, exec_res.sample_id, file_extension
            );
            let record_filename = format!(
                "{}{}/{}.json",
                config.lfss_upload_dir, exec_res.chunk_id, exec_res.sample_id
            );

            let run = async {
                let full_record = index_client.get_record(&exec_res.sample_id).await?;
                lfss_client
                    .put(&image_filename, &img_data.data, "overwrite")
                    .await?;
                if let Some(record) = full_record.as_ref() {
                    lfss_client
                        .put_json(&record_filename, record, "overwrite")
                        .await?;
                }
                journal_client.log_results(&[exec_res.clone()]).await?;
                anyhow::Ok(())
            }
            .await;

            match run {
                Ok(()) => {
                    n_failed = 0;
                    break;
                }
                Err(err) => {
                    n_failed += 1;
                    let delay = backoff_secs(n_failed);
                    warn!(
                        error = %err,
                        sample_id = %exec_res.sample_id,
                        delay_secs = delay,
                        "error uploading to LFSS, retrying"
                    );
                    sleep(Duration::from_secs(delay)).await;
                }
            }
        }
    }
}

async fn print_queue_status_task(state: GlobalState, interval: Duration) {
    loop {
        state.print_queue_capacity();
        sleep(interval).await;
    }
}

#[tokio::main(flavor = "multi_thread")]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    let log_filter = args
        .log
        .or_else(|| std::env::var("RUST_LOG").ok())
        .unwrap_or_else(|| "agent_node=info".to_string());

    tracing_subscriber::fmt()
        .with_env_filter(log_filter)
        .compact()
        .init();

    let config = Arc::new(load_config(args.config.as_deref())?);
    let state = build_state(&config);

    let http_client_builder_base = || {
        Client::builder()
            .timeout(Duration::from_secs(120))
            .tcp_keepalive(Duration::from_secs(10))
            .redirect(Policy::limited(10))
    };
    let client_internal = http_client_builder_base()
        .connect_timeout(Duration::from_secs(10))
        .pool_idle_timeout(Duration::from_secs(120))
        .pool_max_idle_per_host(128)
        .build()?;
    let client_external = http_client_builder_base()
        .connect_timeout(Duration::from_secs(5))
        .pool_idle_timeout(Duration::from_secs(10))
        .pool_max_idle_per_host(16)
        .build()?;

    info!(
        n_index_workers = config.n_index_workers,
        n_fetch_workers = config.n_fetch_workers,
        n_judge_workers = config.n_judge_workers,
        n_result_upload_workers = config.n_result_upload_workers,
        n_lfss_upload_workers = config.n_lfss_upload_workers,
        "agent node started"
    );

    let mut tasks = Vec::new();

    for _ in 0..config.n_index_workers {
        let c = client_internal.clone();
        let s = state.clone();
        let cfg = config.clone();
        tasks.push(tokio::spawn(async move {
            index_task(c, s, cfg).await;
        }));
    }

    for _ in 0..config.n_fetch_workers {
        let c = client_external.clone();
        let s = state.clone();
        let cfg = config.clone();
        tasks.push(tokio::spawn(async move {
            fetch_task(c, s, cfg).await;
        }));
    }

    for _ in 0..config.n_judge_workers {
        let c = client_internal.clone();
        let s = state.clone();
        let cfg = config.clone();
        tasks.push(tokio::spawn(async move {
            judge_task(c, s, cfg).await;
        }));
    }

    for _ in 0..config.n_result_upload_workers {
        let c = client_internal.clone();
        let s = state.clone();
        let cfg = config.clone();
        tasks.push(tokio::spawn(async move {
            result_upload_task(c, s, cfg).await;
        }));
    }

    for _ in 0..config.n_lfss_upload_workers {
        let c = client_internal.clone();
        let s = state.clone();
        let cfg = config.clone();
        tasks.push(tokio::spawn(async move {
            lfss_upload_task(c, s, cfg).await;
        }));
    }

    tasks.push(tokio::spawn(print_queue_status_task(
        state,
        Duration::from_secs(config.queue_print_interval_secs),
    )));

    for task in tasks {
        if let Err(err) = task.await {
            error!(error = %err, "worker task crashed");
        }
    }

    Ok(())
}
