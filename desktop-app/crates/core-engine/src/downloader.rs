use crate::autotune::SmartAutoTuner;
use crate::journal::IntervalJournal;
use crate::models::{
    AppSettings, DownloadTask, ExtractionJob, HandoffEvent, Segment, TaskStatus, TelemetryMetrics,
    TelemetrySnapshot,
};
use crate::network::NetworkManager;
use crate::platform::{self, PositionalWriter};
use crate::resolvers::LinkManager;
use crate::store::SqliteStore;
use crate::unpacker::ArchiveExtractor;
use crate::utils::{extract_candidate_filename, natural_cmp, origin_referer, sanitize_filename};
use futures_util::StreamExt;
use http_body_util::BodyExt;
use parking_lot::Mutex;
use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::{mpsc, oneshot, Notify, Semaphore};
use tokio::task::{AbortHandle, JoinHandle};
use wreq_util::Profile;

struct ConnGuard<'a> {
    net_mgr: &'a NetworkManager,
    ip: String,
}

impl Drop for ConnGuard<'_> {
    fn drop(&mut self) {
        self.net_mgr.decrement_connections(&self.ip);
    }
}

fn delete_task_files_bg(files: Vec<(String, String)>) {
    if files.is_empty() {
        return;
    }
    std::thread::spawn(move || {
        // Brief pause so aborted segment tasks finish dropping file handles on Windows
        std::thread::sleep(Duration::from_millis(120));
        for (dir, name) in files {
            if dir.is_empty() || name.is_empty() {
                continue;
            }
            let base = PathBuf::from(&dir);
            let part_path = base.join(format!("{name}.part"));
            let final_path = base.join(&name);
            for p in [part_path, final_path] {
                if p.exists() {
                    if std::fs::remove_file(&p).is_err() {
                        std::thread::sleep(Duration::from_millis(150));
                        let _ = std::fs::remove_file(&p);
                    }
                }
            }
        }
    });
}

pub struct TokenBucketLimiter {
    rate_bytes_sec: Mutex<f64>,
    next_free: tokio::sync::Mutex<Instant>,
}

impl TokenBucketLimiter {
    pub fn new(rate_mbps: f64) -> Self {
        Self {
            rate_bytes_sec: Mutex::new(if rate_mbps > 0.0 {
                rate_mbps * 1024.0 * 1024.0
            } else {
                0.0
            }),
            next_free: tokio::sync::Mutex::new(Instant::now()),
        }
    }

    pub fn set_rate(&self, rate_mbps: f64) {
        *self.rate_bytes_sec.lock() = if rate_mbps > 0.0 {
            rate_mbps * 1024.0 * 1024.0
        } else {
            0.0
        };
    }

    pub async fn consume(&self, amount: usize) {
        let rate = *self.rate_bytes_sec.lock();
        if rate <= 0.0 || amount == 0 {
            return;
        }
        let wait_dur = {
            let mut cursor = self.next_free.lock().await;
            let now = Instant::now();
            let min_cursor = now - Duration::from_millis(250);
            if *cursor < min_cursor {
                *cursor = min_cursor;
            }
            *cursor += Duration::from_secs_f64(amount as f64 / rate);
            cursor.saturating_duration_since(now)
        };
        if wait_dur > Duration::from_millis(5) {
            tokio::time::sleep(wait_dur.min(Duration::from_secs(2))).await;
        }
    }
}

pub struct DownloadEngine {
    pub store: Arc<SqliteStore>,
    pub link_mgr: Arc<LinkManager>,
    pub net_mgr: Arc<NetworkManager>,
    pub auto_tuner: Arc<SmartAutoTuner>,
    pub settings: Arc<Mutex<AppSettings>>,
    pub tasks: Arc<Mutex<Vec<DownloadTask>>>,
    pub journals: Arc<Mutex<HashMap<String, IntervalJournal>>>,
    journal_last_flush: Arc<Mutex<HashMap<String, Instant>>>,
    journal_dirty: Arc<Mutex<std::collections::HashSet<String>>>,
    auto_retry_state: Arc<Mutex<HashMap<String, (u32, Instant)>>>,
    pub extraction_jobs: Arc<Mutex<HashMap<String, ExtractionJob>>>,
    pub handoff_events: Arc<Mutex<Vec<HandoffEvent>>>,
    active_handles: Arc<Mutex<HashMap<String, JoinHandle<()>>>>,
    segment_handles: Arc<Mutex<HashMap<String, Vec<AbortHandle>>>>,
    task_assigned_ip: Arc<Mutex<HashMap<String, String>>>,
    pinned_handoff_ip: Arc<Mutex<HashMap<String, String>>>,
    disk_space_cache: Arc<Mutex<HashMap<PathBuf, (Instant, u64)>>>,
    extract_sem: Arc<Semaphore>,
    limiter: Arc<TokenBucketLimiter>,
    queue_notify: Arc<Notify>,
}

enum DiskWriteMsg {
    Chunk {
        seg_idx: usize,
        offset: u64,
        data: Vec<u8>,
    },
    Flush(oneshot::Sender<std::io::Result<()>>),
}

struct DiskWriterActor {
    tx: mpsc::Sender<DiskWriteMsg>,
}

impl DiskWriterActor {
    const MAX_COALESCE_BYTES: usize = 16 * 1024 * 1024;

    fn spawn<F>(writer: PositionalWriter, mut on_commit: F) -> Self
    where
        F: FnMut(&[(usize, u64, u64)]) + Send + 'static,
    {
        let (tx, mut rx) = mpsc::channel::<DiskWriteMsg>(32);
        let _ = std::thread::Builder::new()
            .name("ph-disk-writer".to_string())
            .spawn(move || {
                let mut first_err: Option<std::io::Error> = None;
                let mut batch: Vec<(usize, u64, Vec<u8>)> = Vec::with_capacity(16);

                let mut flush_batch = |batch: &mut Vec<(usize, u64, Vec<u8>)>,
                                       first_err: &mut Option<std::io::Error>| {
                    if batch.is_empty() || first_err.is_some() {
                        batch.clear();
                        return;
                    }
                    batch.sort_by_key(|(_, off, _)| *off);
                    let mut i = 0;
                    while i < batch.len() {
                        let start_off = batch[i].1;
                        let mut end_off = start_off + batch[i].2.len() as u64;
                        let mut j = i + 1;
                        let mut total_len = batch[i].2.len();
                        while j < batch.len()
                            && batch[j].1 == end_off
                            && total_len + batch[j].2.len() <= Self::MAX_COALESCE_BYTES
                        {
                            total_len += batch[j].2.len();
                            end_off += batch[j].2.len() as u64;
                            j += 1;
                        }
                        if j == i + 1 {
                            let sidx = batch[i].0;
                            let len = batch[i].2.len() as u64;
                            match writer.write_at(start_off, &batch[i].2) {
                                Ok(_) => on_commit(&[(sidx, start_off, len)]),
                                Err(e) => {
                                    *first_err = Some(e);
                                    break;
                                }
                            }
                        } else {
                            let mut merged = Vec::with_capacity(total_len);
                            let mut meta = Vec::with_capacity(j - i);
                            for k in i..j {
                                meta.push((batch[k].0, batch[k].1, batch[k].2.len() as u64));
                                merged.extend_from_slice(&batch[k].2);
                            }
                            match writer.write_at(start_off, &merged) {
                                Ok(_) => on_commit(&meta),
                                Err(e) => {
                                    *first_err = Some(e);
                                    break;
                                }
                            }
                        }
                        i = j;
                    }
                    batch.clear();
                };

                while let Some(msg) = rx.blocking_recv() {
                    match msg {
                        DiskWriteMsg::Chunk { seg_idx, offset, data } => {
                            batch.push((seg_idx, offset, data));
                            let mut flush_reply = None;
                            while let Ok(nxt) = rx.try_recv() {
                                match nxt {
                                    DiskWriteMsg::Chunk { seg_idx: s2, offset: o2, data: d2 } => {
                                        batch.push((s2, o2, d2));
                                        let cur_bytes: usize = batch.iter().map(|(_, _, b)| b.len()).sum();
                                        if cur_bytes >= Self::MAX_COALESCE_BYTES {
                                            break;
                                        }
                                    }
                                    DiskWriteMsg::Flush(rep) => {
                                        flush_reply = Some(rep);
                                        break;
                                    }
                                }
                            }
                            flush_batch(&mut batch, &mut first_err);
                            if let Some(rep) = flush_reply {
                                let res = if let Some(ref e) = first_err {
                                    Err(std::io::Error::new(e.kind(), e.to_string()))
                                } else {
                                    writer.sync_all()
                                };
                                let _ = rep.send(res);
                            }
                        }
                        DiskWriteMsg::Flush(rep) => {
                            flush_batch(&mut batch, &mut first_err);
                            let res = if let Some(ref e) = first_err {
                                Err(std::io::Error::new(e.kind(), e.to_string()))
                            } else {
                                writer.sync_all()
                            };
                            let _ = rep.send(res);
                        }
                    }
                }
            });
        Self { tx }
    }

    async fn write(&self, seg_idx: usize, offset: u64, data: Vec<u8>) -> anyhow::Result<()> {
        self.tx
            .send(DiskWriteMsg::Chunk { seg_idx, offset, data })
            .await
            .map_err(|_| anyhow::anyhow!("Disk writer actor terminated unexpectedly"))
    }

    async fn flush(&self) -> anyhow::Result<()> {
        let (rep_tx, rep_rx) = oneshot::channel();
        self.tx
            .send(DiskWriteMsg::Flush(rep_tx))
            .await
            .map_err(|_| anyhow::anyhow!("Disk writer actor closed before flush"))?;
        rep_rx
            .await
            .map_err(|_| anyhow::anyhow!("Disk writer flush response dropped"))??;
        Ok(())
    }
}

struct SegRuntime {
    start_byte: u64,
    end_byte: u64,
    committed_bytes: u64,
    in_flight: u64,
    unflushed: u64,
    speed_bytes_sec: f64,
    started_at: Instant,
    active: bool,
    completed: bool,
}

struct ActiveSegCoordinator {
    segs: Vec<SegRuntime>,
}

impl ActiveSegCoordinator {
    const MIN_SPLIT_BYTES: u64 = 1024 * 1024;

    fn from_slices(slices: &[(u64, u64)]) -> Self {
        let now = Instant::now();
        Self {
            segs: slices
                .iter()
                .map(|&(s, e)| SegRuntime {
                    start_byte: s,
                    end_byte: e,
                    committed_bytes: 0,
                    in_flight: 0,
                    unflushed: 0,
                    speed_bytes_sec: 0.0,
                    started_at: now,
                    active: true,
                    completed: false,
                })
                .collect(),
        }
    }

    fn active_count(&self) -> usize {
        self.segs.iter().filter(|s| s.active && !s.completed).count()
    }

    fn push_slice(&mut self, start_byte: u64, end_byte: u64) -> usize {
        let idx = self.segs.len();
        self.segs.push(SegRuntime {
            start_byte,
            end_byte,
            committed_bytes: 0,
            in_flight: 0,
            unflushed: 0,
            speed_bytes_sec: 0.0,
            started_at: Instant::now(),
            active: true,
            completed: false,
        });
        idx
    }

    fn range_bounds(&self, idx: usize) -> (u64, u64) {
        self.segs
            .get(idx)
            .map(|s| (s.start_byte, s.end_byte))
            .unwrap_or((1, 0))
    }

    fn try_bisect_straggler(&mut self, max_active: usize) -> Option<(usize, u64, u64)> {
        if self.active_count() >= max_active {
            return None;
        }
        let mut best_idx: Option<usize> = None;
        let mut best_rem = 0u64;
        let mut best_curr_pos = 0u64;

        for (i, s) in self.segs.iter().enumerate() {
            if !s.active || s.completed || s.start_byte > s.end_byte {
                continue;
            }
            let total = s.end_byte.saturating_sub(s.start_byte).saturating_add(1);
            let accounted = s.committed_bytes + s.in_flight + s.unflushed;
            let rem = total.saturating_sub(accounted);
            if rem >= Self::MIN_SPLIT_BYTES && rem > best_rem {
                best_rem = rem;
                best_idx = Some(i);
                best_curr_pos = s.start_byte + accounted;
            }
        }

        let idx = best_idx?;
        let old_end = self.segs[idx].end_byte;
        let mid = best_curr_pos + (best_rem / 2);
        if mid <= best_curr_pos || mid >= old_end {
            return None;
        }
        self.segs[idx].end_byte = mid;
        let new_start = mid + 1;
        let new_idx = self.segs.len();
        self.segs.push(SegRuntime {
            start_byte: new_start,
            end_byte: old_end,
            committed_bytes: 0,
            in_flight: 0,
            unflushed: 0,
            speed_bytes_sec: 0.0,
            started_at: Instant::now(),
            active: true,
            completed: false,
        });
        Some((new_idx, new_start, old_end))
    }

    /// Preemptively takes over the remaining bytes of a severely stalled segment (>4s at <10% of fast_ewma).
    fn try_preempt_straggler(&mut self, max_active: usize, fast_ewma: f64) -> Option<(usize, u64, u64, usize)> {
        if self.active_count() >= max_active || fast_ewma < 2.0 * 1024.0 * 1024.0 {
            return None;
        }
        let slow_cutoff = fast_ewma * 0.10;
        let mut best_idx: Option<usize> = None;
        let mut best_rem = 0u64;
        let mut best_curr_pos = 0u64;

        for (i, s) in self.segs.iter().enumerate() {
            if !s.active || s.completed || s.start_byte > s.end_byte {
                continue;
            }
            if s.started_at.elapsed().as_secs_f64() < 4.0 || s.speed_bytes_sec >= slow_cutoff {
                continue;
            }
            let total = s.end_byte.saturating_sub(s.start_byte).saturating_add(1);
            let accounted = s.committed_bytes + s.in_flight + s.unflushed;
            let rem = total.saturating_sub(accounted);
            if rem >= Self::MIN_SPLIT_BYTES && rem > best_rem {
                best_rem = rem;
                best_idx = Some(i);
                best_curr_pos = s.start_byte + accounted;
            }
        }

        let idx = best_idx?;
        let old_end = self.segs[idx].end_byte;
        let start_b = self.segs[idx].start_byte;
        if best_curr_pos <= start_b {
            self.segs[idx].start_byte = 1;
            self.segs[idx].end_byte = 0;
        } else {
            self.segs[idx].end_byte = best_curr_pos - 1;
        }
        self.segs[idx].active = false;
        self.segs[idx].speed_bytes_sec = 0.0;

        let new_idx = self.segs.len();
        self.segs.push(SegRuntime {
            start_byte: best_curr_pos,
            end_byte: old_end,
            committed_bytes: 0,
            in_flight: 0,
            unflushed: 0,
            speed_bytes_sec: 0.0,
            started_at: Instant::now(),
            active: true,
            completed: false,
        });
        Some((new_idx, best_curr_pos, old_end, idx))
    }
}

impl DownloadEngine {
    const JOURNAL_FLUSH_INTERVAL: Duration = Duration::from_millis(1500);
    const AUTO_RETRY_MAX_ROUNDS: u32 = 3;
    const AUTO_RETRY_BASE_SECS: u64 = 30;

    pub fn new(db_path: &Path, legacy_json_path: Option<&Path>) -> anyhow::Result<Arc<Self>> {
        let store = SqliteStore::open(db_path)?;
        if let Some(leg) = legacy_json_path {
            store.migrate_legacy_json_if_needed(leg);
        }

        let settings = store.load_settings();
        let mut tasks = store.load_tasks();
        let mut journals = HashMap::new();

        for t in &mut tasks {
            if matches!(t.status, TaskStatus::Downloading | TaskStatus::Resolving) {
                t.status = if settings.auto_resume_on_start {
                    TaskStatus::Queued
                } else {
                    TaskStatus::Paused
                };
            }
            t.speed_bytes_sec = 0.0;
            t.eta_seconds = None;
            t.segments.clear();

            if t.status != TaskStatus::Completed && !t.destination_dir.is_empty() && !t.filename.is_empty() {
                let final_path = PathBuf::from(&t.destination_dir).join(&t.filename);
                let part_path = PathBuf::from(&t.destination_dir).join(format!("{}.part", t.filename));
                if final_path.exists() && !part_path.exists() {
                    if let Ok(meta) = std::fs::metadata(&final_path) {
                        if meta.len() > 0 {
                            t.file_size = meta.len();
                            t.downloaded_bytes = meta.len();
                            t.status = TaskStatus::Completed;
                        }
                    }
                } else {
                    let mut ivs = store.load_task_intervals(&t.id);
                    if ivs.is_empty() && part_path.exists() && t.file_size > 0 {
                        ivs = platform::query_allocated_ranges(&part_path, t.file_size);
                    }
                    if !ivs.is_empty() && t.file_size > 0 {
                        let j = IntervalJournal::from_intervals(t.file_size, ivs);
                        t.downloaded_bytes = j.total_downloaded();
                        journals.insert(t.id.clone(), j);
                    }
                }
            }
        }

        let extraction_jobs = store.load_extraction_jobs();
        let link_mgr = Arc::new(LinkManager::new(Some(settings.rd_token.clone())));
        let net_mgr = Arc::new(NetworkManager::new(0.35, 3));
        let auto_tuner = Arc::new(SmartAutoTuner::new(settings.auto_tune));
        let limiter = Arc::new(TokenBucketLimiter::new(settings.speed_limit_mbps));

        let engine = Arc::new(Self {
            store,
            link_mgr,
            net_mgr,
            auto_tuner,
            settings: Arc::new(Mutex::new(settings)),
            tasks: Arc::new(Mutex::new(tasks)),
            journals: Arc::new(Mutex::new(journals)),
            journal_last_flush: Arc::new(Mutex::new(HashMap::new())),
            journal_dirty: Arc::new(Mutex::new(std::collections::HashSet::new())),
            auto_retry_state: Arc::new(Mutex::new(HashMap::new())),
            extraction_jobs: Arc::new(Mutex::new(extraction_jobs)),
            handoff_events: Arc::new(Mutex::new(Vec::new())),
            active_handles: Arc::new(Mutex::new(HashMap::new())),
            segment_handles: Arc::new(Mutex::new(HashMap::new())),
            task_assigned_ip: Arc::new(Mutex::new(HashMap::new())),
            pinned_handoff_ip: Arc::new(Mutex::new(HashMap::new())),
            disk_space_cache: Arc::new(Mutex::new(HashMap::new())),
            extract_sem: Arc::new(Semaphore::new(1)),
            limiter,
            queue_notify: Arc::new(Notify::new()),
        });

        engine.spawn_background_loops();
        Ok(engine)
    }

    fn cached_disk_free(&self, dir: &Path) -> u64 {
        let key = dir.to_path_buf();
        {
            let cache = self.disk_space_cache.lock();
            if let Some(&(ts, free)) = cache.get(&key) {
                if ts.elapsed() < Duration::from_secs(3) {
                    return free;
                }
            }
        }
        let free = platform::available_disk_space(dir).unwrap_or(0);
        self.disk_space_cache.lock().insert(key, (Instant::now(), free));
        free
    }

    fn spawn_background_loops(self: &Arc<Self>) {
        let eng = Arc::clone(self);
        tokio::spawn(async move {
            eng.queue_loop().await;
        });

        let eng_cp = Arc::clone(self);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(5)).await;
                eng_cp.flush_all_dirty_journals();
                let snapshot = eng_cp.tasks.lock().clone();
                eng_cp.store.enqueue_tasks(snapshot);
            }
        });
    }

    fn flush_journal_if_due(&self, task_id: &str, force: bool) {
        let should_write = if force {
            self.journal_dirty.lock().remove(task_id)
                || self.journals.lock().contains_key(task_id)
        } else {
            let now = Instant::now();
            let mut last_map = self.journal_last_flush.lock();
            let due = last_map
                .get(task_id)
                .map(|&t| now.duration_since(t) >= Self::JOURNAL_FLUSH_INTERVAL)
                .unwrap_or(true);
            if due {
                last_map.insert(task_id.to_string(), now);
                self.journal_dirty.lock().remove(task_id);
                true
            } else {
                self.journal_dirty.lock().insert(task_id.to_string());
                false
            }
        };

        if should_write {
            let ivs_opt = self.journals.lock().get(task_id).map(|j| j.intervals.clone());
            if let Some(ivs) = ivs_opt {
                if force {
                    let _ = self.store.save_task_intervals(task_id, &ivs);
                    self.journal_last_flush.lock().insert(task_id.to_string(), Instant::now());
                } else {
                    self.store.enqueue_task_intervals(task_id, ivs);
                }
            }
        }
    }

    fn flush_all_dirty_journals(&self) {
        let dirty_ids: Vec<String> = self.journal_dirty.lock().drain().collect();
        for tid in dirty_ids {
            let ivs_opt = self.journals.lock().get(&tid).map(|j| j.intervals.clone());
            if let Some(ivs) = ivs_opt {
                self.store.enqueue_task_intervals(&tid, ivs);
                self.journal_last_flush.lock().insert(tid, Instant::now());
            }
        }
    }

    pub fn shutdown(&self) {
        self.pause_all();
        self.flush_all_dirty_journals();
        let snapshot = self.tasks.lock().clone();
        self.store.enqueue_tasks(snapshot);
        self.store.flush_pending();
        let _ = self.store.checkpoint_wal(true);
    }

    fn effective_bind_ip<'a>(&self, ip: &'a str) -> Option<&'a str> {
        if ip.is_empty() || !self.net_mgr.should_bind_interface() {
            None
        } else {
            Some(ip)
        }
    }

    pub fn apply_auto_tune(&self) {
        let adapters = self.net_mgr.get_available_adapters();
        let (auto_tune, manual_budget) = {
            let s = self.settings.lock();
            (
                s.auto_tune,
                s.max_concurrency.max(1).saturating_mul(s.segments_per_file.max(1)),
            )
        };

        if auto_tune {
            let rec = self.auto_tuner.evaluate(&adapters);
            for (ip, cap) in &rec.per_adapter_max_conns {
                self.net_mgr.set_adapter_cap(ip, *cap);
            }
            let mut s = self.settings.lock();
            if s.auto_tune {
                s.max_concurrency = rec.max_concurrency;
                s.segments_per_file = rec.segments_per_file;
                s.buffer_size_kb = rec.buffer_size_kb;
            }
        } else {
            let active: Vec<_> = adapters
                .iter()
                .filter(|a| a.is_enabled && a.is_up)
                .collect();
            let count = active.len().max(1) as u32;
            let per_ad = manual_budget.div_ceil(count).max(1);
            for ad in active {
                self.net_mgr.set_adapter_cap(&ad.ip_address, per_ad);
            }
        }
    }

    fn compute_effective_segments(&self, file_size: u64) -> usize {
        let (auto_tune, base_segs) = {
            let s = self.settings.lock();
            (s.auto_tune, s.segments_per_file.clamp(1, 24) as usize)
        };
        if !auto_tune {
            return base_segs;
        }

        let mut cap = if file_size > 0 {
            if file_size < 20 * 1024 * 1024 {
                1
            } else if file_size < 80 * 1024 * 1024 {
                2
            } else if file_size < 400 * 1024 * 1024 {
                base_segs.max(4)
            } else {
                base_segs.max(6)
            }
        } else {
            base_segs
        };

        let (queued_count, active_count) = {
            let tasks = self.tasks.lock();
            let q = tasks.iter().filter(|t| t.status == TaskStatus::Queued).count();
            let a = tasks
                .iter()
                .filter(|t| matches!(t.status, TaskStatus::Downloading | TaskStatus::Resolving))
                .count();
            (q, a)
        };
        if queued_count == 0 && active_count <= 2 && file_size >= 80 * 1024 * 1024 {
            let total_socket_cap: u32 = self
                .net_mgr
                .get_available_adapters()
                .into_iter()
                .filter(|a| a.is_enabled && a.is_up)
                .map(|a| a.max_concurrency_cap)
                .sum();
            if total_socket_cap > 0 {
                let per_active = (total_socket_cap as usize) / active_count.max(1);
                cap = cap.max(per_active.max(base_segs));
            }
        }
        cap.clamp(1, 24)
    }

    pub async fn add_links(&self, input_text: &str, download_dir: Option<String>) -> Vec<DownloadTask> {
        let target_dir = download_dir
            .filter(|d| !d.trim().is_empty())
            .unwrap_or_else(|| self.settings.lock().download_dir.clone());
        let urls = self.link_mgr.ingest_input(input_text).await;
        let mut created = Vec::new();
        {
            let mut tasks = self.tasks.lock();
            for url in urls {
                if let Some(existing) = tasks
                    .iter_mut()
                    .find(|t| t.original_url == url && t.destination_dir == target_dir)
                {
                    if existing.status == TaskStatus::Failed {
                        existing.status = TaskStatus::Queued;
                        existing.error_message = None;
                        existing.retries = 0;
                    }
                    created.push(existing.clone());
                    continue;
                }
                let fname = extract_candidate_filename(&url);
                let task = DownloadTask::new(url, target_dir.clone(), fname);
                created.push(task.clone());
                tasks.push(task);
            }
            tasks.sort_by(|a, b| natural_cmp(&a.filename, &b.filename));
        }
        self.apply_auto_tune();
        let _ = self.store.save_tasks(&self.tasks.lock());
        self.queue_notify.notify_one();
        created
    }

    pub fn pause_task(&self, task_id: &str) -> bool {
        let mut changed = false;
        {
            let mut tasks = self.tasks.lock();
            if let Some(t) = tasks.iter_mut().find(|t| t.id == task_id) {
                if matches!(
                    t.status,
                    TaskStatus::Downloading | TaskStatus::Resolving | TaskStatus::Queued
                ) {
                    t.status = TaskStatus::Paused;
                    t.speed_bytes_sec = 0.0;
                    t.eta_seconds = None;
                    for s in &mut t.segments {
                        s.speed_bytes_sec = 0.0;
                        if s.status == "DOWNLOADING" || s.status == "QUEUED" {
                            s.status = "PAUSED".to_string();
                        }
                    }
                    changed = true;
                }
            }
        }
        if changed {
            if let Some(h) = self.active_handles.lock().remove(task_id) {
                h.abort();
            }
            if let Some(segs) = self.segment_handles.lock().remove(task_id) {
                for ah in segs {
                    ah.abort();
                }
            }
            self.flush_journal_if_due(task_id, true);
            let _ = self.store.save_tasks(&self.tasks.lock());
        }
        changed
    }

    pub fn resume_task(&self, task_id: &str) -> bool {
        let mut changed = false;
        {
            let mut tasks = self.tasks.lock();
            if let Some(t) = tasks.iter_mut().find(|t| t.id == task_id) {
                if matches!(t.status, TaskStatus::Paused | TaskStatus::Failed) {
                    t.status = TaskStatus::Queued;
                    t.error_message = None;
                    t.retries = 0;
                    changed = true;
                }
            }
        }
        if changed {
            self.auto_retry_state.lock().remove(task_id);
            let _ = self.store.save_tasks(&self.tasks.lock());
            self.queue_notify.notify_one();
        }
        changed
    }

    pub fn pause_all(&self) {
        let ids: Vec<String> = self.tasks.lock().iter().map(|t| t.id.clone()).collect();
        for id in ids {
            self.pause_task(&id);
        }
    }

    pub fn resume_all(&self) {
        {
            let mut tasks = self.tasks.lock();
            for t in tasks.iter_mut() {
                if matches!(t.status, TaskStatus::Paused | TaskStatus::Failed) {
                    t.status = TaskStatus::Queued;
                    t.error_message = None;
                    t.retries = 0;
                    self.auto_retry_state.lock().remove(&t.id);
                }
            }
        }
        let _ = self.store.save_tasks(&self.tasks.lock());
        self.queue_notify.notify_one();
    }

    pub fn remove_task(&self, task_id: &str, delete_file: bool) -> bool {
        let file_info = if delete_file {
            self.tasks
                .lock()
                .iter()
                .find(|t| t.id == task_id)
                .map(|t| (t.destination_dir.clone(), t.filename.clone()))
        } else {
            None
        };
        self.pause_task(task_id);
        self.journals.lock().remove(task_id);
        self.journal_last_flush.lock().remove(task_id);
        self.journal_dirty.lock().remove(task_id);
        self.task_assigned_ip.lock().remove(task_id);
        self.auto_retry_state.lock().remove(task_id);
        let _ = self.store.delete_task_intervals(task_id);
        let mut tasks = self.tasks.lock();
        let before = tasks.len();
        tasks.retain(|t| t.id != task_id);
        let removed = tasks.len() != before;
        if removed {
            let _ = self.store.save_tasks(&tasks);
            if let Some(fi) = file_info {
                delete_task_files_bg(vec![fi]);
            }
        }
        removed
    }

    pub fn retry_failed(&self) {
        self.apply_auto_tune();
        self.link_mgr.clear_cf_challenge();
        {
            let mut tasks = self.tasks.lock();
            for t in tasks.iter_mut() {
                if t.status == TaskStatus::Failed {
                    t.status = TaskStatus::Queued;
                    t.error_message = None;
                    t.retries = 0;
                    self.auto_retry_state.lock().remove(&t.id);
                }
            }
        }
        let _ = self.store.save_tasks(&self.tasks.lock());
        self.queue_notify.notify_one();
    }

    pub fn reorder_task(&self, task_id: &str, direction: &str) -> bool {
        let mut tasks = self.tasks.lock();
        let Some(idx) = tasks.iter().position(|t| t.id == task_id) else {
            return false;
        };
        match direction {
            "top" => {
                if idx > 0 {
                    let item = tasks.remove(idx);
                    tasks.insert(0, item);
                }
            }
            "up" => {
                if idx > 0 {
                    tasks.swap(idx, idx - 1);
                } else {
                    return false;
                }
            }
            "down" => {
                if idx + 1 < tasks.len() {
                    tasks.swap(idx, idx + 1);
                } else {
                    return false;
                }
            }
            _ => return false,
        }
        let _ = self.store.save_tasks(&tasks);
        self.queue_notify.notify_one();
        true
    }

    pub fn handoff_task(&self, task_id: &str, target_ip: &str) -> bool {
        let target_ad = self
            .net_mgr
            .get_available_adapters()
            .into_iter()
            .find(|a| a.ip_address == target_ip && a.is_enabled && a.is_up);
        let Some(ad) = target_ad else {
            return false;
        };

        let (fname, from_label) = {
            let mut tasks = self.tasks.lock();
            let Some(t) = tasks.iter_mut().find(|t| t.id == task_id) else {
                return false;
            };
            if t.status != TaskStatus::Downloading {
                return false;
            }
            let prev = t.assigned_adapter.clone().unwrap_or_else(|| "Unknown".to_string());
            t.assigned_adapter = Some(format!("{} ({})", ad.friendly_type, ad.ip_address));
            t.status = TaskStatus::Queued;
            t.speed_bytes_sec = 0.0;
            (t.filename.clone(), prev)
        };

        if let Some(h) = self.active_handles.lock().remove(task_id) {
            h.abort();
        }
        if let Some(segs) = self.segment_handles.lock().remove(task_id) {
            for ah in segs {
                ah.abort();
            }
        }
        self.flush_journal_if_due(task_id, true);
        self.pinned_handoff_ip
            .lock()
            .insert(task_id.to_string(), target_ip.to_string());
        self.record_handoff_event(
            task_id,
            &fname,
            &from_label,
            &format!("{} ({})", ad.friendly_type, ad.ip_address),
        );
        self.reorder_task(task_id, "top");
        true
    }

    pub fn clear_completed(&self) -> usize {
        let mut removed_ids = Vec::new();
        let mut tasks = self.tasks.lock();
        let before = tasks.len();
        tasks.retain(|t| {
            if t.status == TaskStatus::Completed {
                removed_ids.push(t.id.clone());
                false
            } else {
                true
            }
        });
        let removed = before - tasks.len();
        drop(tasks);
        for id in &removed_ids {
            self.journals.lock().remove(id);
            self.journal_last_flush.lock().remove(id);
            self.journal_dirty.lock().remove(id);
            self.task_assigned_ip.lock().remove(id);
            self.auto_retry_state.lock().remove(id);
        }
        if removed > 0 {
            let _ = self.store.save_tasks(&self.tasks.lock());
        }
        removed
    }

    pub fn clear_all(&self, delete_files: bool) -> usize {
        let files_to_delete: Vec<(String, String)> = if delete_files {
            self.tasks
                .lock()
                .iter()
                .map(|t| (t.destination_dir.clone(), t.filename.clone()))
                .collect()
        } else {
            Vec::new()
        };
        self.pause_all();
        let mut tasks = self.tasks.lock();
        let cnt = tasks.len();
        tasks.clear();
        self.journals.lock().clear();
        self.journal_last_flush.lock().clear();
        self.journal_dirty.lock().clear();
        self.task_assigned_ip.lock().clear();
        self.auto_retry_state.lock().clear();
        self.extraction_jobs.lock().clear();
        let _ = self.store.clear_extraction_jobs();
        let _ = self.store.save_tasks(&tasks);
        if delete_files {
            delete_task_files_bg(files_to_delete);
        }
        cnt
    }

    pub fn dismiss_extraction_job(&self, group_key: &str) -> bool {
        let removed = self.extraction_jobs.lock().remove(group_key).is_some();
        if removed {
            let _ = self.store.delete_extraction_job(group_key);
        }
        removed
    }

    pub fn sort_tasks(&self, criterion: &str) {
        let mut tasks = self.tasks.lock();
        match criterion {
            "status" => {
                let weight = |s: TaskStatus| match s {
                    TaskStatus::Downloading => 0,
                    TaskStatus::Resolving => 1,
                    TaskStatus::Queued => 2,
                    TaskStatus::Paused => 3,
                    TaskStatus::Failed => 4,
                    TaskStatus::Completed => 5,
                };
                tasks.sort_by_key(|t| weight(t.status));
            }
            "progress" => tasks.sort_by(|a, b| b.progress_pct().total_cmp(&a.progress_pct())),
            "size" => tasks.sort_by(|a, b| b.file_size.cmp(&a.file_size)),
            _ => tasks.sort_by(|a, b| natural_cmp(&a.filename, &b.filename)),
        }
        let _ = self.store.save_tasks(&tasks);
    }

    pub fn update_settings(&self, new_settings: AppSettings) {
        self.link_mgr.set_rd_token(&new_settings.rd_token);
        self.limiter.set_rate(new_settings.speed_limit_mbps);
        *self.settings.lock() = new_settings.clone();
        let _ = self.store.save_settings(&new_settings);
        self.apply_auto_tune();
        self.queue_notify.notify_one();
    }

    pub fn snapshot(&self) -> TelemetrySnapshot {
        let tasks = self.tasks.lock().clone();
        let settings = self.settings.lock().clone();
        let adapters = self.net_mgr.get_available_adapters();
        let groups = ArchiveExtractor::group_tasks_by_sequence(&tasks);
        let extraction_jobs = self.extraction_jobs.lock().clone();
        let handoff_events = self.handoff_events.lock().clone();

        let total_speed: f64 = tasks
            .iter()
            .filter(|t| t.status == TaskStatus::Downloading)
            .map(|t| t.speed_bytes_sec)
            .sum();
        let total_downloaded: u64 = tasks.iter().map(|t| t.downloaded_bytes).sum();
        let total_size: u64 = tasks.iter().map(|t| t.file_size).sum();
        let active_downloads = tasks
            .iter()
            .filter(|t| t.status == TaskStatus::Downloading)
            .count();
        let queued_downloads = tasks
            .iter()
            .filter(|t| t.status == TaskStatus::Queued)
            .count();
        let completed_downloads = tasks
            .iter()
            .filter(|t| t.status == TaskStatus::Completed)
            .count();
        let failed_downloads = tasks
            .iter()
            .filter(|t| t.status == TaskStatus::Failed)
            .count();

        let profile = if settings.auto_tune {
            self.auto_tuner
                .last_profile_label()
                .unwrap_or_else(|| "Auto: Probing...".to_string())
        } else {
            format!(
                "Manual: {} files × {} segs",
                settings.max_concurrency, settings.segments_per_file
            )
        };

        let known_bytes: u64 = tasks.iter().map(|t| t.file_size).sum();
        let known_cnt = tasks.iter().filter(|t| t.file_size > 0).count();
        let unknown_cnt = tasks.len().saturating_sub(known_cnt);
        let est_total = if known_cnt > 0 {
            known_bytes + (unknown_cnt as u64) * (known_bytes / known_cnt as u64)
        } else {
            known_bytes
        };
        let remaining_download = est_total.saturating_sub(total_downloaded);
        let dl_probe = tasks
            .iter()
            .find(|t| !t.destination_dir.is_empty())
            .map(|t| PathBuf::from(&t.destination_dir))
            .unwrap_or_else(|| PathBuf::from(&settings.download_dir));
        let ext_probe = if !settings.extract_dir.trim().is_empty() {
            PathBuf::from(settings.extract_dir.trim())
        } else {
            dl_probe.clone()
        };
        let disk_free_bytes = self.cached_disk_free(&dl_probe);
        let extract_disk_free_bytes = if ext_probe == dl_probe {
            disk_free_bytes
        } else {
            self.cached_disk_free(&ext_probe)
        };
        let disk_required_bytes = if settings.auto_extract && settings.extract_dir.trim().is_empty() {
            remaining_download.saturating_add(est_total)
        } else {
            remaining_download
        };
        let cf_challenge_url = self.link_mgr.active_cf_challenge_url();

        TelemetrySnapshot {
            tasks,
            adapters,
            handoff_events,
            groups,
            extraction_jobs,
            metrics: TelemetryMetrics {
                total_speed_bytes_sec: total_speed,
                total_downloaded_bytes: total_downloaded,
                total_size_bytes: total_size,
                active_downloads,
                queued_downloads,
                completed_downloads,
                failed_downloads,
                auto_tune_enabled: settings.auto_tune,
                auto_tune_profile: profile,
                disk_free_bytes,
                disk_required_bytes,
                extract_disk_free_bytes,
                cf_challenge_url,
            },
            settings,
        }
    }

    fn auto_retry_failed_tasks(&self) -> usize {
        let auto_retry = self.settings.lock().auto_retry_failed;
        if !auto_retry {
            return 0;
        }
        let now = Instant::now();
        let mut requeued = 0usize;
        let mut retry_state = self.auto_retry_state.lock();
        let mut tasks = self.tasks.lock();
        let existing_ids: std::collections::HashSet<String> =
            tasks.iter().map(|t| t.id.clone()).collect();
        retry_state.retain(|id, _| existing_ids.contains(id));

        for t in tasks.iter_mut() {
            if t.status != TaskStatus::Failed {
                if t.status == TaskStatus::Completed {
                    retry_state.remove(&t.id);
                }
                continue;
            }
            let err = t.error_message.as_deref().unwrap_or("");
            if err.contains("404")
                || err.contains("Dead link")
                || err.contains("CAPTCHA")
                || err.contains("Insufficient disk space")
            {
                continue;
            }
            let entry = retry_state.entry(t.id.clone()).or_insert_with(|| {
                (0, now + Duration::from_secs(Self::AUTO_RETRY_BASE_SECS))
            });
            if entry.0 >= Self::AUTO_RETRY_MAX_ROUNDS {
                continue;
            }
            if now >= entry.1 {
                entry.0 += 1;
                let backoff_secs = Self::AUTO_RETRY_BASE_SECS * (1u64 << entry.0.min(4));
                entry.1 = now + Duration::from_secs(backoff_secs);
                t.status = TaskStatus::Queued;
                t.retries = 0;
                t.error_message = Some(format!(
                    "Auto-retry {}/{}...",
                    entry.0,
                    Self::AUTO_RETRY_MAX_ROUNDS
                ));
                requeued += 1;
            }
        }
        requeued
    }

    async fn queue_loop(self: Arc<Self>) {
        let mut last_pre_resolve = Instant::now() - Duration::from_secs(10);
        let mut last_auto_retry = Instant::now();
        loop {
            self.apply_auto_tune();
            if last_auto_retry.elapsed() >= Duration::from_secs(5) {
                last_auto_retry = Instant::now();
                let _ = self.auto_retry_failed_tasks();
            }

            let (max_conc, segs_per_file) = {
                let s = self.settings.lock();
                (s.max_concurrency.max(1) as usize, s.segments_per_file.max(1))
            };
            let stream_budget = (max_conc * segs_per_file as usize) as u32;

            let upcoming_urls: Vec<String> = if last_pre_resolve.elapsed() >= Duration::from_millis(1200) {
                self.tasks
                    .lock()
                    .iter()
                    .filter(|t| t.status == TaskStatus::Queued)
                    .take(6)
                    .map(|t| t.original_url.clone())
                    .collect()
            } else {
                Vec::new()
            };

            if !upcoming_urls.is_empty() {
                last_pre_resolve = Instant::now();
                let active_ads: Vec<_> = self
                    .net_mgr
                    .get_available_adapters()
                    .into_iter()
                    .filter(|a| {
                        a.is_enabled
                            && a.is_up
                            && self.auto_tuner.get_cooldown_remaining(Some(&a.ip_address)) <= 0.0
                    })
                    .collect();
                if active_ads.len() > 1 && self.net_mgr.should_bind_interface() {
                    for (idx, ad) in active_ads.iter().enumerate() {
                        let slice: Vec<String> = upcoming_urls
                            .iter()
                            .skip(idx)
                            .step_by(active_ads.len())
                            .cloned()
                            .collect();
                        if !slice.is_empty() {
                            self.link_mgr
                                .pre_resolve_batch(slice, Some(ad.ip_address.clone()), 2)
                                .await;
                        }
                    }
                } else {
                    self.link_mgr
                        .pre_resolve_batch(upcoming_urls, None, 3)
                        .await;
                }
            }

            let mut to_spawn = Vec::new();
            let mut local_pending: HashMap<String, u32> = HashMap::new();
            {
                let mut tasks = self.tasks.lock();
                let mut active_count = tasks
                    .iter()
                    .filter(|t| matches!(t.status, TaskStatus::Downloading | TaskStatus::Resolving))
                    .count();

                for t in tasks.iter_mut() {
                    if active_count >= max_conc {
                        break;
                    }
                    if t.status != TaskStatus::Queued {
                        continue;
                    }
                    let pinned = self.pinned_handoff_ip.lock().remove(&t.id);
                    let adapter = pinned
                        .and_then(|ip| {
                            self.net_mgr
                                .get_available_adapters()
                                .into_iter()
                                .find(|a| a.ip_address == ip && a.is_enabled && a.is_up)
                        })
                        .or_else(|| {
                            let mut ads: Vec<_> = self
                                .net_mgr
                                .get_available_adapters()
                                .into_iter()
                                .filter(|a| {
                                    a.is_enabled
                                        && a.is_up
                                        && self.auto_tuner.get_cooldown_remaining(Some(&a.ip_address)) <= 0.0
                                })
                                .collect();
                            if ads.is_empty() {
                                return self.net_mgr.get_best_available_adapter(stream_budget);
                            }
                            let any_measured = ads.iter().any(|a| a.ewma_speed_bytes > 65536.0);
                            if any_measured {
                                if let Some(best) = self.net_mgr.get_best_available_adapter(stream_budget) {
                                    let pend = *local_pending.get(&best.ip_address).unwrap_or(&0);
                                    if best.active_connections + pend < best.max_concurrency_cap {
                                        return Some(best);
                                    }
                                }
                            }
                            ads.sort_by(|a, b| {
                                let ca = a.active_connections + *local_pending.get(&a.ip_address).unwrap_or(&0);
                                let cb = b.active_connections + *local_pending.get(&b.ip_address).unwrap_or(&0);
                                ca.cmp(&cb)
                                    .then_with(|| b.ewma_speed_bytes.total_cmp(&a.ewma_speed_bytes))
                            });
                            ads.into_iter().next()
                        });

                    let (ad_label, ad_ip) = match adapter {
                        Some(ad) => (
                            format!("{} ({})", ad.friendly_type, ad.ip_address),
                            ad.ip_address,
                        ),
                        None => ("System Default".to_string(), String::new()),
                    };
                    if !ad_ip.is_empty() {
                        *local_pending.entry(ad_ip.clone()).or_insert(0) += 1;
                    }
                    t.status = TaskStatus::Resolving;
                    t.assigned_adapter = Some(ad_label);
                    self.task_assigned_ip
                        .lock()
                        .insert(t.id.clone(), ad_ip.clone());
                    active_count += 1;
                    to_spawn.push((t.id.clone(), ad_ip));
                }
            }

            for (task_id, ip) in to_spawn {
                let eng = Arc::clone(&self);
                let eng_c = Arc::clone(&eng);
                let tid_c = task_id.clone();
                let handle = tokio::spawn(async move {
                    Arc::clone(&eng_c).run_task_pipeline(tid_c.clone(), ip).await;
                    eng_c.active_handles.lock().remove(&tid_c);
                    eng_c.queue_notify.notify_one();
                });
                self.active_handles.lock().insert(task_id, handle);
            }

            let _ = tokio::time::timeout(Duration::from_millis(250), self.queue_notify.notified()).await;
        }
    }

    async fn run_task_pipeline(self: Arc<Self>, task_id: String, mut interface_ip: String) {
        let Some(orig_url) = self
            .tasks
            .lock()
            .iter()
            .find(|t| t.id == task_id)
            .map(|t| t.original_url.clone())
        else {
            return;
        };

        // Try assigned adapter, failover to other adapters, and finish with System Default (no local bind)
        let mut candidate_ips = vec![interface_ip.clone()];
        for ad in self.net_mgr.get_available_adapters() {
            if ad.is_enabled && ad.is_up && ad.ip_address != interface_ip {
                candidate_ips.push(ad.ip_address);
            }
        }
        if !interface_ip.is_empty() && !candidate_ips.iter().any(|c| c.is_empty()) {
            candidate_ips.push(String::new());
        }

        let mut resolved_opt = None;
        let mut errors: Vec<String> = Vec::new();
        let mut all_cf = true;
        for cand_ip in candidate_ips {
            if cand_ip.is_empty() && !errors.is_empty() && all_cf {
                // Physical adapters already hit Cloudflare challenge; System Default routes through one of them.
                break;
            }
            let bind_opt = if cand_ip.is_empty() {
                None
            } else {
                self.effective_bind_ip(&cand_ip)
            };
            if !cand_ip.is_empty() {
                self.net_mgr.increment_connections(&cand_ip);
            }
            let res = tokio::time::timeout(
                Duration::from_secs(25),
                self.link_mgr.resolve_link(&orig_url, bind_opt, true),
            )
            .await;
            if !cand_ip.is_empty() {
                self.net_mgr.decrement_connections(&cand_ip);
            }

            let label = if cand_ip.is_empty() {
                "System Default".to_string()
            } else {
                cand_ip.clone()
            };

            match res {
                Ok(Ok(r)) => {
                    if cand_ip != interface_ip {
                        self.record_handoff_event(&task_id, &orig_url, &interface_ip, &cand_ip);
                        interface_ip = cand_ip.clone();
                        let mut tasks = self.tasks.lock();
                        if let Some(t) = tasks.iter_mut().find(|t| t.id == task_id) {
                            t.assigned_adapter = Some(if cand_ip.is_empty() {
                                "System Default".to_string()
                            } else {
                                format!("Failover ({cand_ip})")
                            });
                        }
                    }
                    resolved_opt = Some(r);
                    break;
                }
                Ok(Err(e)) => {
                    let msg = e.to_string();
                    if !msg.contains("Cloudflare challenge") {
                        all_cf = false;
                    }
                    errors.push(format!("{label}: {msg}"));
                    if msg.contains("404") || msg.contains("Dead link") || msg.contains("CAPTCHA") {
                        break;
                    }
                    if !cand_ip.is_empty() {
                        let cd = if msg.contains("Cloudflare challenge") { 20.0 } else { 45.0 };
                        self.auto_tuner.register_cooldown(Some(&cand_ip), cd);
                    }
                }
                Err(_) => {
                    all_cf = false;
                    errors.push(format!("{label}: Resolve timed out"));
                    if !cand_ip.is_empty() {
                        self.auto_tuner.register_cooldown(Some(&cand_ip), 45.0);
                    }
                }
            }
        }

        let Some(resolved) = resolved_opt else {
            let err_summary = if errors.is_empty() {
                "Resolution failed".to_string()
            } else {
                errors.join(" | ")
            };
            self.fail_task(&task_id, &err_summary);
            return;
        };

        let (direct_url, dest_dir, filename, mut file_size) = {
            let mut tasks = self.tasks.lock();
            let Some(t) = tasks.iter_mut().find(|t| t.id == task_id) else {
                return;
            };
            if t.status != TaskStatus::Resolving {
                return;
            }
            t.direct_url = Some(resolved.direct_url.clone());
            if !resolved.filename.is_empty() && (t.filename == "download.bin" || t.filename.ends_with(".rar") && !resolved.filename.is_empty() && t.filename.len() < 16) {
                t.filename = sanitize_filename(&resolved.filename);
            }
            if resolved.file_size > 0 {
                t.file_size = resolved.file_size;
            }
            t.status = TaskStatus::Downloading;
            t.error_message = None;
            (
                resolved.direct_url,
                t.destination_dir.clone(),
                t.filename.clone(),
                t.file_size,
            )
        };

        let referer = origin_referer(&orig_url).unwrap_or_default();
        let client = match self
            .link_mgr
            .pool
            .get_stream_client(self.effective_bind_ip(&interface_ip), Profile::Chrome131, true)
        {
            Ok(c) => c,
            Err(e) => {
                self.fail_task(&task_id, &e.to_string());
                return;
            }
        };

        let mut supports_range = true;
        if file_size == 0 {
            let mut req = client
                .get(&direct_url)
                .timeout(Duration::from_secs(12))
                .header("Range", "bytes=0-0");
            if !referer.is_empty() {
                req = req.header("Referer", &referer);
            }
            if let Some(cf) = self.link_mgr.get_cf_session(&direct_url) {
                req = req.header("Cookie", &cf.cookie_header);
                if !cf.user_agent.is_empty() {
                    req = req.header("User-Agent", &cf.user_agent);
                }
            }
            if let Ok(Ok(probe)) = tokio::time::timeout(Duration::from_secs(12), req.send()).await {
                let code = probe.status().as_u16();
                if code == 206 {
                    if let Some(cr) = probe.headers().get("content-range").and_then(|v| v.to_str().ok()) {
                        if let Some(total_str) = cr.split('/').next_back() {
                            if let Ok(sz) = total_str.parse::<u64>() {
                                file_size = sz;
                            }
                        }
                    }
                    supports_range = true;
                } else if code == 200 {
                    if let Some(cl) = probe.headers().get("content-length").and_then(|v| v.to_str().ok()) {
                        if let Ok(sz) = cl.parse::<u64>() {
                            file_size = sz;
                        }
                    }
                    supports_range = false;
                }
            }
        }

        {
            let mut tasks = self.tasks.lock();
            if let Some(t) = tasks.iter_mut().find(|t| t.id == task_id) {
                t.file_size = file_size;
                t.supports_range = supports_range;
            }
        }

        let (_, min_seg_mb, buf_kb, work_stealing, bonding_strategy) = {
            let s = self.settings.lock();
            (
                s.segments_per_file.max(1) as usize,
                s.min_segment_file_size_mb * 1024 * 1024,
                s.buffer_size_kb.max(64) as usize,
                s.work_stealing_enabled,
                s.bonding_strategy.clone(),
            )
        };
        let segs_per_file = self.compute_effective_segments(file_size);

        let part_path = PathBuf::from(&dest_dir).join(format!("{filename}.part"));
        let final_path = PathBuf::from(&dest_dir).join(&filename);

        if supports_range && file_size >= min_seg_mb && segs_per_file > 1 {
            if let Err(e) = platform::preallocate_sparse_file(&part_path, file_size) {
                self.fail_task(&task_id, &e.to_string());
                return;
            }
            let ivs = self.store.load_task_intervals(&task_id);
            let journal = IntervalJournal::from_intervals(file_size, ivs);

            if journal.is_complete() {
                let _ = self.store.delete_task_intervals(&task_id);
                let _ = tokio::fs::rename(&part_path, &final_path).await;
                self.complete_task(&task_id, file_size);
                return;
            }

            let total_missing: u64 = journal.missing_ranges().iter().map(|&(s, e)| e - s + 1).sum();
            let desired_chunks = if file_size >= 64 * 1024 * 1024 && work_stealing {
                (total_missing / (24 * 1024 * 1024))
                    .clamp(segs_per_file as u64, 64) as usize
            } else {
                segs_per_file
            };

            let mut adapters = self
                .net_mgr
                .allocate_segments_to_adapters(segs_per_file, &bonding_strategy);
            let all_slices = if desired_chunks > segs_per_file {
                journal.plan_hole_slices(desired_chunks)
            } else {
                let weights: Vec<f64> = adapters
                    .iter()
                    .map(|a| {
                        a.as_ref()
                            .map(|ad| ad.ewma_speed_bytes.max(1024.0 * 1024.0))
                            .unwrap_or(1024.0 * 1024.0)
                    })
                    .collect();
                journal.plan_weighted_hole_slices(&weights)
            };

            let init_count = segs_per_file.min(all_slices.len()).max(1);
            let initial_slices: Vec<(u64, u64)> = all_slices[..init_count].to_vec();
            let pending_chunks = Arc::new(Mutex::new(VecDeque::from(
                all_slices[init_count..].to_vec(),
            )));
            if initial_slices.len() != adapters.len() {
                adapters = self
                    .net_mgr
                    .allocate_segments_to_adapters(initial_slices.len(), &bonding_strategy);
            }

            self.journals.lock().insert(task_id.clone(), journal);

            let seg_models: Vec<Segment> = initial_slices
                .iter()
                .enumerate()
                .map(|(i, &(s, e))| Segment {
                    index: i,
                    start_byte: s,
                    end_byte: e,
                    downloaded_bytes: 0,
                    status: "QUEUED".to_string(),
                    assigned_adapter: adapters
                        .get(i)
                        .and_then(|a| a.as_ref())
                        .map(|a| format!("{} ({})", a.friendly_type, a.ip_address)),
                    speed_bytes_sec: 0.0,
                })
                .collect();

            {
                let mut tasks = self.tasks.lock();
                if let Some(t) = tasks.iter_mut().find(|t| t.id == task_id) {
                    t.segments = seg_models;
                }
            }

            let writer = match PositionalWriter::open(&part_path) {
                Ok(w) => w,
                Err(e) => {
                    self.fail_task(&task_id, &e.to_string());
                    return;
                }
            };

            let coord = Arc::new(Mutex::new(ActiveSegCoordinator::from_slices(&initial_slices)));
            let coord_cb = Arc::clone(&coord);
            let journals_cb = Arc::clone(&self.journals);
            let tasks_cb = Arc::clone(&self.tasks);
            let store_cb = Arc::clone(&self.store);
            let jflush_cb = Arc::clone(&self.journal_last_flush);
            let jdirty_cb = Arc::clone(&self.journal_dirty);
            let tid_cb = task_id.clone();

            let disk_actor = Arc::new(DiskWriterActor::spawn(writer, move |committed| {
                {
                    let mut cg = coord_cb.lock();
                    for &(seg_idx, _, w_len) in committed {
                        if let Some(sr) = cg.segs.get_mut(seg_idx) {
                            sr.in_flight = sr.in_flight.saturating_sub(w_len);
                            sr.committed_bytes += w_len;
                        }
                    }
                }
                let mut journals = journals_cb.lock();
                let mut total_dl_opt = None;
                let mut enqueue_ivs = None;
                if let Some(j) = journals.get_mut(&tid_cb) {
                    for &(_, w_off, w_len) in committed {
                        if w_len > 0 {
                            j.add_range(w_off, w_off + w_len - 1);
                        }
                    }
                    total_dl_opt = Some(j.total_downloaded());
                    let now = Instant::now();
                    let mut last_map = jflush_cb.lock();
                    let due = last_map
                        .get(&tid_cb)
                        .map(|&t| now.duration_since(t) >= Self::JOURNAL_FLUSH_INTERVAL)
                        .unwrap_or(true);
                    if due {
                        last_map.insert(tid_cb.clone(), now);
                        jdirty_cb.lock().remove(&tid_cb);
                        enqueue_ivs = Some(j.intervals.clone());
                    } else {
                        jdirty_cb.lock().insert(tid_cb.clone());
                    }
                }
                drop(journals);
                if let Some(ivs) = enqueue_ivs {
                    store_cb.enqueue_task_intervals(&tid_cb, ivs);
                }
                if let Some(total_dl) = total_dl_opt {
                    let mut tasks = tasks_cb.lock();
                    if let Some(t) = tasks.iter_mut().find(|t| t.id == tid_cb) {
                        t.downloaded_bytes = total_dl;
                        for &(seg_idx, _, w_len) in committed {
                            if let Some(s) = t.segments.get_mut(seg_idx) {
                                s.downloaded_bytes += w_len;
                                if s.status == "QUEUED" {
                                    s.status = "DOWNLOADING".to_string();
                                }
                            }
                        }
                    }
                }
            }));

            self.segment_handles.lock().remove(&task_id);
            let mut join_set: tokio::task::JoinSet<anyhow::Result<()>> = tokio::task::JoinSet::new();

            for (idx, &(s_byte, _e_byte)) in initial_slices.iter().enumerate() {
                let seg_ip = adapters
                    .get(idx)
                    .and_then(|a| a.as_ref())
                    .map(|a| a.ip_address.clone())
                    .unwrap_or_else(|| interface_ip.clone());
                let eng = Arc::clone(&self);
                let da = Arc::clone(&disk_actor);
                let url = direct_url.clone();
                let ref_hdr = referer.clone();
                let tid = task_id.clone();
                let coord_c = Arc::clone(&coord);
                let pq_c = Arc::clone(&pending_chunks);

                let ah = join_set.spawn(async move {
                    eng.download_worker(tid, idx, s_byte, url, ref_hdr, seg_ip, da, buf_kb, coord_c, pq_c, work_stealing)
                        .await
                });
                self.segment_handles
                    .lock()
                    .entry(task_id.clone())
                    .or_default()
                    .push(ah);
            }

            let mut all_ok = true;
            let mut last_seg_err: Option<String> = None;
            let mut tick = tokio::time::interval(Duration::from_millis(1500));
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

            loop {
                tokio::select! {
                    maybe_res = join_set.join_next() => {
                        match maybe_res {
                            Some(Ok(Ok(()))) => {}
                            Some(Ok(Err(e))) => {
                                last_seg_err = Some(e.to_string());
                                all_ok = false;
                            }
                            Some(Err(_)) => {
                                all_ok = false;
                            }
                            None => break,
                        }
                    }
                    _ = tick.tick() => {
                        let is_dl = self.tasks.lock().iter().any(|t| t.id == task_id && t.status == TaskStatus::Downloading);
                        if !is_dl {
                            continue;
                        }
                        if let Some(best_ad) = self.net_mgr.get_best_available_adapter(24) {
                            if best_ad.active_connections < best_ad.max_concurrency_cap {
                                let steal_ip = best_ad.ip_address.clone();
                                let steal_label = Some(format!("{} ({})", best_ad.friendly_type, best_ad.ip_address));
                                let max_workers = self.net_mgr.get_available_adapters()
                                    .into_iter()
                                    .filter(|a| a.is_enabled && a.is_up)
                                    .map(|a| a.max_concurrency_cap as usize)
                                    .sum::<usize>()
                                    .clamp(segs_per_file, 24);

                                // Priority 1: pull queued chunk when AIMD ramps socket cap mid-download
                                if coord.lock().active_count() < max_workers {
                                    if let Some((nx_s, nx_e)) = pending_chunks.lock().pop_front() {
                                        let new_idx = coord.lock().push_slice(nx_s, nx_e);
                                        {
                                            let mut tasks = self.tasks.lock();
                                            if let Some(t) = tasks.iter_mut().find(|t| t.id == task_id) {
                                                t.segments.push(Segment {
                                                    index: new_idx,
                                                    start_byte: nx_s,
                                                    end_byte: nx_e,
                                                    downloaded_bytes: 0,
                                                    status: "QUEUED".to_string(),
                                                    assigned_adapter: steal_label.clone(),
                                                    speed_bytes_sec: 0.0,
                                                });
                                            }
                                        }
                                        let eng = Arc::clone(&self);
                                        let da = Arc::clone(&disk_actor);
                                        let url = direct_url.clone();
                                        let ref_hdr = referer.clone();
                                        let tid = task_id.clone();
                                        let coord_c = Arc::clone(&coord);
                                        let pq_c = Arc::clone(&pending_chunks);
                                        let ah = join_set.spawn(async move {
                                            eng.download_worker(tid, new_idx, nx_s, url, ref_hdr, steal_ip, da, buf_kb, coord_c, pq_c, work_stealing).await
                                        });
                                        self.segment_handles.lock().entry(task_id.clone()).or_default().push(ah);
                                        continue;
                                    }
                                }

                                if !work_stealing {
                                    continue;
                                }

                                let preempt = coord.lock().try_preempt_straggler(max_workers, best_ad.ewma_speed_bytes);
                                if let Some((new_idx, new_start, new_end, old_idx)) = preempt {
                                    {
                                        let mut tasks = self.tasks.lock();
                                        if let Some(t) = tasks.iter_mut().find(|t| t.id == task_id) {
                                            if let Some(parent_seg) = t.segments.get_mut(old_idx) {
                                                if new_start > parent_seg.start_byte {
                                                    parent_seg.end_byte = new_start - 1;
                                                } else {
                                                    parent_seg.end_byte = parent_seg.start_byte;
                                                }
                                                parent_seg.status = "HANDED_OFF".to_string();
                                                parent_seg.speed_bytes_sec = 0.0;
                                            }
                                            t.segments.push(Segment {
                                                index: new_idx,
                                                start_byte: new_start,
                                                end_byte: new_end,
                                                downloaded_bytes: 0,
                                                status: "QUEUED".to_string(),
                                                assigned_adapter: steal_label,
                                                speed_bytes_sec: 0.0,
                                            });
                                        }
                                    }
                                    let eng = Arc::clone(&self);
                                    let da = Arc::clone(&disk_actor);
                                    let url = direct_url.clone();
                                    let ref_hdr = referer.clone();
                                    let tid = task_id.clone();
                                    let coord_c = Arc::clone(&coord);
                                    let pq_c = Arc::clone(&pending_chunks);
                                    let ah = join_set.spawn(async move {
                                        eng.download_worker(tid, new_idx, new_start, url, ref_hdr, steal_ip, da, buf_kb, coord_c, pq_c, work_stealing).await
                                    });
                                    self.segment_handles.lock().entry(task_id.clone()).or_default().push(ah);
                                    continue;
                                }

                                let should_steal = {
                                    let cg = coord.lock();
                                    let active_segs = cg.segs.iter().filter(|s| s.active && !s.completed).collect::<Vec<_>>();
                                    let active_count = active_segs.len();
                                    let slowest = active_segs
                                        .iter()
                                        .map(|s| s.speed_bytes_sec)
                                        .fold(f64::INFINITY, f64::min);
                                    let all_warmed = active_segs
                                        .iter()
                                        .all(|s| s.started_at.elapsed().as_secs_f64() >= 3.0);
                                    let largest_rem = active_segs
                                        .iter()
                                        .map(|s| {
                                            s.end_byte
                                                .saturating_sub(s.start_byte)
                                                .saturating_add(1)
                                                .saturating_sub(s.committed_bytes + s.in_flight + s.unflushed)
                                        })
                                        .max()
                                        .unwrap_or(0);
                                    let unprobed_idle = best_ad.ewma_speed_bytes == 0.0 && best_ad.active_connections == 0;
                                    let clean_headroom = self.auto_tuner.penalty_for(Some(&best_ad.ip_address)) == 0
                                        && all_warmed
                                        && active_count < max_workers
                                        && largest_rem >= 8 * 1024 * 1024
                                        && self.tasks.lock().iter().all(|t| t.status != TaskStatus::Queued);
                                    best_ad.ewma_speed_bytes > (2.0_f64 * 1024.0 * 1024.0).max(slowest * 2.2)
                                        || (unprobed_idle && slowest < 2.0 * 1024.0 * 1024.0)
                                        || clean_headroom
                                };
                                if should_steal {
                                    if let Some((new_idx, new_start, new_end)) = coord.lock().try_bisect_straggler(max_workers) {
                                        {
                                            let mut tasks = self.tasks.lock();
                                            if let Some(t) = tasks.iter_mut().find(|t| t.id == task_id) {
                                                let cur_mid = new_start - 1;
                                                if let Some(parent_seg) = t.segments.iter_mut().find(|s| s.start_byte < new_start && s.end_byte == new_end) {
                                                    parent_seg.end_byte = cur_mid;
                                                }
                                                t.segments.push(Segment {
                                                    index: new_idx,
                                                    start_byte: new_start,
                                                    end_byte: new_end,
                                                    downloaded_bytes: 0,
                                                    status: "QUEUED".to_string(),
                                                    assigned_adapter: steal_label,
                                                    speed_bytes_sec: 0.0,
                                                });
                                            }
                                        }
                                        let eng = Arc::clone(&self);
                                        let da = Arc::clone(&disk_actor);
                                        let url = direct_url.clone();
                                        let ref_hdr = referer.clone();
                                        let tid = task_id.clone();
                                        let coord_c = Arc::clone(&coord);
                                        let pq_c = Arc::clone(&pending_chunks);
                                        let ah = join_set.spawn(async move {
                                            eng.download_worker(tid, new_idx, new_start, url, ref_hdr, steal_ip, da, buf_kb, coord_c, pq_c, work_stealing).await
                                        });
                                        self.segment_handles.lock().entry(task_id.clone()).or_default().push(ah);
                                    }
                                }
                            }
                        }
                    }
                }
            }

            self.segment_handles.lock().remove(&task_id);
            if let Err(e) = disk_actor.flush().await {
                all_ok = false;
                if last_seg_err.is_none() {
                    last_seg_err = Some(e.to_string());
                }
            }
            self.flush_journal_if_due(&task_id, true);

            let complete = self
                .journals
                .lock()
                .get(&task_id)
                .map(|j| j.is_complete())
                .unwrap_or(false);

            if all_ok && complete {
                let _ = self.store.delete_task_intervals(&task_id);
                let _ = tokio::fs::rename(&part_path, &final_path).await;
                self.complete_task(&task_id, file_size);
                return;
            } else {
                // Force JIT re-resolution next attempt (CDN tokens like FileKeeper/FuckingFast expire)
                self.link_mgr.invalidate_cache(&orig_url);
                let reason = last_seg_err.as_deref().unwrap_or("Segment transfer interrupted");
                let mut tasks = self.tasks.lock();
                if let Some(t) = tasks.iter_mut().find(|t| t.id == task_id) {
                    if t.status == TaskStatus::Downloading {
                        t.retries += 1;
                        if t.retries < self.settings.lock().max_retries {
                            t.status = TaskStatus::Queued;
                            t.speed_bytes_sec = 0.0;
                            t.eta_seconds = None;
                            t.error_message = Some(format!("Retrying ({}): {reason}", t.retries));
                        } else {
                            t.status = TaskStatus::Failed;
                            t.speed_bytes_sec = 0.0;
                            t.eta_seconds = None;
                            t.error_message = Some(format!("Download failed: {reason}"));
                        }
                    }
                }
                let _ = self.store.save_tasks(&tasks);
            }
        } else {
            // Single stream fallback
            if let Err(e) = self
                .download_single(&task_id, &direct_url, &referer, &interface_ip, &part_path, &final_path, buf_kb)
                .await
            {
                self.link_mgr.invalidate_cache(&orig_url);
                self.fail_task(&task_id, &e.to_string());
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn download_worker(
        &self,
        task_id: String,
        mut seg_idx: usize,
        mut start: u64,
        url: String,
        referer: String,
        adapter_ip: String,
        disk_actor: Arc<DiskWriterActor>,
        buf_kb: usize,
        coord: Arc<Mutex<ActiveSegCoordinator>>,
        pending_chunks: Arc<Mutex<VecDeque<(u64, u64)>>>,
        work_stealing: bool,
    ) -> anyhow::Result<()> {
        let client = self
            .link_mgr
            .pool
            .get_stream_client(self.effective_bind_ip(&adapter_ip), Profile::Chrome131, true)?;
        if !adapter_ip.is_empty() {
            self.net_mgr.increment_connections(&adapter_ip);
        }
        let _conn_guard = ConnGuard {
            net_mgr: &self.net_mgr,
            ip: adapter_ip.clone(),
        };

        let flush_threshold = (buf_kb * 1024).max(2 * 1024 * 1024);

        loop {
            let chunk_res = self
                .download_segment_slice(
                    &client,
                    &task_id,
                    seg_idx,
                    start,
                    &url,
                    &referer,
                    &adapter_ip,
                    &disk_actor,
                    flush_threshold,
                    &coord,
                )
                .await;
            chunk_res?;

            let is_dl = self
                .tasks
                .lock()
                .iter()
                .any(|t| t.id == task_id && t.status == TaskStatus::Downloading);
            if !is_dl {
                break;
            }

            // Pull next queued chunk first over warmed Keep-Alive connection
            if let Some((nx_s, nx_e)) = pending_chunks.lock().pop_front() {
                let nx_idx = coord.lock().push_slice(nx_s, nx_e);
                {
                    let mut tasks = self.tasks.lock();
                    if let Some(t) = tasks.iter_mut().find(|t| t.id == task_id) {
                        t.segments.push(Segment {
                            index: nx_idx,
                            start_byte: nx_s,
                            end_byte: nx_e,
                            downloaded_bytes: 0,
                            status: "QUEUED".to_string(),
                            assigned_adapter: if adapter_ip.is_empty() {
                                None
                            } else {
                                Some(adapter_ip.clone())
                            },
                            speed_bytes_sec: 0.0,
                        });
                    }
                }
                seg_idx = nx_idx;
                start = nx_s;
                continue;
            }

            // Tail phase: steal half of remaining active straggler chunk
            if work_stealing {
                let max_w = self
                    .net_mgr
                    .get_available_adapters()
                    .into_iter()
                    .filter(|a| a.is_enabled && a.is_up)
                    .map(|a| a.max_concurrency_cap as usize)
                    .sum::<usize>()
                    .clamp(4, 24);
                if let Some((nx_idx, nx_s, nx_e)) = coord.lock().try_bisect_straggler(max_w) {
                    {
                        let mut tasks = self.tasks.lock();
                        if let Some(t) = tasks.iter_mut().find(|t| t.id == task_id) {
                            let cur_mid = nx_s - 1;
                            if let Some(parent_seg) = t
                                .segments
                                .iter_mut()
                                .find(|s| s.start_byte < nx_s && s.end_byte == nx_e)
                            {
                                parent_seg.end_byte = cur_mid;
                            }
                            t.segments.push(Segment {
                                index: nx_idx,
                                start_byte: nx_s,
                                end_byte: nx_e,
                                downloaded_bytes: 0,
                                status: "QUEUED".to_string(),
                                assigned_adapter: if adapter_ip.is_empty() {
                                    None
                                } else {
                                    Some(adapter_ip.clone())
                                },
                                speed_bytes_sec: 0.0,
                            });
                        }
                    }
                    seg_idx = nx_idx;
                    start = nx_s;
                    continue;
                }
            }
            break;
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn download_segment_slice(
        &self,
        client: &wreq::Client,
        task_id: &str,
        seg_idx: usize,
        start: u64,
        url: &str,
        referer: &str,
        adapter_ip: &str,
        disk_actor: &Arc<DiskWriterActor>,
        flush_threshold: usize,
        coord: &Arc<Mutex<ActiveSegCoordinator>>,
    ) -> anyhow::Result<()> {
        let res = async {
            let (dyn_start, cur_end) = coord.lock().range_bounds(seg_idx);
            if dyn_start > cur_end || start > cur_end {
                return Ok(());
            }
            let mut req = client
                .get(url)
                .header("Range", format!("bytes={start}-{cur_end}"));
            if !referer.is_empty() {
                req = req.header("Referer", referer);
            }
            if let Some(cf) = self.link_mgr.get_cf_session(url) {
                req = req.header("Cookie", &cf.cookie_header);
                if !cf.user_agent.is_empty() {
                    req = req.header("User-Agent", &cf.user_agent);
                }
            }
            let resp = tokio::time::timeout(Duration::from_secs(20), req.send()).await??;
            let code = resp.status().as_u16();
            if !matches!(code, 200 | 206) {
                return Err(anyhow::anyhow!("Segment {seg_idx} HTTP {code}"));
            }

            {
                let mut tasks = self.tasks.lock();
                if let Some(t) = tasks.iter_mut().find(|t| t.id == task_id) {
                    if let Some(s) = t.segments.get_mut(seg_idx) {
                        s.status = "DOWNLOADING".to_string();
                    }
                }
            }

            let mut stream = resp.into_data_stream();
            let mut next_write_off = start;
            let mut last_check = Instant::now();
            let mut bytes_since = 0u64;
            let mut net_batch_bytes = 0u64;
            let mut net_batch_ts = Instant::now();
            let mut write_buf: Vec<u8> = Vec::with_capacity(flush_threshold);

            while let Some(chunk_res) =
                tokio::time::timeout(Duration::from_secs(15), stream.next()).await?
            {
                let chunk = chunk_res?;
                if chunk.is_empty() {
                    continue;
                }
                let (dyn_start, dyn_end) = coord.lock().range_bounds(seg_idx);
                let cursor_off = next_write_off + write_buf.len() as u64;
                if dyn_start > dyn_end || cursor_off > dyn_end {
                    break;
                }
                let remaining = (dyn_end - cursor_off + 1) as usize;
                let slice = &chunk[..chunk.len().min(remaining)];
                write_buf.extend_from_slice(slice);

                {
                    let mut cg = coord.lock();
                    if let Some(sr) = cg.segs.get_mut(seg_idx) {
                        sr.unflushed = write_buf.len() as u64;
                    }
                }

                if write_buf.len() >= flush_threshold || slice.len() == remaining {
                    let data = std::mem::replace(&mut write_buf, Vec::with_capacity(flush_threshold));
                    let w_off = next_write_off;
                    let w_len = data.len() as u64;
                    next_write_off += w_len;
                    {
                        let mut cg = coord.lock();
                        if let Some(sr) = cg.segs.get_mut(seg_idx) {
                            sr.unflushed = 0;
                            sr.in_flight += w_len;
                        }
                    }
                    disk_actor.write(seg_idx, w_off, data).await?;
                }

                bytes_since += slice.len() as u64;
                net_batch_bytes += slice.len() as u64;
                if net_batch_bytes >= 256 * 1024 || net_batch_ts.elapsed() >= Duration::from_millis(100) {
                    self.net_mgr.record_chunk_transfer(adapter_ip, net_batch_bytes);
                    net_batch_bytes = 0;
                    net_batch_ts = Instant::now();
                }
                self.limiter.consume(slice.len()).await;

                let elapsed = last_check.elapsed().as_secs_f64();
                if elapsed >= 0.5 {
                    let speed = bytes_since as f64 / elapsed;
                    {
                        let mut cg = coord.lock();
                        if let Some(sr) = cg.segs.get_mut(seg_idx) {
                            sr.speed_bytes_sec = speed;
                        }
                    }
                    let mut tasks = self.tasks.lock();
                    if let Some(t) = tasks.iter_mut().find(|t| t.id == task_id) {
                        if let Some(s) = t.segments.get_mut(seg_idx) {
                            s.speed_bytes_sec = speed;
                            if s.status == "QUEUED" {
                                s.status = "DOWNLOADING".to_string();
                            }
                        }
                        let total_spd: f64 = t
                            .segments
                            .iter()
                            .filter(|s| s.status == "DOWNLOADING")
                            .map(|s| s.speed_bytes_sec)
                            .sum();
                        t.speed_bytes_sec = total_spd;
                        let rem_bytes = t.file_size.saturating_sub(t.downloaded_bytes);
                        t.eta_seconds = if total_spd > 1.0 && rem_bytes > 0 {
                            Some((rem_bytes as f64 / total_spd).round() as u64)
                        } else {
                            None
                        };
                    }
                    bytes_since = 0;
                    last_check = Instant::now();
                }

                let (dyn_start_after, dyn_end_after) = coord.lock().range_bounds(seg_idx);
                if dyn_start_after > dyn_end_after || (next_write_off + write_buf.len() as u64) > dyn_end_after {
                    break;
                }
            }

            if net_batch_bytes > 0 {
                self.net_mgr.record_chunk_transfer(adapter_ip, net_batch_bytes);
            }

            if !write_buf.is_empty() {
                let w_off = next_write_off;
                let w_len = write_buf.len() as u64;
                {
                    let mut cg = coord.lock();
                    if let Some(sr) = cg.segs.get_mut(seg_idx) {
                        sr.unflushed = 0;
                        sr.in_flight += w_len;
                    }
                }
                disk_actor.write(seg_idx, w_off, write_buf).await?;
            }

            {
                let mut cg = coord.lock();
                if let Some(sr) = cg.segs.get_mut(seg_idx) {
                    sr.active = false;
                    sr.completed = true;
                    sr.speed_bytes_sec = 0.0;
                }
            }
            let mut tasks = self.tasks.lock();
            if let Some(t) = tasks.iter_mut().find(|t| t.id == task_id) {
                if let Some(s) = t.segments.get_mut(seg_idx) {
                    s.status = "COMPLETED".to_string();
                    s.speed_bytes_sec = 0.0;
                }
            }
            self.auto_tuner.record_stream_success(Some(adapter_ip));
            Ok(())
        }
        .await;

        if let Err(ref e) = res {
            {
                let mut cg = coord.lock();
                if let Some(sr) = cg.segs.get_mut(seg_idx) {
                    sr.active = false;
                    sr.speed_bytes_sec = 0.0;
                }
            }
            self.flush_journal_if_due(task_id, true);
            self.auto_tuner.record_stream_error(Some(adapter_ip), &e.to_string());
        }
        res
    }

    #[allow(clippy::too_many_arguments)]
    async fn download_single(
        &self,
        task_id: &str,
        url: &str,
        referer: &str,
        adapter_ip: &str,
        part_path: &Path,
        final_path: &Path,
        buf_kb: usize,
    ) -> anyhow::Result<()> {
        use tokio::io::{AsyncWriteExt, BufWriter};

        if let Some(parent) = part_path.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }
        let existing = tokio::fs::metadata(part_path).await.map(|m| m.len()).unwrap_or(0);
        let client = self
            .link_mgr
            .pool
            .get_stream_client(self.effective_bind_ip(adapter_ip), Profile::Chrome131, true)?;
        if !adapter_ip.is_empty() {
            self.net_mgr.increment_connections(adapter_ip);
        }
        let _conn_guard = ConnGuard {
            net_mgr: &self.net_mgr,
            ip: adapter_ip.to_string(),
        };

        let res = async {
            let mut req = client.get(url);
            if !referer.is_empty() {
                req = req.header("Referer", referer);
            }
            if let Some(cf) = self.link_mgr.get_cf_session(url) {
                req = req.header("Cookie", &cf.cookie_header);
                if !cf.user_agent.is_empty() {
                    req = req.header("User-Agent", &cf.user_agent);
                }
            }
            if existing > 0 {
                req = req.header("Range", format!("bytes={existing}-"));
            }

            let resp = tokio::time::timeout(Duration::from_secs(20), req.send()).await??;
            let code = resp.status().as_u16();
            let file = if code == 206 {
                tokio::fs::OpenOptions::new().create(true).append(true).open(part_path).await?
            } else if code == 200 {
                tokio::fs::File::create(part_path).await?
            } else if code == 416 {
                let _ = tokio::fs::rename(part_path, final_path).await;
                self.complete_task(task_id, existing);
                return Ok(());
            } else {
                return Err(anyhow::anyhow!("HTTP {code}"));
            };

            let mut writer = BufWriter::with_capacity(buf_kb.max(64) * 1024, file);
            let mut downloaded = if code == 206 { existing } else { 0 };
            let mut stream = resp.into_data_stream();
            let mut last_check = Instant::now();
            let mut bytes_since = 0u64;
            let mut net_batch_bytes = 0u64;
            let mut net_batch_ts = Instant::now();

            while let Some(chunk_res) = tokio::time::timeout(Duration::from_secs(15), stream.next()).await? {
                let chunk = chunk_res?;
                if chunk.is_empty() {
                    continue;
                }
                writer.write_all(&chunk).await?;
                let clen = chunk.len() as u64;
                downloaded += clen;
                bytes_since += clen;
                net_batch_bytes += clen;
                if net_batch_bytes >= 256 * 1024 || net_batch_ts.elapsed() >= Duration::from_millis(100) {
                    self.net_mgr.record_chunk_transfer(adapter_ip, net_batch_bytes);
                    net_batch_bytes = 0;
                    net_batch_ts = Instant::now();
                }
                self.limiter.consume(chunk.len()).await;

                let elapsed = last_check.elapsed().as_secs_f64();
                if elapsed >= 0.5 {
                    let speed = bytes_since as f64 / elapsed;
                    let mut tasks = self.tasks.lock();
                    if let Some(t) = tasks.iter_mut().find(|t| t.id == task_id) {
                        t.downloaded_bytes = downloaded;
                        t.speed_bytes_sec = speed;
                        let rem = t.file_size.saturating_sub(downloaded);
                        t.eta_seconds = if speed > 1.0 && rem > 0 {
                            Some((rem as f64 / speed).round() as u64)
                        } else {
                            None
                        };
                    }
                    bytes_since = 0;
                    last_check = Instant::now();
                }
            }
            writer.flush().await?;
            if net_batch_bytes > 0 {
                self.net_mgr.record_chunk_transfer(adapter_ip, net_batch_bytes);
            }
            drop(writer);
            let _ = tokio::fs::rename(part_path, final_path).await;
            self.auto_tuner.record_stream_success(Some(adapter_ip));
            self.complete_task(task_id, downloaded);
            Ok(())
        }
        .await;

        if let Err(ref e) = res {
            self.auto_tuner.record_stream_error(Some(adapter_ip), &e.to_string());
        }
        res
    }

    fn complete_task(&self, task_id: &str, final_size: u64) {
        self.journals.lock().remove(task_id);
        self.journal_last_flush.lock().remove(task_id);
        self.journal_dirty.lock().remove(task_id);
        self.auto_retry_state.lock().remove(task_id);

        let (should_extract, extract_dir_override, delete_after) = {
            let mut tasks = self.tasks.lock();
            if let Some(t) = tasks.iter_mut().find(|t| t.id == task_id) {
                t.status = TaskStatus::Completed;
                t.downloaded_bytes = final_size;
                t.file_size = final_size;
                t.speed_bytes_sec = 0.0;
                t.eta_seconds = Some(0);
            }
            let s = self.settings.lock();
            (s.auto_extract, s.extract_dir.trim().to_string(), s.delete_archive_after_extract)
        };
        let _ = self.store.save_tasks(&self.tasks.lock());

        if should_extract {
            let tasks_snap = self.tasks.lock().clone();
            let groups = ArchiveExtractor::group_tasks_by_sequence(&tasks_snap);
            for (gkey, g) in groups {
                if g.is_complete && g.extension != "bin" {
                    if let Some(first_part) = g.first_part {
                        let already_running_or_done = self
                            .extraction_jobs
                            .lock()
                            .get(&gkey)
                            .map(|j| j.status == "EXTRACTING" || j.status == "SUCCESS")
                            .unwrap_or(false);
                        if !already_running_or_done {
                            let first_file = PathBuf::from(&g.destination_dir).join(&first_part);
                            let clean_prefix = g.prefix.trim_matches(|c| c == '.' || c == '_' || c == '-');
                            let out_base = if extract_dir_override.is_empty() {
                                PathBuf::from(&g.destination_dir)
                            } else {
                                PathBuf::from(&extract_dir_override)
                            };
                            let out_dir = out_base.join(clean_prefix);
                            let part_files: Vec<PathBuf> = tasks_snap
                                .iter()
                                .filter(|t| g.task_ids.contains(&t.id))
                                .map(|t| PathBuf::from(&t.destination_dir).join(&t.filename))
                                .collect();
                            let jobs_arc = Arc::clone(&self.extraction_jobs);
                            let store_arc = Arc::clone(&self.store);
                            let extract_sem = Arc::clone(&self.extract_sem);
                            tokio::spawn(async move {
                                let Ok(_permit) = extract_sem.acquire_owned().await else {
                                    return;
                                };
                                let _ = ArchiveExtractor::extract_archive(
                                    first_file,
                                    out_dir,
                                    gkey.clone(),
                                    part_files,
                                    delete_after,
                                    |job| {
                                        jobs_arc.lock().insert(gkey.clone(), job.clone());
                                        store_arc.enqueue_extraction_job(job);
                                    },
                                )
                                .await;
                            });
                        }
                    }
                }
            }
        }
    }

    fn fail_task(&self, task_id: &str, msg: &str) {
        let mut tasks = self.tasks.lock();
        if let Some(t) = tasks.iter_mut().find(|t| t.id == task_id) {
            t.status = TaskStatus::Failed;
            t.speed_bytes_sec = 0.0;
            t.eta_seconds = None;
            t.error_message = Some(msg.to_string());
        }
        let _ = self.store.save_tasks(&tasks);
    }

    pub fn record_handoff_event(&self, task_id: &str, filename: &str, from: &str, to: &str) {
        let ts = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs_f64())
            .unwrap_or(0.0);
        let mut evs = self.handoff_events.lock();
        evs.push(HandoffEvent {
            timestamp: ts,
            task_id: task_id.to_string(),
            filename: filename.to_string(),
            from_adapter: from.to_string(),
            to_adapter: to.to_string(),
        });
        if evs.len() > 15 {
            evs.remove(0);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_straggler_bisect_respects_unflushed_and_min_split() {
        let mut coord = ActiveSegCoordinator::from_slices(&[(0, 20 * 1024 * 1024 - 1)]);
        coord.segs[0].committed_bytes = 2 * 1024 * 1024;
        coord.segs[0].unflushed = 1024 * 1024;

        let stolen = coord.try_bisect_straggler(4).expect("should bisect");
        assert_eq!(stolen.0, 1);
        assert_eq!(coord.segs[0].end_byte + 1, stolen.1);
        assert_eq!(stolen.2, 20 * 1024 * 1024 - 1);
        assert!(stolen.1 > 3 * 1024 * 1024);

        // Tiny segment (< 1 MiB) must not bisect
        let mut tiny = ActiveSegCoordinator::from_slices(&[(0, 512 * 1024 - 1)]);
        assert!(tiny.try_bisect_straggler(4).is_none());
    }

    #[test]
    fn test_preempt_straggler_hands_off_slow_segment() {
        let mut coord = ActiveSegCoordinator::from_slices(&[(0, 50 * 1024 * 1024 - 1)]);
        coord.segs[0].committed_bytes = 2 * 1024 * 1024;
        coord.segs[0].speed_bytes_sec = 400.0 * 1024.0;
        coord.segs[0].started_at = Instant::now() - Duration::from_secs(6);

        let preempted = coord
            .try_preempt_straggler(4, 19.0 * 1024.0 * 1024.0)
            .expect("should preempt slow segment");
        assert_eq!(preempted.0, 1);
        assert_eq!(preempted.1, 2 * 1024 * 1024);
        assert_eq!(preempted.2, 50 * 1024 * 1024 - 1);
        assert_eq!(coord.segs[0].end_byte, 2 * 1024 * 1024 - 1);
        assert!(!coord.segs[0].active);
    }

    #[tokio::test]
    async fn test_manual_mode_and_tail_segment_scaling() {
        let tmp = std::env::temp_dir().join(format!("ph_dl_test_{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&tmp).unwrap();
        let db = tmp.join("test.db");
        let eng = DownloadEngine::new(&db, None).unwrap();

        {
            let mut s = eng.settings.lock();
            s.auto_tune = false;
            s.max_concurrency = 4;
            s.segments_per_file = 4;
        }
        eng.apply_auto_tune();
        let manual_segs = eng.compute_effective_segments(2_000_000_000);
        assert_eq!(manual_segs, 4);
        for ad in eng.net_mgr.get_available_adapters().into_iter().filter(|a| a.is_enabled && a.is_up) {
            assert!(ad.max_concurrency_cap >= 1);
        }

        // In auto_tune mode with 0 queued and 1 downloading task, tail segment harvesting scales >= 6
        {
            let mut s = eng.settings.lock();
            s.auto_tune = true;
            s.segments_per_file = 4;
            let mut t = DownloadTask::new("https://example.com/part01.rar".into(), tmp.to_string_lossy().into(), "part01.rar".into());
            t.status = TaskStatus::Downloading;
            t.file_size = 2_000_000_000;
            eng.tasks.lock().push(t);
        }
        eng.apply_auto_tune();
        let tail_segs = eng.compute_effective_segments(2_000_000_000);
        assert!(tail_segs >= 6);

        eng.shutdown();
        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn test_work_stealing_continues_after_many_completed_segments() {
        let mut slices = vec![(0u64, 999u64); 20];
        slices.push((0, 30 * 1024 * 1024 - 1));
        let mut coord = ActiveSegCoordinator::from_slices(&slices);
        for i in 0..20 {
            coord.segs[i].active = false;
            coord.segs[i].completed = true;
        }
        assert_eq!(coord.active_count(), 1);
        let stolen = coord.try_bisect_straggler(4).expect("must steal even with 20 historical completed segs");
        assert_eq!(stolen.0, 21);
        assert_eq!(coord.active_count(), 2);
    }

    #[tokio::test]
    async fn test_disk_writer_actor_coalesces_and_preserves_sha256() {
        use sha2::{Digest, Sha256};

        let tmp = std::env::temp_dir().join(format!("ph_writer_test_{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&tmp).unwrap();
        let part_path = tmp.join("payload.bin.part");
        let total_len: usize = 6 * 1024 * 1024;
        platform::preallocate_sparse_file(&part_path, total_len as u64).unwrap();

        let payload: Vec<u8> = (0..total_len).map(|i| ((i * 31 + 7) % 251) as u8).collect();
        let expected_sha = Sha256::digest(&payload).to_vec();

        let writer = PositionalWriter::open(&part_path).unwrap();
        let journal = Arc::new(Mutex::new(IntervalJournal::new(total_len as u64)));
        let j_cb = Arc::clone(&journal);
        let actor = Arc::new(DiskWriterActor::spawn(writer, move |committed| {
            let mut j = j_cb.lock();
            for &(_, off, len) in committed {
                j.add_range(off, off + len - 1);
            }
        }));

        // Submit contiguous and out-of-order 512 KiB chunks concurrently across 4 tasks
        let chunk_sz = 512 * 1024;
        let mut handles = Vec::new();
        for w in 0..4usize {
            let a = Arc::clone(&actor);
            let p = payload.clone();
            handles.push(tokio::spawn(async move {
                let mut idx = w;
                while idx * chunk_sz < p.len() {
                    let s = idx * chunk_sz;
                    let e = (s + chunk_sz).min(p.len());
                    a.write(w, s as u64, p[s..e].to_vec()).await.unwrap();
                    idx += 4;
                }
            }));
        }
        for h in handles {
            h.await.unwrap();
        }
        actor.flush().await.unwrap();
        assert!(journal.lock().is_complete());

        let disk_bytes = std::fs::read(&part_path).unwrap();
        let actual_sha = Sha256::digest(&disk_bytes).to_vec();
        assert_eq!(actual_sha, expected_sha);

        let _ = std::fs::remove_dir_all(&tmp);
    }
}
