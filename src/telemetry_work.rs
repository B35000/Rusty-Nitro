use crate::AppState;

use std::{
    sync::Arc,
    path::Path,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use serde::{Deserialize, Serialize};

use sysinfo::{
    Disks, 
    Networks, 
    Pid, 
    ProcessesToUpdate, 
    System
};
use tokio::time::{
    interval_at, 
    Instant, 
    MissedTickBehavior
};

use sqlx::{
    QueryBuilder, 
    Sqlite,
    types::Json
};

type Shared = Arc<AppState>;


const MB: u64 = 1024 * 1024;
const SAMPLE_EVERY: Duration = Duration::from_secs(30);
const KEEP_MS: i64 = 24 * 60 * 60 * 1000;






pub async fn run_telemetry_loop(state: Shared) {
    let mut collector = TelemetryCollector::new();

    // interval_at: the first tick fires after one period, giving the CPU counters time to accumulate
    let mut ticker = interval_at(Instant::now() + SAMPLE_EVERY, SAMPLE_EVERY);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);

    loop {
        ticker.tick().await;

        let mut sample = collector.collect();
        sample.db_size = database_size(&state).await.unwrap_or(0);
        sample.db_connections = state.db.size() as i64;
        sample.tokio_tasks = tokio::runtime::Handle::current()
            .metrics()
            .num_alive_tasks() as i64;

        if let Err(e) = record_sample(&state, &sample).await {
            eprintln!("telemetry write failed: {e}");
        }
    }
}



pub struct TelemetryCollector {
    sys: System,
    disks: Disks,
    networks: Networks,
    pid: Pid,
}


impl TelemetryCollector {
    pub fn new() -> Self {
        let pid = sysinfo::get_current_pid().expect("cannot determine own pid");
        let mut sys = System::new();
        // prime the CPU counters so the first real sample isn't 0
        sys.refresh_cpu_usage();
        sys.refresh_processes(ProcessesToUpdate::Some(&[pid]), true);
        Self {
            sys,
            disks: Disks::new_with_refreshed_list(),
            networks: Networks::new_with_refreshed_list(),
            pid,
        }
    }

    /// Mirrors get_default_partition_name(): root on unix, C: on Windows.
    fn root_disk_mb(&self) -> (i64, i64) {
        let root = if cfg!(windows) { "C:\\" } else { "/" };
        self.disks
            .list()
            .iter()
            .find(|d| d.mount_point() == Path::new(root))
            .map(|d| {
                let total = d.total_space() / MB;
                let free = d.available_space() / MB;
                ((total - free) as i64, total as i64)
            })
            .unwrap_or((0, 0)) // same fallback as the JS catch
    }

    /// Everything that doesn't need the database.
    pub fn collect(&mut self) -> TelemetrySample {
        self.sys.refresh_memory();
        self.sys.refresh_cpu_usage();
        self.sys
            .refresh_processes(ProcessesToUpdate::Some(&[self.pid]), true);
        self.disks.refresh(true);
        self.networks.refresh(true);

        let (consumed_disk_mb, total_disk_mb) = self.root_disk_mb();

        let (process_rss, process_virtual, process_cpu) = self
            .sys
            .process(self.pid)
            .map(|p| (p.memory() as i64, p.virtual_memory() as i64, p.cpu_usage() as f64))
            .unwrap_or_default();

        let (net_received, net_sent) = self.networks.iter().fold((0u64, 0u64), |(rx, tx), (_, n)| {
            (rx + n.total_received(), tx + n.total_transmitted())
        });

        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64;

        TelemetrySample {
            timestamp,
            consumed_disk_mb,
            total_disk_mb,
            process_rss,
            process_virtual,
            free_ram: self.sys.available_memory() as i64,
            total_ram: self.sys.total_memory() as i64,
            process_cpu,
            system_cpu: self.sys.global_cpu_usage() as f64,
            load_1: System::load_average().one,
            net_received: net_received as i64,
            net_sent: net_sent as i64,
            // filled in by the caller, these come from the runtime and the pool
            db_size: 0,
            tokio_tasks: 0,
            db_connections: 0,
        }
    }
}



#[derive(Debug, Clone, Serialize, sqlx::FromRow)]
pub struct TelemetrySample {
    pub timestamp: i64,
    pub consumed_disk_mb: i64,
    pub total_disk_mb: i64,
    pub process_rss: i64,
    pub process_virtual: i64,
    pub free_ram: i64,
    pub total_ram: i64,
    pub process_cpu: f64,
    pub system_cpu: f64,
    pub load_1: f64,
    pub net_received: i64,
    pub net_sent: i64,
    pub db_size: i64,
    pub tokio_tasks: i64,
    pub db_connections: i64,
}

pub async fn record_sample(state: &Shared, s: &TelemetrySample) -> Result<u64, sqlx::Error> {
    let mut tx = state.db.begin().await?;

    sqlx::query(
        "INSERT INTO telemetry (
            timestamp, consumed_disk_mb, total_disk_mb, process_rss, process_virtual,
            free_ram, total_ram, process_cpu, system_cpu, load_1,
            net_received, net_sent, db_size, tokio_tasks, db_connections
         ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
         ON CONFLICT(timestamp) DO NOTHING",
    )
    .bind(s.timestamp)
    .bind(s.consumed_disk_mb)
    .bind(s.total_disk_mb)
    .bind(s.process_rss)
    .bind(s.process_virtual)
    .bind(s.free_ram)
    .bind(s.total_ram)
    .bind(s.process_cpu)
    .bind(s.system_cpu)
    .bind(s.load_1)
    .bind(s.net_received)
    .bind(s.net_sent)
    .bind(s.db_size)
    .bind(s.tokio_tasks)
    .bind(s.db_connections)
    .execute(&mut *tx)
    .await?;

    let pruned = sqlx::query("DELETE FROM telemetry WHERE timestamp < ?")
        .bind(s.timestamp - KEEP_MS)
        .execute(&mut *tx)
        .await?
        .rows_affected();

    tx.commit().await?;
    Ok(pruned)
}

async fn database_size(state: &Shared) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar("SELECT page_count * page_size FROM pragma_page_count(), pragma_page_size()")
        .fetch_one(&state.db)
        .await
}


pub async fn fetch_telemetry_data(state: &Shared) -> Result<Vec<TelemetrySample>, sqlx::Error> {
    let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64;
    
    let samples: Vec<TelemetrySample> =
    sqlx::query_as("SELECT * FROM telemetry WHERE timestamp >= ? ORDER BY timestamp")
        .bind(timestamp - KEEP_MS)
        .fetch_all(&state.db)
        .await?;

    Ok(samples)
}







