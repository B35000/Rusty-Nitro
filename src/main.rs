/* app modules */
pub mod socket_work;
pub mod blockchain_work;


/* imports and required external crates */
use std::{
    collections::{HashMap, BTreeMap}, 
    env, 
    sync::Arc, 
    time::Duration,
    error
};
use alloy::transports::http::reqwest::RequestBuilder;
use axum::{
    extract::{Path, State as AxumState}, 
    routing::{get, post}, 
    Json, 
    Router
};
use serde::{Serialize, Deserialize};
use tokio::{
    net::TcpListener,
    sync::{Mutex, RwLock}
};
use serde_json;
use moka::sync::Cache;
use rust_socketio::{
    asynchronous::{Client}
};
use tokio_cron_scheduler::{
    Job, 
    JobScheduler, 
    JobSchedulerError
};
use sqlx::sqlite::{
    SqliteConnectOptions, 
    SqliteJournalMode, 
    SqlitePoolOptions
};
use sqlx::SqlitePool;
use reqwest;




#[tokio::main]
async fn main() -> Result<(), Box<dyn error::Error>> {
    let state = Arc::new(load_backup().await?);
    let layer = socket_work::set_up_sockets(&state);
    let mut sched = JobScheduler::new().await?;

    schedule_background_jobs(&mut sched, Arc::clone(&state)).await?;

    let app = Router::new()
        .route("/", get(|| async { "Hello, World!" }))
        .route("/hello", get(hello))
        .route("/users", post(create_user))
        .route("/users/{id}", get(show_user))
        .layer(layer)
        .with_state(Arc::clone(&state));


    let listener = TcpListener::bind("0.0.0.0:3000").await?;
    println!("Server running on port 3000");

    axum::serve(listener, app)
    .with_graceful_shutdown(shutdown_signal())
    .await.unwrap();

    save_backup(&state).await?;
    Ok(())
}


#[derive(Clone)]
pub struct AppState {
    node_id: Arc<Mutex<String>>,
    seen: Arc<Mutex<Cache<String,()>>>,
    peers: Arc<Mutex<RwLock<HashMap<String, Client>>>>,
    db: SqlitePool,
    beacon_indexer: String,
    http: reqwest::Client,
    sync: Arc<Mutex<E5SyncState>>
}

#[derive(Debug, Default)]
pub struct E5SyncState {
    pub first_block: u64,
    pub block_hashes: BTreeMap<u64, blockchain_work::BlockRecord>,
    pub current_block: HashMap<String, u64>,
}

type Shared = Arc<AppState>;
impl AppState {
    
}



#[derive(Serialize)]
struct User {
    id: u64,
    name: String,
}

async fn show_user(Path(id): Path<u64>) -> Json<User> {
    Json(
        User { 
            id, 
            name: format!("user-{id}") 
        }
    )
}

async fn hello(AxumState(state): AxumState<Shared>) ->  String {
    // let greeting = state.greeting.lock().await;
    // greeting.to_string()
    "hello".to_string()
}


#[derive(Deserialize)]
struct CreateUser {
    name: String,
}

async fn create_user(
    AxumState(state): AxumState<Shared>, 
    Json(payload): Json<CreateUser>
) -> Json<User> {
    // let greeting = state.greeting.lock().await;
    // let greeting_text = greeting.to_string();
    // println!("greeting, {greeting_text}");

    Json(User {
        id: 1,
        name: payload.name,
    })
}










//------------------schedule jobs-------------------
async fn schedule_background_jobs(
    sched: &mut JobScheduler, 
    state: Arc<AppState>
) -> Result<(), JobSchedulerError> {
    /* 
        sec   min   hour   day of month   month   day of week
        *     *     *      *              *       *
    */

    /* load_events_for_all_e5s() */
    let load_all_events_state = Arc::clone(&state);
    sched.add(
        Job::new_async("* 1/2 * * * *", |_uuid, _l| {
            Box::pin(async move {
                println!("Run after every 2 minutes");
            })
        })?
    ).await?;

    /* store_back_up_of_data() */
    sched.add(
        Job::new_async("* * 1/2 * * *", |uuid, mut l| {
            Box::pin(async move {
                println!("I run async every 2 hrs");
            })
        })?
    ).await?;

    sched.shutdown_on_ctrl_c();

    Ok(())
}














//---------------shutdown and cleanup---------------

async fn save_backup(state: &AppState) -> Result<(), Box<dyn std::error::Error>> {

    Ok(())
}

async fn load_backup() -> Result<AppState, Box<dyn std::error::Error>> {
    let seen = Cache::builder()
            .time_to_live(Duration::from_secs(300))
            .max_capacity(100_000)
            .build();
    let db = init_db().await?;

    let new_sync = E5SyncState {
        first_block: 0,
        block_hashes: BTreeMap::new(),
        current_block: HashMap::new(),
    };

    let state = AppState {
        node_id: Arc::new(Mutex::new(env::var("NODE_ID").unwrap_or_else(|_| "node-a".into()))),
        seen: Arc::new(Mutex::new(seen)),
        peers: Arc::new(Mutex::new(RwLock::new(HashMap::new()))),
        db,
        beacon_indexer: String::from("https://server.twentythreeinreverse.com"),
        http: reqwest::Client::new(),
        sync: Arc::new(Mutex::new(new_sync)),
    };
    
    Ok(state)
}

async fn init_db() -> Result<SqlitePool, Box<dyn std::error::Error>> {
    let options = SqliteConnectOptions::new()
        .filename("app.db")
        .create_if_missing(true)
        .journal_mode(SqliteJournalMode::Wal); // better concurrency, crash-safe

    let pool = SqlitePoolOptions::new()
        .max_connections(5)
        .connect_with(options)
        .await?;

    // Embeds ./migrations into the binary at compile time and applies any new ones
    sqlx::migrate!("./migrations").run(&pool).await?;

    Ok(pool)
}

async fn shutdown_signal() {
    tokio::signal::ctrl_c()
        .await
        .expect("Failed to install Ctrl+C handler");

    println!("Shutting down server...");
}