use crate::AppState;


use std::{ 
    sync::Arc, 
    time::Duration
};
use rust_socketio::{
    asynchronous::{Client, ClientBuilder},
    TransportType,
};
use socketioxide::{
    SocketIo, 
    extract::{Data, SocketRef, State}, 
    layer::SocketIoLayer, 
    socket::DisconnectReason
};
use futures_util::FutureExt;
use tokio;
use serde::{Serialize, Deserialize};







// What travels around the network
#[derive(Clone, Serialize, Deserialize)]
pub struct ChatMessage {
    pub id: String,
    pub origin: String,
    pub from: String,
    pub body: String,
}


type Shared = Arc<AppState>;
impl AppState {
    /// Push a message to every connected peer.
    async fn relay(&self, msg: &ChatMessage) {
        // Clone clients out so we don't hold the lock across awaits
        let clients: Vec<(String, Client)> = self
            .peers
            .lock().await
            .read()
            .await
            .iter()
            .map(|(u, c)| (u.clone(), c.clone()))
            .collect();

        for (url, client) in clients {
            if let Err(e) = client.emit("relay", serde_json::json!(msg)).await {
                eprintln!("relay to {url} failed: {e}");
            }
        }
    }

    /// Mark an ID as seen. Returns false if it was already seen.
    async fn first_sight(&self, id: &str) -> bool {
        if self.seen.lock().await.contains_key(id) {
            return false;
        }
        self.seen.lock().await.insert(id.to_string(), ());
        true
    }
}





pub fn set_up_sockets(state: &Arc<AppState>) -> SocketIoLayer {
    let (layer, io) = SocketIo::builder()
        .max_payload(10_000_000)
        .max_buffer_size(10_000) 
        .with_state(Arc::clone(&state))
        .build_layer();

    io.ns("/", when_user_connected);

    let peer_urls = vec!["https://tunnel.twentythreeinreverse.com", "https://server.twentythreeinreverse.com"];
    for url in peer_urls {
        tokio::spawn(maintain_peer(url.to_string(), Arc::clone(&state)));
    }

    layer
}




async fn when_user_connected(socket: SocketRef){
    socket.on("message", on_user_message);
    socket.on("relay", on_relay);
    socket.on_disconnect(when_user_disconnect);
}

async fn when_user_disconnect(s: SocketRef, reason: DisconnectReason){
    println!("Socket {} on ns {} disconnected, reason: {:?}", s.id, s.ns(), reason);
}

async fn on_user_message(
    socket: SocketRef,
    state: State<Shared>,
    Data(msg): Data<ChatMessage>,
) {
    let _ = state.first_sight(&msg.id);
    // Deliver to other local users (like socket.broadcast.emit in JS)
    let _ = socket.broadcast().emit("message", &msg).await;
    // Propagate to the rest of the network
    state.relay(&msg).await;
}





async fn on_relay(
    io: SocketIo, 
    state: State<Shared>, 
    Data(msg): Data<ChatMessage>
) {
    // Drop anything we've already processed: this is what stops loops
    if !state.first_sight(&msg.id).await {
        return;
    }
    // Deliver to local users
    if let Some(users) = io.of("/") {
        let _ = users.emit("message", &msg).await;
    }
    // Keep gossiping onward
    state.relay(&msg).await;
}

async fn maintain_peer(url: String, state: Arc<AppState>,) {
    loop {
        let result = ClientBuilder::new(url.clone())
            .namespace("/peers")
            .transport_type(TransportType::Websocket)
            .reconnect(true)
            .reconnect_delay(1_000, 30_000)
            .on("error", |err, _| async move { eprintln!("peer error: {err:?}") }.boxed())
            .connect()
            .await;

        match result {
            Ok(client) => {
                println!("connected to peer {url}");
                state.peers.lock().await.write().await.insert(url.clone(), client);
                return; // the library handles reconnects from here
            }
            Err(e) => {
                // Initial connect failed (peer down). Retry without blocking other peers.
                eprintln!("peer {url} unavailable ({e}), retrying in 5s");
                tokio::time::sleep(Duration::from_secs(5)).await;
            }
        }
    }
}


