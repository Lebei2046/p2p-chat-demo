use dioxus::prelude::*;
use std::sync::Arc;
use tokio::sync::Mutex;
use tokio::sync::mpsc;

mod network;
use network::{NetworkCommand, NetworkEvent};

#[component]
pub fn ChatRoom() -> Element {
    let mut input_value = use_signal(|| String::new());
    let mut messages = use_signal(|| Vec::<String>::new());
    let (network_tx, network_rx) = mpsc::channel(32);
    let network_rx = Arc::new(Mutex::new(network_rx));
    let (ui_tx, ui_rx) = mpsc::channel(32);
    let ui_rx = Arc::new(Mutex::new(ui_rx));

    // Initialize network task
    use_future(move || {
        let network_tx = network_tx.clone();
        let ui_rx = Arc::clone(&ui_rx);
        async move {
            let mut rx = ui_rx.lock().await;
            network::start(&mut *rx, network_tx).await;
        }
    });

    // Handle incoming messages from the network
    use_future(move || {
        let network_rx = Arc::clone(&network_rx);
        async move {
            let mut rx = network_rx.lock().await;
            while let Some(event) = rx.recv().await {
                match event {
                    NetworkEvent::MessageReceived(message) => {
                        messages.write().push(message);
                    }
                    NetworkEvent::PeerConnected(peer_id) => println!("Peer connected: {}", peer_id),
                    NetworkEvent::PeerDisconnected(peer_id) => {
                        println!("Peer disconnected: {}", peer_id)
                    }
                }
            }
        }
    });

    rsx! {
        div {
            h1 { "Chat Room" }
            div {
                input {
                    value: "{input_value}",
                    oninput: move |e| input_value.set(e.value()),
                }
                button {
                    onclick: move |_| {
                        if !input_value().is_empty() {
                            let message = input_value().clone();
                            let tx = ui_tx.clone();
                            spawn(async move {
                                tx.send(NetworkCommand::SendMessage(message)).await.unwrap();
                            });
                            input_value.set(String::new());
                        }
                    },
                    "Send"
                }
            }
            ul {
                for message in messages.read().iter() {
                    li { "{message}" }
                }
            }
        }
    }
}
