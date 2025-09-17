use dioxus::prelude::*;
use tokio::sync::mpsc;

mod network;
use network::{NetworkCommand, NetworkEvent};

#[component]
pub fn ChatRoom() -> Element {
    let mut input_value = use_signal(|| String::new());
    let mut messages = use_signal(|| Vec::<String>::new());

    let (network_tx, mut network_rx) = mpsc::channel(32);
    let (ui_tx, ui_rx) = mpsc::channel(32);

    // Initialize network task
    spawn(async move {
        let _ = network::start(ui_rx, network_tx).await;
    });

    // Handle incoming messages from the network
    spawn(async move {
        while let Some(event) = network_rx.recv().await {
            match event {
                NetworkEvent::MessageReceived(message) => {
                    messages.write().push(message);
                }
                NetworkEvent::PeerConnected(peer_id) => println!("Peer connected: {}", peer_id),
                NetworkEvent::PeerDisconnected(peer_id) => {
                    println!("Peer disconnected: {}", peer_id);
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
