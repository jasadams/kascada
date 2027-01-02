//! A relay between clients and the broker that makes the answer to the first ListOffsets
//! request late, as a slow network or a busy broker can.

use std::sync::{Arc, Mutex, mpsc};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

const FETCH: i16 = 1;
const LIST_OFFSETS: i16 = 2;

/// Pass everything on between `listener` and the broker, but hold the first ListOffsets
/// request until a client sends a Fetch. The receiver hears when it is held.
pub fn hold_first_list_offsets(listener: TcpListener, broker: String) -> mpsc::Receiver<()> {
    let (held, is_held) = mpsc::channel();
    let held = Arc::new(Mutex::new(Some(held)));
    let fetching = Arc::new(watch::Sender::new(false));
    tokio::spawn(async move {
        loop {
            let client = listener.accept().await.unwrap().0;
            let broker = TcpStream::connect(&broker).await.unwrap();
            tokio::spawn(relay(client, broker, held.clone(), fetching.clone()));
        }
    });
    is_held
}

async fn relay(
    client: TcpStream,
    broker: TcpStream,
    held: Arc<Mutex<Option<mpsc::Sender<()>>>>,
    fetching: Arc<watch::Sender<bool>>,
) {
    let (mut from_client, mut to_client) = client.into_split();
    let (mut from_broker, mut to_broker) = broker.into_split();
    tokio::spawn(async move { tokio::io::copy(&mut from_broker, &mut to_client).await });

    // Requests keep being read while one is held, to see the Fetch that frees it.
    let (queue, mut requests) = tokio::sync::mpsc::unbounded_channel::<(i16, Vec<u8>)>();
    let mut fetch_seen = fetching.subscribe();
    tokio::spawn(async move {
        while let Some((api, request)) = requests.recv().await {
            if api == LIST_OFFSETS {
                let first = held.lock().unwrap().take();
                if let Some(first) = first {
                    let _ = first.send(());
                    fetch_seen.wait_for(|seen| *seen).await.unwrap();
                }
            }
            if to_broker.write_all(&request).await.is_err() {
                return;
            }
        }
    });
    while let Ok(length) = from_client.read_u32().await {
        let mut request = length.to_be_bytes().to_vec();
        request.resize(4 + length as usize, 0);
        if from_client.read_exact(&mut request[4..]).await.is_err() {
            return;
        }
        let api = i16::from_be_bytes([request[4], request[5]]);
        if api == FETCH {
            fetching.send_replace(true);
        }
        if queue.send((api, request)).is_err() {
            return;
        }
    }
}
