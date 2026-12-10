//! Times `Reader` signer lookup and the replayed-frame path at a roster of
//! 512 committed signers, the size a large room reaches. Run with:
//!
//! `cargo run --release -p selvage-client --example bench_sealed`
//!
//! The replayed frame is the per-frame shape a duplicate delivery pays: the
//! reader resolves the signer, then refuses the frame on its mark. Before the
//! key-id index both walks scanned every committed signer in canonical order
//! and hashed each key to compare ids.

use std::collections::BTreeMap;
use std::error::Error as StdError;
use std::time::Instant;

use selvage_client::sealed::{
    PeerEntry, Reader, Recipe, RoomKey, RoomState, SessionKey, seal,
};

type Failure = Box<dyn StdError>;

fn seed_for(index: u32) -> [u8; 32] {
    let mut seed = [0u8; 32];
    for (slot, byte) in seed.iter_mut().zip(index.to_le_bytes()) {
        *slot = byte;
    }
    seed
}

fn nonce_for(counter: u64) -> [u8; 12] {
    let mut nonce = [0u8; 12];
    for (slot, byte) in nonce.iter_mut().zip(counter.to_le_bytes()) {
        *slot = byte;
    }
    nonce
}

fn timeit(name: &str, iterations: u64, mut run: impl FnMut() -> u64) {
    let mut sink: u64 = 0;
    for _ in 0..iterations {
        sink = sink.wrapping_add(run());
    }
    let start = Instant::now();
    let mut sink: u64 = 0;
    for _ in 0..iterations {
        sink = sink.wrapping_add(run());
    }
    let elapsed = start.elapsed();
    let per_iteration = elapsed
        .as_nanos()
        .checked_div(u128::from(iterations))
        .unwrap_or(0);
    println!(
        "{name}: {iterations} iterations in {elapsed:?} ({per_iteration} ns/iter) sink={sink}"
    );
}

fn main() -> Result<(), Failure> {
    let room_id = "r-bench";
    let host = SessionKey::from_seed([200u8; 32]);
    let room_key = RoomKey([9u8; 32]);
    let signers: Vec<SessionKey> = (0..512_u32)
        .map(|index| SessionKey::from_seed(seed_for(index)))
        .collect();
    let signer = signers.first().ok_or("no signers")?;
    let peers: BTreeMap<String, PeerEntry> = signers
        .iter()
        .enumerate()
        .map(|(index, key)| {
            (
                key.public().encode(),
                PeerEntry {
                    peer_id: format!("p-{index}"),
                    role: "guest".to_string(),
                },
            )
        })
        .collect();
    let mut reader = Reader::new(room_id, room_key, host.public());
    reader.apply_own(&RoomState {
        issued: 1,
        listing: vec!["src/main.rs".to_string()],
        peers,
    });
    let frame_key = room_key.frame_key(room_id);
    let plaintext = br#"{"holds":["src/main.rs"]}"#;
    let frames: Vec<Vec<u8>> = (1..=2000_u64)
        .map(|counter| {
            seal(
                &Recipe {
                    room_id,
                    frame_key: &frame_key,
                    kind: 3,
                    epoch: 0,
                    counter,
                    nonce: nonce_for(counter),
                    signer,
                },
                plaintext,
            )
            .map(|sealed| sealed.bytes())
        })
        .collect::<Result<Vec<Vec<u8>>, _>>()?;
    let first = frames.first().ok_or("no frames")?;
    if !reader.read(first).ok {
        return Err("the priming frame was refused".into());
    }
    let key_id = signer.public().id();
    timeit("Reader::by_key_id roster=512", 20_000, || {
        u64::try_from(reader.by_key_id(key_id).len()).unwrap_or(0)
    });
    timeit("Reader::read REPLAYED kind3 roster=512", 20_000, || {
        u64::from(!reader.read(first).ok)
    });
    Ok(())
}
