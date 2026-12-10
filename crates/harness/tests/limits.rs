//! The numeric bounds this workspace carries, compared with the specification's published
//! `schema/limits.json`.
//!
//! The bounds have one home: `specification/schema/limits.json` names each number, its unit
//! and the section that owns it. A constant here is a copy of one, and a copy drifts
//! silently — the number still looks right in the code it sits in. This test reads the
//! vendored copy (`scripts/sync-limits.sh` refreshes it) and fails when a constant and its
//! entry disagree, and when the specification publishes a bound no constant here answers.
//!
//! The file is vendored inside the Cargo workspace and handed in as `SELVAGE_LIMITS`, because
//! the Nix sandbox receives only the workspace. A missing file or entry must fail rather
//! than silently skip the comparison.

use std::collections::{BTreeMap, BTreeSet};
use std::env;
use std::fs;
use std::path::{Path, PathBuf};

use selvage_client::peer::FRAME_BUDGET;
use selvage_client::{host, sealed};
use selvage_protocol as proto;
use selvage_protocol::close;
use selvaged::{
    MAX_FRAME_BYTES, MAX_HEAD_BYTES, MAX_MISSED_PINGS, ServerConfig, budget,
    room,
};
use serde::Deserialize;

/// The scale of a `MiB` entry, in bytes.
const MIB: u64 = 1024 * 1024;

/// One published bound.
#[derive(Debug, Deserialize)]
struct Entry {
    name: String,
    value: u64,
    /// The unit the specification writes, so a comparison that fails says in which.
    unit: String,
}

/// The published file.
#[derive(Debug, Deserialize)]
struct Catalog {
    limits: Vec<Entry>,
}

/// The published bounds by name: each one's value and the unit it is written in.
type Bounds = BTreeMap<String, (u64, String)>;

/// The path of the vendored copy: `SELVAGE_LIMITS` when the build supplies it, otherwise this
/// crate's `tests/limits.json`.
fn path() -> PathBuf {
    env::var_os("SELVAGE_LIMITS").map_or_else(
        || Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/limits.json"),
        PathBuf::from,
    )
}

/// The published bounds by name.
///
/// A file that is missing, unreadable, empty, malformed or names a bound twice is an error
/// rather than a smaller run: a pin that reads nothing would otherwise report a clean tree.
/// The caller turns it into the test's failure.
fn published() -> Result<Bounds, String> {
    let path = path();
    let text = fs::read_to_string(&path).map_err(|error| {
        format!(
            "the published bounds are unreadable at {}: {error}",
            path.display()
        )
    })?;
    let catalog: Catalog = serde_json::from_str(&text).map_err(|error| {
        format!("{} is not a limits file: {error}", path.display())
    })?;
    if catalog.limits.is_empty() {
        return Err(format!("{} carries no bounds", path.display()));
    }
    let mut out = BTreeMap::new();
    for entry in catalog.limits {
        let previous =
            out.insert(entry.name.clone(), (entry.value, entry.unit));
        if previous.is_some() {
            return Err(format!(
                "{} names {} twice",
                path.display(),
                entry.name
            ));
        }
    }
    Ok(out)
}

/// A `usize` as the `u64` the published values are.
fn wide(value: usize) -> u64 {
    u64::try_from(value).unwrap_or(u64::MAX)
}

/// A byte count in the `MiB` a bound publishes. A count that is not a whole number of MiB has
/// no published value to equal, so it reads as `u64::MAX` and fails the comparison below
/// rather than passing on its truncated quotient.
fn in_mib(bytes: usize) -> u64 {
    exact_multiple(bytes, MIB)
}

/// A byte count in the `KiB` a bound publishes, held to the same exactness as [`in_mib`].
fn in_kib(bytes: usize) -> u64 {
    exact_multiple(bytes, 1024)
}

/// `bytes` in units of `scale`, or `u64::MAX` when `scale` does not divide it exactly.
fn exact_multiple(bytes: usize, scale: u64) -> u64 {
    let wide_bytes = wide(bytes);
    match wide_bytes.checked_div(scale) {
        Some(quotient) if quotient.checked_mul(scale) == Some(wide_bytes) => {
            quotient
        }
        _ => u64::MAX,
    }
}

/// Every constant this workspace owns that a published bound names, in the unit that bound
/// publishes.
#[test]
fn the_workspace_bounds_are_the_published_ones() {
    let published = published().unwrap_or_else(|error| panic!("{error}"));
    let config = ServerConfig::default();

    let owned: [(&str, u64); 26] = [
        ("hello_timeout", config.hello_timeout.as_secs()),
        ("http_head_timeout", config.head_timeout.as_secs()),
        ("ws_ping_interval", config.ping_interval.as_secs()),
        ("connection_cap", wide(config.max_connections)),
        ("room_cap", wide(config.max_rooms)),
        ("peers_per_room", wide(config.max_peers_per_room)),
        ("outbound_queue_frames", wide(room::MAX_QUEUE_FRAMES)),
        ("outbound_queue_bytes", in_mib(config.max_queue_bytes)),
        ("inbound_text_envelope", in_mib(config.max_envelope_bytes)),
        ("inbound_rate", in_mib(config.inbound_bytes_per_sec)),
        ("inbound_burst", in_mib(config.inbound_burst_bytes)),
        (
            "inbound_frame_charge_floor",
            in_kib(budget::FRAME_COST_BYTES),
        ),
        (
            "inbound_small_frame_ceiling",
            wide(config.inbound_bytes_per_sec)
                .checked_div(wide(budget::FRAME_COST_BYTES))
                .unwrap_or(0),
        ),
        ("display_name_length", wide(proto::DISPLAY_NAME_MAX_UTF16)),
        ("close_code_min", u64::from(close::PROTOCOL_ERROR)),
        ("close_code_max", u64::from(close::ROOM_GONE)),
        ("nesting_depth", wide(proto::MAX_NESTING_DEPTH)),
        ("listing_path_bytes", wide(sealed::MAX_PATH_BYTES)),
        ("listing_paths", wide(host::MAX_LISTING_PATHS)),
        ("listing_path_bytes_total", in_mib(host::MAX_LISTING_BYTES)),
        ("http_request_head", in_kib(MAX_HEAD_BYTES)),
        ("ws_ping_unanswered_intervals", u64::from(MAX_MISSED_PINGS)),
        // One constant bounds both the frame and the message size at the socket
        // (`max_frame_size` and `max_message_size` take the same value), so the two
        // published bounds are compared against it here rather than against two copies.
        ("inbound_frame", in_mib(MAX_FRAME_BYTES)),
        ("inbound_message", in_mib(MAX_FRAME_BYTES)),
        ("frame_budget", FRAME_BUDGET),
        ("absence_charge", host::ABSENCE_CHARGE),
    ];

    let mut missing = Vec::new();
    let mut wrong = Vec::new();
    for (name, actual) in owned {
        match published.get(name) {
            None => missing.push(name),
            Some((value, _)) if *value == actual => {}
            Some((value, unit)) => wrong.push(format!(
                "{name}: the workspace carries {actual} {unit}, the specification publishes \
                 {value} {unit}"
            )),
        }
    }
    // The other direction: a published bound with no workspace constant compared against it
    // is a bound that can drift unobserved, which is the failure this test exists to prevent.
    let owned_names: BTreeSet<&str> =
        owned.iter().map(|(name, _)| *name).collect();
    let unowned: Vec<&String> = published
        .keys()
        .filter(|name| !owned_names.contains(name.as_str()))
        .collect();
    assert!(
        unowned.is_empty(),
        "the specification publishes bounds this workspace does not compare: {unowned:?}"
    );
    assert!(
        missing.is_empty(),
        "the published bounds carry no entry for {missing:?}"
    );
    assert!(
        wrong.is_empty(),
        "{} of {} bounds disagree with the specification:\n{}",
        wrong.len(),
        owned.len(),
        wrong.join("\n")
    );
}
