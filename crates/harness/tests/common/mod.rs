//! Helpers the vector suites share: hex decoding and encoding, the fixture
//! keys, member reads and the vectors root. One copy, so the two suites cannot
//! drift on what a hex string or a key entry means.

use std::env;
use std::path::{Path, PathBuf};

use selvage_client::sealed::SessionKey;
use serde_json::Value;

/// One fixture keypair, from `vectors/fixture/keys.json`.
pub struct FixtureKey {
    pub public: [u8; 32],
    pub private: [u8; 32],
}

/// Reads one string member of a JSON entry, naming the member in the refusal.
pub fn member_text<'a>(
    value: &'a Value,
    member: &str,
) -> Result<&'a str, String> {
    value
        .get(member)
        .and_then(Value::as_str)
        .ok_or_else(|| format!("an entry has no string {member:?}"))
}

/// The 32-byte array a key half must be.
pub fn to32(raw: &[u8]) -> Result<[u8; 32], String> {
    raw.try_into()
        .map_err(|_| "not a 32-byte value".to_string())
}

/// Hex, with or without the whitespace a vector writes between bytes. An odd
/// number of digits is refused rather than read as a trailing nibble.
pub fn hex_bytes(text: &str) -> Result<Vec<u8>, String> {
    let compact: String = text.chars().filter(|c| !c.is_whitespace()).collect();
    let (pairs, rest) = compact.as_bytes().as_chunks::<2>();
    if !rest.is_empty() {
        return Err(format!("{text:?} is not an even number of hex digits"));
    }
    pairs
        .iter()
        .map(|pair| {
            let digits =
                str::from_utf8(pair).map_err(|error| error.to_string())?;
            u8::from_str_radix(digits, 16)
                .map_err(|error| format!("{text:?} is not hex: {error}"))
        })
        .collect()
}

/// Lowercase hex, no separators.
pub fn hex_of(raw: &[u8]) -> String {
    use std::fmt::Write as _;
    raw.iter().fold(String::new(), |mut out, byte| {
        let _ = write!(out, "{byte:02x}");
        out
    })
}

/// One keypair entry, checked: the private half must derive the public one.
pub fn fixture_key(name: &str, entry: &Value) -> Result<FixtureKey, String> {
    let public = to32(&hex_bytes(member_text(entry, "public")?)?)?;
    let private = to32(&hex_bytes(member_text(entry, "private")?)?)?;
    let derived = SessionKey::from_seed(private).public().0;
    if derived != public {
        return Err(format!("{name}: the private half is not its public half"));
    }
    Ok(FixtureKey { public, private })
}

/// Where the vectors live: `SELVAGE_VECTORS`, or the vendored copy beside this crate.
pub fn vectors_root() -> PathBuf {
    env::var_os("SELVAGE_VECTORS").map_or_else(
        || Path::new(env!("CARGO_MANIFEST_DIR")).join("../../vectors"),
        PathBuf::from,
    )
}
