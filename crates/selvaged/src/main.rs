use std::env;
use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::exit;
use std::time::Duration;

use selvage_protocol::SERVER_NAME;
use selvaged::{Server, ServerConfig, page};

const DEFAULT_ADDRESS: &str = "127.0.0.1:8080";
/// The usage line: the flags wrapped across lines, so `--help` and an unknown-argument
/// refusal stay readable as the surface grows.
const USAGE: &str = concat!(
    "usage: selvaged [--listen ADDR] [--room-grace-ms MS] [--serve-page DIR]\n",
    "                [--max-connections N] [--max-rooms N] [--max-peers-per-room N]\n",
    "                [--outbound-queue-bytes N] [--max-envelope-bytes N]\n",
    "                [--inbound-bytes-per-sec N] [--inbound-burst-bytes N]",
);

#[tokio::main]
async fn main() -> io::Result<()> {
    let action = match parse_args(env::args().skip(1)) {
        Ok(action) => action,
        Err(message) => {
            eprintln!("{message}");
            exit(2);
        }
    };
    match action {
        Action::Help => {
            println!("{}", help_text());
            return Ok(());
        }
        Action::Version => {
            println!("{SERVER_NAME}");
            return Ok(());
        }
        Action::Run(plan) => run(*plan).await,
    }
}

/// What the process was asked to do: where to listen, which page to serve if any, and
/// the server's own limits.
async fn run(mut plan: Run) -> io::Result<()> {
    if let Some(root) = &plan.page
        && !root.is_dir()
    {
        eprintln!(
            "--serve-page wants a directory: {} is not one (create it, or drop \
             the flag to serve /session and /meta alone)",
            root.display()
        );
        exit(2);
    }
    // The page handler keeps a served file inside the page root by asking an open
    // descriptor what it is, through `page::FD_DIR`. A platform without it would
    // answer every page request with a 404, so it is refused once, here, instead.
    if plan.page.is_some() && !Path::new(page::FD_DIR).exists() {
        eprintln!(
            "--serve-page cannot run here: it keeps a served file inside its \
             root through {}, which this platform does not have. Drop the flag \
             to serve /session and /meta alone",
            page::FD_DIR
        );
        exit(2);
    }
    plan.config.page_root = plan.page.clone();
    let server = match Server::bind(plan.addr, plan.config.clone()).await {
        Ok(server) => server,
        Err(error) if error.kind() == io::ErrorKind::AddrInUse => {
            eprintln!("{}", addr_in_use_hint(plan.addr));
            exit(1);
        }
        Err(error) => return Err(error),
    };
    for line in startup_lines(server.local_addr(), &plan.config) {
        println!("{line}");
    }
    server.run().await;
    Ok(())
}

/// A parsed command line that starts a server.
#[derive(Debug, PartialEq, Eq)]
struct Run {
    addr: SocketAddr,
    page: Option<PathBuf>,
    /// Every limit the server enforces, as the flags set it.
    config: ServerConfig,
}

#[derive(Debug, PartialEq, Eq)]
enum Action {
    /// Boxed: the config is the size of the enum, and the two other variants carry
    /// nothing.
    Run(Box<Run>),
    Help,
    Version,
}

/// Reads the command line into an `Action`: where to listen, which page to serve, and the
/// limits the server enforces, which default to the reference value. A vector that
/// depends on the grace period is replayed by a process that can set it.
fn parse_args(raw: impl IntoIterator<Item = String>) -> Result<Action, String> {
    let mut addr: SocketAddr = DEFAULT_ADDRESS
        .parse()
        .map_err(|e| format!("bad default address: {e}"))?;
    let mut config = ServerConfig::default();
    let mut page: Option<PathBuf> = None;
    let mut args = raw.into_iter();
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--help" | "-h" => return Ok(Action::Help),
            "--version" => return Ok(Action::Version),
            "--listen" => {
                let value = args
                    .next()
                    .ok_or("--listen wants an address, e.g. 127.0.0.1:8080")?;
                addr = address(&value)?;
            }
            "--room-grace-ms" => {
                let value = args.next().ok_or(
                    "--room-grace-ms wants a number of milliseconds, e.g. 30000",
                )?;
                config.room_grace = grace(&value)?;
            }
            "--serve-page" => {
                let value = args
                    .next()
                    .ok_or("--serve-page wants a directory, e.g. /page")?;
                page = Some(PathBuf::from(value));
            }
            // The capacity flags, each defaulting to the reference value.
            "--max-connections" => {
                config.max_connections = limit(&mut args, "--max-connections")?;
            }
            "--max-rooms" => {
                config.max_rooms = limit(&mut args, "--max-rooms")?;
            }
            "--max-peers-per-room" => {
                let flag = "--max-peers-per-room";
                config.max_peers_per_room = limit(&mut args, flag)?;
            }
            "--outbound-queue-bytes" => {
                let flag = "--outbound-queue-bytes";
                config.max_queue_bytes = limit(&mut args, flag)?;
            }
            "--max-envelope-bytes" => {
                let flag = "--max-envelope-bytes";
                config.max_envelope_bytes = limit(&mut args, flag)?;
            }
            "--inbound-bytes-per-sec" => {
                let flag = "--inbound-bytes-per-sec";
                config.inbound_bytes_per_sec = byte_rate(&mut args, flag)?;
            }
            "--inbound-burst-bytes" => {
                let flag = "--inbound-burst-bytes";
                config.inbound_burst_bytes = byte_rate(&mut args, flag)?;
            }
            _ => return Err(format!("unknown argument: {arg}\n{USAGE}")),
        }
    }
    // The outbound queue has to hold one whole frame, and the largest frame this
    // configuration can be asked to carry is a relayed payload. A queue below that does
    // not bound memory, it breaks sessions: a handshake frame nobody can queue seats
    // nobody. What a frame costs is its wire bytes.
    let smallest = config.smallest_queue_bytes();
    if config.max_queue_bytes < smallest {
        return Err(format!(
            "--outbound-queue-bytes {} is below the {smallest} bytes this configuration \
             needs: the queue has to hold one whole frame, a relayed payload, counted in \
             the bytes the frame wires to. Raise --outbound-queue-bytes",
            config.max_queue_bytes
        ));
    }
    Ok(Action::Run(Box::new(Run { addr, page, config })))
}

/// Reads one numeric flag's value, refusing a missing or non-numeric one by naming the
/// flag and the value it defaults to.
fn limit(
    args: &mut impl Iterator<Item = String>,
    flag: &str,
) -> Result<usize, String> {
    let (value, example) = demanded(args, flag)?;
    value
        .parse()
        .map_err(|_| format!("{flag} wants a whole number, e.g. {example}"))
}

/// [`limit`] for a rate or a byte count, refused in the unit a reader sizes with.
fn byte_rate(
    args: &mut impl Iterator<Item = String>,
    flag: &str,
) -> Result<usize, String> {
    let (value, example) = demanded(args, flag)?;
    value.parse().map_err(|_| {
        format!("{flag} wants a whole number of bytes, e.g. {example}")
    })
}

/// The value a flag was given, and the value it defaults to, so that a refusal can show
/// both. The default is looked up from the flag's own name, which is the one place the
/// two could drift apart.
fn demanded(
    args: &mut impl Iterator<Item = String>,
    flag: &str,
) -> Result<(String, String), String> {
    let default = default_for(flag);
    let value = args
        .next()
        .ok_or_else(|| format!("{flag} wants a value, e.g. {default}"))?;
    Ok((value, default))
}

/// What `flag` defaults to.
fn default_for(flag: &str) -> String {
    let default = ServerConfig::default();
    match flag {
        "--max-connections" => default.max_connections.to_string(),
        "--max-rooms" => default.max_rooms.to_string(),
        "--max-peers-per-room" => default.max_peers_per_room.to_string(),
        "--outbound-queue-bytes" => default.max_queue_bytes.to_string(),
        "--max-envelope-bytes" => default.max_envelope_bytes.to_string(),
        "--inbound-bytes-per-sec" => default.inbound_bytes_per_sec.to_string(),
        "--inbound-burst-bytes" => default.inbound_burst_bytes.to_string(),
        _ => String::new(),
    }
}

fn help_text() -> String {
    let default = ServerConfig::default();
    let mut lines = vec![
        USAGE.to_string(),
        String::new(),
        "A memory-only room server. It mints nothing to share on its own: connect a \
         client, and the client's output carries the invite link."
            .to_string(),
        String::new(),
    ];
    let mut flags = endpoint_help(&default);
    flags.extend(capacity_help(&default));
    flags.extend(abuse_help(&default));
    flags.push(("--help, -h", "print this help".to_string()));
    flags.push((
        "--version",
        format!("print the server version ({SERVER_NAME})"),
    ));
    let width = flags
        .iter()
        .map(|(name, _)| name.len())
        .max()
        .unwrap_or_default()
        .saturating_add(2);
    for (name, description) in flags {
        lines.push(format!("  {name:width$}{description}"));
    }
    lines.join("\n")
}

/// The flags that say where the server listens and what it serves.
fn endpoint_help(default: &ServerConfig) -> Vec<(&'static str, String)> {
    vec![
        (
            "--listen ADDR",
            format!("address to bind (default {DEFAULT_ADDRESS})"),
        ),
        (
            "--room-grace-ms MS",
            format!(
                "how long a room survives its last connection ending, in milliseconds \
                 (default {}s)",
                default.room_grace.as_secs()
            ),
        ),
        (
            "--serve-page DIR",
            "serve the browser page from DIR, on the same origin as /session and /meta"
                .to_string(),
        ),
    ]
}

/// The flags that size what one server holds. Each is a bound on this process's own
/// memory, which only this process can enforce, and each defaults to the reference
/// value.
fn capacity_help(default: &ServerConfig) -> Vec<(&'static str, String)> {
    vec![
        (
            "--max-connections N",
            format!(
                "connections held at once, counted past the request head (default {})",
                default.max_connections
            ),
        ),
        (
            "--max-rooms N",
            format!(
                "rooms held at once; past it a room is not minted (default {})",
                default.max_rooms
            ),
        ),
        (
            "--max-peers-per-room N",
            format!(
                "peers one room seats at once (default {})",
                default.max_peers_per_room
            ),
        ),
        (
            "--outbound-queue-bytes N",
            format!(
                "payload bytes queued but unwritten for one connection; past it the \
                 peer is dropped as one that stopped reading (default {})",
                mib_label(default.max_queue_bytes)
            ),
        ),
    ]
}

/// The flags that bound what one connection may send.
fn abuse_help(default: &ServerConfig) -> Vec<(&'static str, String)> {
    vec![
        (
            "--max-envelope-bytes N",
            format!(
                "largest inbound text envelope, judged before the JSON parse \
                 (default {})",
                mib_label(default.max_envelope_bytes)
            ),
        ),
        (
            "--inbound-bytes-per-sec N",
            format!(
                "bytes one connection may send a second, refilled continuously \
                 (default {}/s)",
                mib_label(default.inbound_bytes_per_sec)
            ),
        ),
        (
            "--inbound-burst-bytes N",
            format!(
                "how much of that rate one connection may spend at once (default {})",
                mib_label(default.inbound_burst_bytes)
            ),
        ),
    ]
}

/// A byte count in the largest whole unit that does not lie about it: a limit of
/// 1,000,000 bytes is not "0 MiB".
fn mib_label(bytes: usize) -> String {
    const MIB: usize = 1024 * 1024;
    match bytes.checked_div(MIB) {
        Some(whole) if whole.saturating_mul(MIB) == bytes => {
            format!("{whole} MiB")
        }
        _ => format!("{bytes} bytes"),
    }
}

fn address(value: &str) -> Result<SocketAddr, String> {
    value.parse().map_err(|_| {
        "--listen wants an IP address and port, e.g. 127.0.0.1:8080 (a hostname \
         is not an address)"
            .to_string()
    })
}

fn grace(value: &str) -> Result<Duration, String> {
    let ms: u64 = value.parse().map_err(|_| {
        "--room-grace-ms wants a number of milliseconds, e.g. 30000".to_string()
    })?;
    Ok(Duration::from_millis(ms))
}

/// A plain-language refusal when the bind address is taken, with the next step.
fn addr_in_use_hint(addr: SocketAddr) -> String {
    format!(
        "address {addr} is already in use — stop the process holding it, or bind \
        somewhere else with `--listen {}` (the server prints the port it got)",
        SocketAddr::new(addr.ip(), 0)
    )
}

/// The startup lines: what is listening, the limits this process enforces, how long
/// rooms outlive their host, and what the host does next. The invite itself is minted
/// host-side by the client library, so this points at it rather than printing one.
///
/// The limits are printed rather than left to `--help`: a deployment reads its own
/// container's log, and a limit that is not what its operator thought it was is exactly
/// the mistake this line exists to make visible.
fn startup_lines(local: SocketAddr, config: &ServerConfig) -> Vec<String> {
    let mut lines = vec![
        format!(
            "selvaged listening on ws://{local}/session (meta at http://{local}/meta)"
        ),
        format!(
            "limits: {} connections, {} rooms, {} peers per room, {} outbound per \
             connection, {} inbound text envelope, {}/s inbound with a {} burst",
            config.max_connections,
            config.max_rooms,
            config.max_peers_per_room,
            mib_label(config.max_queue_bytes),
            mib_label(config.max_envelope_bytes),
            mib_label(config.inbound_bytes_per_sec),
            mib_label(config.inbound_burst_bytes),
        ),
    ];
    if let Some(root) = &config.page_root {
        lines.push(format!(
            "serving the page from {} at http://{local}/",
            root.display()
        ));
    }
    if local.ip().is_loopback() {
        lines.push(format!(
            "note: {local} is loopback-only, so friends cannot reach it — bind \
            `--listen 0.0.0.0:PORT` and hand them a URL that reaches your machine \
            (a tunnel works for a first test)"
        ));
    }
    if local.ip().is_unspecified() {
        lines.push(format!(
            "note: {local} listens on every interface — replace the wildcard with \
            a hostname or address your friends can reach (a tunnel URL works for \
            a first test)"
        ));
    }
    lines.push(format!(
        "rooms live {}s after their last connection ends — rejoin with the same invite \
        link within the window to keep the room",
        config.room_grace.as_secs_f64()
    ));
    lines.push(
        "connect a client to mint a room; the client prints the invite link to share. \
        Keep this process running — Ctrl-C ends all rooms."
            .to_string(),
    );
    lines
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(items: &[&str]) -> Result<Action, String> {
        parse_args(items.iter().map(ToString::to_string))
    }

    /// A parsed run of `flags` on top of the defaults.
    fn plan(flags: &[&str]) -> Run {
        match args(flags).expect("the flags parse") {
            Action::Run(plan) => *plan,
            other @ (Action::Help | Action::Version) => {
                panic!("a run was expected, got {other:?}")
            }
        }
    }

    /// The default plan, which is what no flags at all must produce.
    fn defaults() -> Run {
        plan(&[])
    }

    #[test]
    fn defaults_bind_loopback_with_the_reference_grace() {
        let plan = defaults();
        assert_eq!(
            plan.addr,
            DEFAULT_ADDRESS.parse().expect("the default binds")
        );
        assert_eq!(plan.page, None);
        assert_eq!(plan.config, ServerConfig::default());
    }

    #[test]
    fn flags_set_the_bind_address_and_the_grace() {
        let plan =
            plan(&["--listen", "0.0.0.0:9000", "--room-grace-ms", "5000"]);
        assert_eq!(
            plan.addr,
            "0.0.0.0:9000".parse().expect("the test address parses")
        );
        assert_eq!(plan.config.room_grace, Duration::from_secs(5));
        assert_eq!(plan.page, None);
    }

    /// Every capacity flag reaches the field it names, and nothing else moves: a
    /// deployment that sizes its box passes these instead of rebuilding the server.
    #[test]
    fn the_capacity_flags_set_their_own_limits() {
        let plan = plan(&[
            "--max-connections",
            "8",
            "--max-rooms",
            "7",
            "--max-peers-per-room",
            "6",
            "--outbound-queue-bytes",
            "16777216",
        ]);
        assert_eq!(plan.config.max_connections, 8);
        assert_eq!(plan.config.max_rooms, 7);
        assert_eq!(plan.config.max_peers_per_room, 6);
        assert_eq!(plan.config.max_queue_bytes, 16 * 1024 * 1024);
        let untouched = ServerConfig {
            max_connections: 8,
            max_rooms: 7,
            max_peers_per_room: 6,
            max_queue_bytes: 16 * 1024 * 1024,
            ..ServerConfig::default()
        };
        assert_eq!(plan.config, untouched);
    }

    /// The two bounds on what one connection may send are flags too, and they land in
    /// the fields the server reads them from.
    #[test]
    fn the_abuse_flags_set_their_own_limits() {
        let plan = plan(&[
            "--max-envelope-bytes",
            "262144",
            "--inbound-bytes-per-sec",
            "1048576",
            "--inbound-burst-bytes",
            "2097152",
        ]);
        assert_eq!(plan.config.max_envelope_bytes, 256 * 1024);
        assert_eq!(plan.config.inbound_bytes_per_sec, 1024 * 1024);
        assert_eq!(plan.config.inbound_burst_bytes, 2 * 1024 * 1024);
    }

    /// A limit that is not a whole number names its flag.
    #[test]
    fn a_limit_that_is_not_a_number_names_its_flag() {
        for flag in [
            "--max-connections",
            "--max-rooms",
            "--max-peers-per-room",
            "--outbound-queue-bytes",
            "--max-envelope-bytes",
            "--inbound-bytes-per-sec",
            "--inbound-burst-bytes",
        ] {
            let missing = args(&[flag]).expect_err("a bare limit fails");
            assert!(missing.contains(flag), "{flag} names itself: {missing}");
            let words =
                args(&[flag, "lots"]).expect_err("words are not limits");
            assert!(words.contains(flag), "{flag} names itself: {words}");
        }
    }

    #[test]
    fn serve_page_takes_a_directory() {
        assert_eq!(
            plan(&["--serve-page", "/page"]).page,
            Some(PathBuf::from("/page"))
        );
    }

    /// An outbound queue below what one frame needs is refused at the command line, with
    /// the flag named: the failure it would otherwise cause is a handshake that seats
    /// nobody.
    #[test]
    fn a_queue_that_cannot_hold_a_frame_is_refused() {
        // The 8 MiB frame bound `PROTOCOL.md` §2.1 states, which the floor counts.
        const FRAME_BOUND: usize = 8 * 1024 * 1024;
        let smallest = ServerConfig::default().smallest_queue_bytes();
        assert!(
            smallest > FRAME_BOUND,
            "the floor is the frame bound plus the envelope headroom: {smallest}"
        );
        let refused = args(&[
            "--outbound-queue-bytes",
            &smallest.saturating_sub(1).to_string(),
        ])
        .expect_err("a queue below one frame is refused");
        assert!(refused.contains("--outbound-queue-bytes"), "{refused}");
        assert!(refused.contains(&smallest.to_string()), "{refused}");
        let accepted = plan(&["--outbound-queue-bytes", &smallest.to_string()]);
        assert_eq!(accepted.config.max_queue_bytes, smallest);
    }
}
