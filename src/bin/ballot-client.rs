//! Command-line client for a Ballot cluster.
//!
//! `put`, `get` and `del` go to the leader and follow it when it changes.
//! `local-get` reads one node's own state. A found value is printed on its
//! own; a missing key prints `(nil)` on standard error and exits with 3.

use std::io::{self, Write};
use std::process::ExitCode;
use std::time::{SystemTime, UNIX_EPOCH};

use ballot::log::ClientId;
use ballot::net::cli::{CLIENT_HELP, CLIENT_USAGE, ClientArgs, ClientCommand};
use ballot::net::client::{ClientError, TcpClient};

const EXIT_MISSING: u8 = 3;

fn main() -> ExitCode {
    let raw: Vec<String> = std::env::args().skip(1).collect();
    if raw.iter().any(|a| a == "--help" || a == "-h") {
        println!("{CLIENT_HELP}");
        return ExitCode::SUCCESS;
    }
    if raw.iter().any(|a| a == "--version" || a == "-V") {
        println!("ballot-client {}", env!("CARGO_PKG_VERSION"));
        return ExitCode::SUCCESS;
    }
    let args = match ClientArgs::parse(raw) {
        Ok(args) => args,
        Err(err) => {
            eprintln!("ballot-client: {err}");
            eprintln!("{CLIENT_USAGE}");
            return ExitCode::from(2);
        }
    };
    let id = args.client_id.unwrap_or_else(fresh_client_id);
    let mut client = TcpClient::new(id, args.nodes).with_deadline(args.deadline);
    let outcome = match &args.command {
        ClientCommand::Put { key, value } => client
            .put(key.as_bytes(), value.as_bytes())
            .map(|_| Reply::Ok),
        ClientCommand::Get { key } => client.get(key.as_bytes()).map(Reply::Value),
        ClientCommand::Delete { key } => client.delete(key.as_bytes()).map(|_| Reply::Ok),
        ClientCommand::LocalGet { node, key } => {
            client.local_get(*node, key.as_bytes()).map(Reply::Value)
        }
    };
    match outcome {
        Ok(Reply::Ok) => {
            println!("OK");
            ExitCode::SUCCESS
        }
        Ok(Reply::Value(Some(value))) => {
            let mut out = io::stdout().lock();
            let _ = out.write_all(&value);
            let _ = out.write_all(b"\n");
            ExitCode::SUCCESS
        }
        Ok(Reply::Value(None)) => {
            eprintln!("(nil)");
            ExitCode::from(EXIT_MISSING)
        }
        Err(err) => {
            report(&err);
            ExitCode::FAILURE
        }
    }
}

enum Reply {
    Ok,
    Value(Option<Vec<u8>>),
}

fn report(err: &ClientError) {
    eprintln!("ballot-client: {err}");
}

/// A client id that differs between runs, so two runs never share a
/// request history.
fn fresh_client_id() -> ClientId {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos() as u64);
    ClientId::new(nanos ^ (u64::from(std::process::id()) << 40))
}
