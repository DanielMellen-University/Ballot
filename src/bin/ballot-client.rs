//! Command-line client for a Ballot cluster.
//!
//! `put`, `get` and `del` go to the leader and follow it when it changes.
//! `local-get` reads one node's own state. A found value is printed on its
//! own; a missing key prints `(nil)` on standard error and exits with 3.
//! `shell` reads the same commands from standard input, one per line.

use std::io::{self, BufRead, IsTerminal, Write};
use std::process::ExitCode;
use std::time::{SystemTime, UNIX_EPOCH};

use ballot::log::ClientId;
use ballot::net::cli::{CLIENT_HELP, CLIENT_USAGE, ClientArgs, ClientCommand, parse_command};
use ballot::net::client::{ClientError, TcpClient};
use ballot::net::words::split_words;

const EXIT_MISSING: u8 = 3;
const EXIT_FAILED: u8 = 1;
const EXIT_USAGE: u8 = 2;

fn main() -> ExitCode {
    let raw: Vec<String> = std::env::args().skip(1).collect();
    let options = &raw[..raw.iter().position(|a| a == "--").unwrap_or(raw.len())];
    if options.iter().any(|a| a == "--help" || a == "-h") {
        println!("{CLIENT_HELP}");
        return ExitCode::SUCCESS;
    }
    if options.iter().any(|a| a == "--version" || a == "-V") {
        println!("ballot-client {}", env!("CARGO_PKG_VERSION"));
        return ExitCode::SUCCESS;
    }
    let args = match ClientArgs::parse(raw) {
        Ok(args) => args,
        Err(err) => {
            eprintln!("ballot-client: {err}");
            eprintln!("{CLIENT_USAGE}");
            return ExitCode::from(EXIT_USAGE);
        }
    };
    let id = args.client_id.unwrap_or_else(fresh_client_id);
    let mut client = TcpClient::new(id, args.nodes).with_deadline(args.deadline);
    if args.command == ClientCommand::Shell {
        return shell(&mut client);
    }
    ExitCode::from(execute(&mut client, &args.command))
}

/// Runs one command and prints its result. Returns the exit code.
fn execute(client: &mut TcpClient, command: &ClientCommand) -> u8 {
    let outcome = match command {
        ClientCommand::Put { key, value } => client
            .put(key.as_bytes(), value.as_bytes())
            .map(|_| Reply::Ok),
        ClientCommand::Get { key } => client.get(key.as_bytes()).map(Reply::Value),
        ClientCommand::Delete { key } => client.delete(key.as_bytes()).map(|_| Reply::Ok),
        ClientCommand::LocalGet { node, key } => {
            client.local_get(*node, key.as_bytes()).map(Reply::Value)
        }
        ClientCommand::Shell => {
            eprintln!("ballot-client: shell cannot be started from inside the shell");
            return EXIT_USAGE;
        }
    };
    match outcome {
        Ok(Reply::Ok) => {
            println!("OK");
            0
        }
        Ok(Reply::Value(Some(value))) => {
            let mut out = io::stdout().lock();
            let _ = out.write_all(&value);
            let _ = out.write_all(b"\n");
            0
        }
        Ok(Reply::Value(None)) => {
            eprintln!("(nil)");
            EXIT_MISSING
        }
        Err(err) => {
            report(&err);
            EXIT_FAILED
        }
    }
}

const SHELL_HELP: &str = "\
commands:
  put KEY VALUE      store VALUE under KEY
  get KEY            read KEY through the leader
  del KEY            remove KEY
  local-get NODE KEY read KEY from one node's own copy, which may lag
  help               show this list
  exit, quit         leave

Quote a key or value that has spaces: put greeting \"hello there\"";

/// Reads commands from standard input, one per line, until the end of input
/// or `exit`. A prompt is shown only when input is a terminal. A command
/// that fails is reported and the next line is read.
fn shell(client: &mut TcpClient) -> ExitCode {
    let interactive = io::stdin().is_terminal();
    let mut input = io::stdin().lock();
    let mut line = String::new();
    loop {
        if interactive {
            print!("ballot> ");
            let _ = io::stdout().flush();
        }
        line.clear();
        match input.read_line(&mut line) {
            Ok(0) => break,
            Ok(_) => {}
            Err(err) => {
                eprintln!("ballot-client: cannot read input: {err}");
                return ExitCode::from(EXIT_FAILED);
            }
        }
        let Some(words) = split_words(&line) else {
            eprintln!("ballot-client: a quote is not closed");
            continue;
        };
        match words.first().map(String::as_str) {
            None => continue,
            Some("#") => continue,
            Some("exit" | "quit") => break,
            Some("help") => {
                println!("{SHELL_HELP}");
                continue;
            }
            Some(_) => {}
        }
        if words[0].starts_with('#') {
            continue;
        }
        match parse_command(&words) {
            Ok(command) => {
                execute(client, &command);
            }
            Err(err) => eprintln!("ballot-client: {err}"),
        }
    }
    if interactive {
        println!();
    }
    ExitCode::SUCCESS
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
