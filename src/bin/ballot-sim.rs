//! Runs a scripted Ballot cluster on the simulated network and prints what
//! happened: an election, writes and reads, a leader crash and restart, and
//! a network split that heals. The same options always print the same story.

use std::process::ExitCode;

use ballot::scenario::{SimOptions, simulate};

const HELP: &str = "\
ballot-sim: run a Ballot cluster on the simulated network

usage:
  ballot-sim [OPTIONS]

options:
  --nodes N           nodes in the cluster, 3 to 9 (default 3)
  --seed N            seed for elections and the network (default 1)
  --lossy             drop, delay, duplicate and reorder some messages
  --no-crash          skip crashing and restarting the leader
  --no-partition      skip the network split
  -h, --help          print this help
  -V, --version       print the version

exit codes:
  0  the run finished and all nodes agree
  1  the cluster did not elect a leader or answer in time, or nodes disagree
  2  the command line is wrong";

fn main() -> ExitCode {
    let mut opts = SimOptions::default();
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        let mut number = |name: &str| -> Result<u64, String> {
            let text = args.next().ok_or_else(|| format!("{name} needs a value"))?;
            text.parse()
                .map_err(|_| format!("{name} needs a number, got {text:?}"))
        };
        let result: Result<(), String> = match arg.as_str() {
            "-h" | "--help" => {
                println!("{HELP}");
                return ExitCode::SUCCESS;
            }
            "-V" | "--version" => {
                println!("ballot-sim {}", env!("CARGO_PKG_VERSION"));
                return ExitCode::SUCCESS;
            }
            "--nodes" => number("--nodes").and_then(|n| {
                if (3..=9).contains(&n) {
                    opts.nodes = n as usize;
                    Ok(())
                } else {
                    Err(format!("--nodes is 3 to 9, got {n}"))
                }
            }),
            "--seed" => number("--seed").map(|n| opts.seed = n),
            "--lossy" => {
                opts.lossy = true;
                Ok(())
            }
            "--no-crash" => {
                opts.crash_leader = false;
                Ok(())
            }
            "--no-partition" => {
                opts.partition = false;
                Ok(())
            }
            other => Err(format!("unknown argument {other:?}")),
        };
        if let Err(err) = result {
            return usage_error(&err);
        }
    }
    match simulate(&opts) {
        Ok(text) => {
            print!("{text}");
            ExitCode::SUCCESS
        }
        Err(err) => {
            eprintln!("ballot-sim: {err}");
            ExitCode::FAILURE
        }
    }
}

fn usage_error(err: &str) -> ExitCode {
    eprintln!("ballot-sim: {err}");
    eprintln!("usage: ballot-sim [--nodes N] [--seed N] [--lossy] [--no-crash] [--no-partition]");
    eprintln!("try 'ballot-sim --help'");
    ExitCode::from(2)
}
