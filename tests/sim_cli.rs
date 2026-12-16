//! `ballot-sim` from the command line: the story it prints, that a seed
//! replays it, and its usage errors.

use std::process::{Command, Output};

const SIM: &str = env!("CARGO_BIN_EXE_ballot-sim");

fn sim(args: &[&str]) -> Output {
    Command::new(SIM)
        .args(args)
        .output()
        .expect("run ballot-sim")
}

fn code(out: &Output) -> i32 {
    out.status.code().expect("exited")
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

#[test]
fn the_default_run_tells_the_whole_story_and_ends_in_agreement() {
    let out = sim(&[]);
    assert_eq!(code(&out), 0, "{}", text(&out.stderr));
    let story = text(&out.stdout);
    assert!(story.starts_with("ballot simulation: 3 nodes, seed 1, reliable network\n"));
    for part in [
        "== elect a leader",
        "became leader of term 1",
        "put greeting hello",
        "get greeting = hello",
        "get missing = (nil)",
        "== crash the leader",
        "== restart",
        "== cut one follower off from the rest",
        "== heal the split",
        "del color (removed blue)",
        "all 3 nodes agree on 4 keys: after-crash=still here count=3 during-split=written greeting=hello",
    ] {
        assert!(story.contains(part), "missing {part:?} in\n{story}");
    }
    assert!(story.trim_end().ends_with("client requests"));
}

#[test]
fn the_same_seed_prints_the_same_story_and_other_seeds_differ() {
    let a = text(&sim(&["--seed", "42", "--lossy"]).stdout);
    let b = text(&sim(&["--seed", "42", "--lossy"]).stdout);
    assert_eq!(a, b);
    let others: Vec<String> = (0..6)
        .map(|s| text(&sim(&["--seed", &s.to_string(), "--lossy"]).stdout))
        .collect();
    assert!(others.iter().any(|s| *s != others[0]));
}

#[test]
fn options_change_the_run() {
    let five = text(&sim(&["--nodes", "5"]).stdout);
    assert!(five.starts_with("ballot simulation: 5 nodes, seed 1,"));
    assert!(five.contains("all 5 nodes agree"));

    let lossy = text(&sim(&["--lossy"]).stdout);
    assert!(lossy.starts_with("ballot simulation: 3 nodes, seed 1, lossy network"));

    let plain = text(&sim(&["--no-crash", "--no-partition"]).stdout);
    assert!(!plain.contains("crash"));
    assert!(!plain.contains("split"));
    assert!(plain.contains("all 3 nodes agree on 2 keys"));
}

#[test]
fn help_and_version_succeed() {
    let out = sim(&["--help"]);
    assert_eq!(code(&out), 0);
    assert!(text(&out.stdout).contains("--lossy"));
    let out = sim(&["-V"]);
    assert_eq!(code(&out), 0);
    assert_eq!(
        text(&out.stdout),
        format!("ballot-sim {}\n", env!("CARGO_PKG_VERSION"))
    );
}

#[test]
fn bad_options_exit_with_2() {
    for args in [
        vec!["--nodes", "2"],
        vec!["--nodes", "10"],
        vec!["--nodes", "x"],
        vec!["--nodes"],
        vec!["--seed", "-1"],
        vec!["--bogus"],
    ] {
        let out = sim(&args);
        assert_eq!(code(&out), 2, "{args:?}");
        assert!(text(&out.stderr).starts_with("ballot-sim: "), "{args:?}");
        assert!(out.stdout.is_empty(), "{args:?}");
    }
}

#[test]
fn the_readme_shows_the_output_of_the_default_run() {
    let readme = include_str!("../README.md");
    let start = readme
        .find("ballot simulation: 3 nodes, seed 1, reliable network\n")
        .expect("README shows a simulation transcript");
    let end = start + readme[start..].find("\n```").expect("end of the block");
    let shown = &readme[start..end + 1];
    let out = sim(&[]);
    assert_eq!(shown, text(&out.stdout));
}

#[test]
fn the_readme_covers_what_a_new_reader_needs() {
    let readme = include_str!("../README.md");
    for heading in [
        "## Features",
        "## Build and test",
        "## Run the simulation",
        "## Run three nodes on one machine",
        "## Two-machine demo",
        "## Bedrock storage",
        "## Chaos tests",
        "## Known limits",
    ] {
        assert!(readme.contains(heading), "README lacks {heading}");
    }
    assert!(readme.contains("docs/two-machine-demo.md"));
    assert!(readme.contains("cargo run --release --bin ballot-sim"));
    assert!(readme.contains("the demo passed on two virtual machines"));
    assert!(!readme.contains("not yet been run live across two separate machines"));
    assert!(!readme.contains('\u{2014}'), "README has an em dash");
}
