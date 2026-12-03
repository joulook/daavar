//! Twin fixture `assert-race` (see the benchmark's README): a failed
//! assertion in a process other than main, summarised with status `err` under `--assertions-as-err`. The Java twin is
//! `benchmarks/assert-race/java`. Model: p2p (fifo). `spec` and `impl` are the same program; the
//! fixture is meant for `export impl` / `count impl` / `online --out` with `--assertions-as-err`.
//!
//! ARGS (one word, default empty):
//! - `""` — roles `r`, `s1`, `s2`, all visible. `s1` sends `Msg{1}` to `r`, `s2` sends `Msg{2}` to `r`; `r` receives
//!   two messages and asserts, with the message `first message was not from s1`, that the first is `Msg{1}`; main
//!   spawns the three and joins them. Two executions: receive order 1,2 (all `done`) and 2,1 (`r` = `err`, its word
//!   `?Msg{2} ?Msg{1}`; `s1`, `s2` `done`). Assertion count 1.
//! - `invisible` — `r` is invisible and forwards the first message it received to the visible observer `o` before
//!   asserting; visible roles `o`, `s1`, `s2`. No `err` in any summary; assertion count 1.
//! - `main` — `r` receives two messages and sends the first to main; main asserts it is `Msg{1}`. The failure is in
//!   main, so both tools keep today's rule with or without the option (TraceForge `export` exit 2). Never compared
//!   across tools: the Java side hands the first message to main in memory, with no message-passing event, where this
//!   side sends it.
//!
//! The twin test compares the base and `invisible` variants' exports as decoded (statuses, words, counts) sets.
//!
//! Example: `<bin> export impl --assertions-as-err --out x.jsonl`.
use std::process::ExitCode;
use std::sync::Arc;
use traceforge::thread;

#[derive(Clone, PartialEq, Debug)]
pub enum M {
    Msg(u32),
}

const MESSAGE: &str = "first message was not from s1";

fn run(variant: &str) {
    let named = |n: &str| thread::Builder::new().name(n.to_string());
    let main_id = thread::current().id();
    let variant = variant.to_string();
    // The observer of the `invisible` variant: receives the forwarded first message.
    let observer = (variant == "invisible").then(|| {
        named("o")
            .spawn(|| {
                let _first: M = traceforge::recv_msg_block();
            })
            .unwrap()
    });
    let o_id = observer.as_ref().map(|h| h.thread().id());
    let v = variant.clone();
    let r = named("r")
        .spawn(move || {
            let first: M = traceforge::recv_msg_block();
            let _second: M = traceforge::recv_msg_block();
            match v.as_str() {
                "invisible" => {
                    traceforge::send_msg(o_id.expect("the observer exists"), first.clone());
                    traceforge::assert_msg(first == M::Msg(1), MESSAGE);
                }
                "main" => traceforge::send_msg(main_id, first),
                _ => traceforge::assert_msg(first == M::Msg(1), MESSAGE),
            }
        })
        .unwrap();
    let rt = r.thread().id();
    let s1 = named("s1").spawn(move || traceforge::send_msg(rt, M::Msg(1))).unwrap();
    let s2 = named("s2").spawn(move || traceforge::send_msg(rt, M::Msg(2))).unwrap();
    if variant == "main" {
        let first: M = traceforge::recv_msg_block();
        traceforge::assert_msg(first == M::Msg(1), MESSAGE);
    }
    s1.join().unwrap();
    s2.join().unwrap();
    // Under `--assertions-as-err` a thread stopped at its failed assertion is joined with `Err`,
    // as JMC's main awaits a stopped process.
    let _ = r.join();
    if let Some(o) = observer {
        o.join().unwrap();
    }
}

fn visible(args: &[String]) -> Vec<String> {
    let names: &[&str] = if args.first().map(String::as_str) == Some("invisible") {
        &["o", "s1", "s2"]
    } else {
        &["r", "s1", "s2"]
    };
    names.iter().map(|s| s.to_string()).collect()
}

fn main() -> ExitCode {
    let entry = |args: &[String]| -> traceforge::program::Entry {
        let variant = args.first().cloned().unwrap_or_default();
        Arc::new(move || run(&variant))
    };
    traceforge::program::main_with_model(
        traceforge::program::Program { visible: &visible, spec: &entry, imp: &entry },
        traceforge::ConsType::FIFO,
    )
}
