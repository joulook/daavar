//! P3 row AB-06 (A2ABreak #6, concurrent access TOCTOU on a pending input): the A2A specification
//! program, the a2a-rs port in five forms, the adversary and the monitor, as one TraceForge
//! benchmark binary (`traceforge::program`). Structure copied from pilot row 3
//! (`benchmarks/security-pilot/row3/rust/src/main.rs`, Daavar main 9af88e0).
//!
//! ARGS: `<spec|specfix|specfix-rcv|sdk|fixed|nocheck|wait|bounded>,<seq|conc>[,mon|term]`
//! (`wait`, `bounded`: the reply wait of a2aproject/a2a-rs#620, port.rs "The reply wait")
//! - the spec side runs only `spec`, `specfix` (the specification with the single-answer rule added)
//!   and `specfix-rcv` (the same with the read of the task at the receipt of each message);
//!   the impl side runs any (so the monitor runs on the specification programs too);
//! - `mon` turns on P4, `term` the terminal-finality strengthening (monitor runs:
//!   `count impl --assertions-as-err`); exports leave both off.
//!
//! Visible: `server`. Model: fifo (one notifier: the server, or in `wait` and `bounded` its invisible
//! `driver`).

mod env;
mod msgs;
mod port;
mod spec;

use std::process::ExitCode;
use std::sync::Arc;

use env::{named, parse, usage, Prog};

fn entry(a: &[String], spec_side: bool) -> traceforge::program::Entry {
    let args = parse(a);
    let is_spec = matches!(args.prog, Prog::Spec | Prog::SpecFix | Prog::SpecFixRcv);
    if spec_side && !is_spec {
        usage("the spec side runs only `spec`, `specfix` and `specfix-rcv`".to_string());
    }
    Arc::new(move || {
        let mon = named("monitor", move || env::monitor(args));
        if is_spec {
            named("server", move || spec::server(args, mon));
        } else {
            named("server", move || port::server(args, mon));
        }
    })
}

fn main() -> ExitCode {
    traceforge::conformance::register_value_hash::<msgs::Msg>();
    traceforge::program::main_with_model(
        traceforge::program::Program {
            visible: &|a| {
                let _ = parse(a);
                vec!["server".to_string()]
            },
            spec: &|a| entry(a, true),
            imp: &|a| entry(a, false),
        },
        traceforge::ConsType::FIFO,
    )
}
