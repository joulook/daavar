//! P3 row AB-06 (A2ABreak #6, concurrent access TOCTOU on a pending input): the A2A specification
//! program, the a2a-rs port in three forms, the adversary and the monitor, as one TraceForge
//! benchmark binary (`traceforge::program`). Structure copied from pilot row 3
//! (`benchmarks/security-pilot/row3/rust/src/main.rs`, Daavar main 9af88e0).
//!
//! ARGS: `<spec|sdk|fixed|nocheck>,<seq|conc>[,mon|term]`
//! - the spec side runs only `spec`; the impl side runs any (so the monitor runs on the spec too);
//! - `mon` turns on P4, `term` the terminal-finality strengthening (monitor runs:
//!   `count impl --assertions-as-err`); exports leave both off.
//!
//! Visible: `server`. Model: fifo (the server is the only notifier).

mod env;
mod msgs;
mod port;
mod spec;

use std::process::ExitCode;
use std::sync::Arc;

use env::{named, parse, usage, Prog};

fn entry(a: &[String], spec_side: bool) -> traceforge::program::Entry {
    let args = parse(a);
    if spec_side && args.prog != Prog::Spec {
        usage("the spec side runs only `spec`".to_string());
    }
    Arc::new(move || {
        let mon = named("monitor", move || env::monitor(args));
        if args.prog == Prog::Spec {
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
