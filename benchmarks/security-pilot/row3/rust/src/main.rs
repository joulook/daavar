//! Row 3 of the security pilot (AB-03, cross-client context injection): the A2A
//! specification program, the a2a-rs port in four request forms, the adversary and the monitor,
//! as one TraceForge benchmark binary (`traceforge::program`).
//!
//! ARGS: `<spec|fixed|toctou|race|nocheck>,<obs|rev>,<seq|conc>[,mon]`
//! - the spec side runs only `spec`; the impl side runs any (so the monitor runs on the spec too);
//! - `mon` turns the monitor's assertion on (monitor runs: `count impl --assertions-as-err`);
//!   exports leave it off.
//!
//! Visible: `server`. Model: fifo (the server is the only notifier, so per-sender FIFO gives the
//! monitor the server's order; adversary API, "A single notifier needs no clocks").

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
        let mon = named("monitor", move || env::monitor(args.mon));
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
