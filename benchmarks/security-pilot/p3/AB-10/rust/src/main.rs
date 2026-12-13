//! AB-10 (A2ABreak #10, circular delegation deadlock): two agents A and B, each an A2A
//! server with an executor and a client of the other; c delegation chains of length L; the
//! specification program, the a2a-rs port, and the Rust twin of the a2a-java port (whose JMC
//! program is `java/bench/secp3/ab10/Ab10.java`, event for event the same), as one TraceForge
//! benchmark binary (`traceforge::program`). Binary shape (entry, `named`, `parse`/`usage`,
//! `main_with_model`) copied from `benchmarks/security-pilot/p3/AB-06/rust/src/main.rs`,
//! Daavar main e1c755e); the processes and messages are this row's.
//!
//! ARGS: `<form>,s<k>,c<n>,L<l>,<seq|conc>`
//! - form (`spec`, `visited`, `depth`, `visited-exec` are ours): `spec` (our permitted realization of
//!   A2A v1.0.0 with no executor bound, not a normative capacity requirement; spec side), `rs` (a2a-rs 7b6de5d: one spawned
//!   execution per request, no bound), `sdk` (a2a-java 369ee867: pool of k slots, FIFO queue),
//!   `visited` / `depth` (the paper's mitigation checked at admission, before a slot is taken),
//!   `visited-exec` (the visited-set check inside the agent, on a slot);
//! - `s<k>`: slots per agent (ignored by `spec` and `rs`, which never queue);
//! - `c<n>`: chains; chain i (1-based) starts at A when i is odd, at B when i is even;
//! - `L<l>`: agents per chain (2: X -> Y, the crossing depth-1 chains of M10; 3: X -> Y -> X, the
//!   paper's own cycle); 1 <= l <= 3;
//! - `seq`: client i+1 sends only after client i has its answer (serial); `conc`: all at once.
//!
//! Property (ours): no reachable state in which every executor slot waits on
//! another; read as: no blocked execution (every process of the model is a protocol role).
//! Visible: the clients `c1..cn`. Model: fifo.

mod model;

use std::process::ExitCode;
use std::sync::Arc;

use model::{parse, usage, Form};

fn entry(a: &[String], spec_side: bool) -> traceforge::program::Entry {
    let args = parse(a);
    if spec_side && args.form != Form::Spec {
        usage("the spec side runs only `spec`".to_string());
    }
    Arc::new(move || model::program(args))
}

fn main() -> ExitCode {
    traceforge::conformance::register_value_hash::<model::Msg>();
    traceforge::program::main_with_model(
        traceforge::program::Program {
            visible: &|a| {
                let args = parse(a);
                (1..=args.c).map(|i| format!("c{i}")).collect()
            },
            spec: &|a| entry(a, true),
            imp: &|a| entry(a, false),
        },
        traceforge::ConsType::FIFO,
    )
}
