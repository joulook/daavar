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
//!
//! Forms `sdk-tmo-keep`, `sdk-tmo-drop` (and `-nd` variants), ours: `sdk` plus the start-wait
//! timeout proposed upstream (see `model.rs`); no Java twin. For these forms the property is read
//! only as "no terminal blocked execution": all slots may wait for a while with a cancel pending.
//! Forms `sdk-dlg-unb`, `sdk-dlg-bnd`, ours: `sdk` with the outbound call moved to a delegation
//! executor (unbounded, or `s` threads then a FIFO queue; see `model.rs`); no Java twin. `tally`
//! runs them too (they place no coverage goals: its goal columns stay 0).
//! Extra subcommand `tally -- <ARGS>` (ours, not the engine's): per-execution counts of their timeout events.

mod model;

use std::collections::BTreeMap;
use std::process::ExitCode;
use std::sync::{Arc, Mutex};

use model::{parse, usage, Form};
use traceforge::coverage::ExecutionObserver;
use traceforge::monitor_types::EndCondition;
use traceforge::{CoverageInfo, ExecutionId};

fn entry(a: &[String], spec_side: bool) -> traceforge::program::Entry {
    let args = parse(a);
    if spec_side && args.form != Form::Spec {
        usage("the spec side runs only `spec`".to_string());
    }
    Arc::new(move || model::program(args))
}

/// Per-execution tally of the start-wait timeout forms' coverage goals (`model::COV_*`), split by
/// how the execution ended.
#[derive(Default)]
struct Tally {
    complete: usize,
    blocked: usize,
    other: usize,
    /// Executions (complete or blocked) in which each goal was hit at least once.
    hit: BTreeMap<String, usize>,
    /// The same, blocked executions only.
    hit_blocked: BTreeMap<String, usize>,
    /// Complete executions whose number of client answers is not `c` (must stay 0).
    bad_answers: usize,
}

struct Obs {
    t: Arc<Mutex<Tally>>,
    c: u64,
    /// The goals are placed only in the start-wait timeout forms; other forms hit none.
    tmo: bool,
}

impl ExecutionObserver for Obs {
    fn after(&mut self, _eid: ExecutionId, end: &EndCondition, cov: CoverageInfo) {
        let mut t = self.t.lock().unwrap();
        let blocked = match end {
            EndCondition::AllThreadsCompleted => {
                t.complete += 1;
                if self.tmo && cov.covered(model::COV_CLIENT_ANSWER.to_string()) != self.c {
                    t.bad_answers += 1;
                }
                false
            }
            EndCondition::Deadlock => {
                t.blocked += 1;
                true
            }
            _ => {
                t.other += 1;
                false
            }
        };
        for g in [
            model::COV_CLIENT_ERR,
            model::COV_TIMED_OUT,
            model::COV_CANCEL_IGNORED,
            model::COV_ABANDONED_RAN,
            model::COV_DROPPED,
        ] {
            if cov.is_covered(g.to_string()) {
                *t.hit.entry(g.to_string()).or_default() += 1;
                if blocked {
                    *t.hit_blocked.entry(g.to_string()).or_default() += 1;
                }
            }
        }
    }
}

/// `tally [--threads <n>] -- <ARGS>`: Must at `count`'s settings (with `--threads` n > 1 the
/// partitioned Must, as `count --threads`; the observer is shared by the workers) (model fifo, seed 0, verbose 0,
/// keep going after an assertion), with an observer that counts, per execution, the coverage
/// goals of the start-wait timeout forms. Prints `execs=` / `blocked=` from the engine's own
/// statistics and the observer's counts (which must agree with them).
fn tally(a: &[String], threads: usize) -> ExitCode {
    let args = parse(a);
    let t = Arc::new(Mutex::new(Tally::default()));
    let config = traceforge::Config::builder()
        .with_cons_type(traceforge::ConsType::FIFO)
        .with_verbose(0)
        .with_seed(0)
        .with_keep_going_after_error(true)
        .with_callback(Box::new(Obs { t: t.clone(), c: args.c as u64, tmo: args.form.tmo() }))
        .with_partitioned_parallelization(threads > 1)
        .with_partitioned_num_threads(threads)
        .build();
    let stats = traceforge::verify(config, move || model::program(args));
    let t = t.lock().unwrap();
    println!("execs={} blocked={}", stats.execs, stats.block);
    println!("obs_complete={} obs_blocked={} obs_other={} bad_answers={}", t.complete, t.blocked, t.other, t.bad_answers);
    let keys = [
        model::COV_CLIENT_ERR,
        model::COV_TIMED_OUT,
        model::COV_CANCEL_IGNORED,
        model::COV_ABANDONED_RAN,
        model::COV_DROPPED,
    ];
    for k in keys {
        println!(
            "{k}={} {k}_in_blocked={}",
            t.hit.get(k).copied().unwrap_or(0),
            t.hit_blocked.get(k).copied().unwrap_or(0)
        );
    }
    let agree = t.complete == stats.execs && t.blocked == stats.block && t.other == 0 && t.bad_answers == 0;
    println!("consistent={agree}");
    if agree {
        ExitCode::SUCCESS
    } else {
        ExitCode::from(1)
    }
}

fn main() -> ExitCode {
    traceforge::conformance::register_value_hash::<model::Msg>();
    let argv: Vec<String> = std::env::args().collect();
    if argv.get(1).map(String::as_str) == Some("tally") {
        let mut rest: Vec<String> = argv[2..].iter().filter(|s| s.as_str() != "--").cloned().collect();
        let mut threads = 1;
        if rest.first().map(String::as_str) == Some("--threads") && rest.len() >= 2 {
            threads = rest[1].parse().unwrap_or_else(|_| usage("--threads <n>".to_string()));
            rest.drain(..2);
        }
        return tally(&rest, threads);
    }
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
