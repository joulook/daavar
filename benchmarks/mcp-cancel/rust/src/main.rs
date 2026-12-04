//! MCP cancel benchmark: two tool calls over stdio, a cancel of the first racing its completion,
//! as Must programs run by TraceForge's shared main (`traceforge::program`).
//!
//! * spec: the specification program, from the MCP specification at
//!   modelcontextprotocol/modelcontextprotocol d4b317231161ee96d3eefb2448bda4230c76f4c6, revision
//!   2026-07-28 (`spec.rs`);
//! * spec-nom10: the specification program with its flush restriction SD-M10 lifted (`spec.rs`
//!   header), spec side only; the reference for the thread-level models;
//! * impl: the rmcp server core (modelcontextprotocol/rust-sdk 165f8fd5), rewritten (`imp.rs`);
//! * implf: the same core with the fix that stops progress for a request once its cancellation is
//!   read (modelcontextprotocol/rust-sdk 7d6c30ed), rewritten (`imp_fixed.rs`);
//! * implt, impltf: the cores of impl and implf with their tasks and shared objects as Must
//!   processes (`imp_threaded.rs`, `imp_threaded_fixed.rs`); same client and handler behaviour,
//!   copied there;
//! * impltp, impltfp: implt and impltf with object processes on `traceforge::sync`
//!   (`imp_threaded_pred.rs`, `imp_threaded_fixed_pred.rs`; fix/PREDICATED-NOTE.md);
//! * mutant<n> (n = 1..3): a deliberately wrong variant of the specification program, run on the
//!   impl side, to check that the specification rejects it.
//!
//! All run the same client and handlers (`env.rs`) and the same messages (`msgs.rs`).
//!
//! ARGS: `<spec|spec-nom10|impl|implf|implf0|implt|impltf|impltp|impltfp|mutant1|mutant2|mutant3>[,<h1><h2>[,<reading>]]` (one comma-separated argument);
//! `<reading>` is the specification's reading of the cancellation rule, `s0` (strict, the default),
//! `s1`, `s2` or `s3` (see spec.rs); a fourth field `c2` lets the client also cancel request 2, or `ru`
//! selects the token-reuse client (`env::client_reuse`; `spec`, `implf`, `implf0` only). `<h1>`
//! is handler1's branch, `a`, `b`, `c` or `x` (any of the three); `<h2>` is handler2's, `a`, `b` or
//! `x` (either). The default is `xx`: every branch nondeterministic. The first field names the side
//! the arguments are meant for, except `mutant<n>`, which selects the impl-side program.
//!
//! Bad arguments print the reason and a `usage:` line on stderr and exit 2 (no panic).
//!
//! Visible threads: `client`, `server`. Model: fifo. Example: `<bin> count spec --model fifo -- spec,xx`.

mod env;
mod imp;
mod imp_fixed;
mod imp_threaded;
mod imp_threaded_fixed;
mod imp_threaded_fixed_pred;
mod imp_threaded_pred;
mod msgs;
mod spec;

use std::process::ExitCode;

use msgs::{Args, Branch};

const PROGRAM: &str = "mcp-cancel";
const USAGE: &str =
    "`<spec|spec-nom10|impl|implf|implf0|implt|impltf|impltp|impltfp|mutant1|mutant2|mutant3>[,<a|b|c|x><a|b|x>[,s0|s1|s2|s3[,c2|ru]]]`";

/// Reports a bad argument: the reason and the usage line on stderr, exit 2 (the usage convention:
/// a program never panics on its arguments).
fn usage(why: String) -> ! {
    eprintln!("{PROGRAM}: {why}\nusage: <bin> count|export|online spec|impl [options] -- {USAGE}");
    std::process::exit(2)
}

/// Which implementation program the impl side runs.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Imp {
    /// `impl` (`imp.rs`), and `spec`, `mutant<n>` (which do not use it).
    Plain,
    /// `implf` (`imp_fixed.rs`, per-request gates: rust-sdk 7c70f43).
    Fixed,
    /// `implf0` (`imp_fixed.rs`, per-token gates: rust-sdk a1f35db, before the PR #1549 review).
    FixedPerToken,
    /// `implfo` (`imp_fixed.rs`, frame cell): the stdio write path of rust-sdk main 50fc08a.
    FrameOld,
    /// `implff` (`imp_fixed.rs`, frame cell): the stdio write path with the close flush (15435aa).
    FrameFixed,
    /// `implso` (`imp_fixed.rs`, frame cell): `SinkStreamTransport` of rust-sdk main 2d77786 over a
    /// `FramedWrite` sink.
    SinkOld,
    /// `implsf` (`imp_fixed.rs`, frame cell): the same with the close flush (0b48ab7).
    SinkFixed,
    /// `implt` (`imp_threaded.rs`).
    Threaded,
    /// `impltf` (`imp_threaded_fixed.rs`).
    ThreadedFixed,
    /// `impltp` (`imp_threaded_pred.rs`).
    ThreadedPred,
    /// `impltfp` (`imp_threaded_fixed_pred.rs`).
    ThreadedFixedPred,
}

/// The arguments, and the implementation program the first field names.
fn parse(args: &[String]) -> (Args, Imp) {
    if args.len() != 1 {
        usage(format!("expected 1 argument, got {} ({args:?})", args.len()));
    }
    let f: Vec<&str> = args[0].split(',').collect();
    if !(1..=4).contains(&f.len()) {
        usage(format!("expected 1 to 4 fields in `{}`", args[0]));
    }
    // `implf`, `implt` and `impltf` run their programs on the impl side.
    let imp = match f[0] {
        "implf" => Imp::Fixed,
        "implf0" => Imp::FixedPerToken,
        "implfo" => Imp::FrameOld,
        "implff" => Imp::FrameFixed,
        "implso" => Imp::SinkOld,
        "implsf" => Imp::SinkFixed,
        "implt" => Imp::Threaded,
        "impltf" => Imp::ThreadedFixed,
        "impltp" => Imp::ThreadedPred,
        "impltfp" => Imp::ThreadedFixedPred,
        _ => Imp::Plain,
    };
    let mutant = match f[0] {
        "spec" | "spec-nom10" | "impl" | "implf" | "implf0" | "implfo" | "implff" | "implso" | "implsf" | "implt"
        | "impltf" | "impltp" | "impltfp" => 0u8,
        "mutant1" => 1,
        "mutant2" => 2,
        "mutant3" => 3,
        s => usage(format!("unknown side `{s}`")),
    };
    let v: Vec<char> = f.get(1).copied().unwrap_or("xx").chars().collect();
    if v.len() != 2 {
        usage("the variant must be two letters".to_string());
    }
    let b = |c: char, third: bool| match c {
        'a' => Branch::A,
        'b' => Branch::B,
        'c' if third => Branch::C,
        'x' => Branch::Any,
        _ => usage(format!("bad branch `{c}`")),
    };
    let reading = match f.get(2).copied().unwrap_or("s0") {
        "s0" => 0,
        "s1" => 1,
        "s2" => 2,
        "s3" => 3,
        r => usage(format!("unknown reading `{r}`")),
    };
    let (cancel2, reuse, frame) = match f.get(3).copied() {
        None => (false, false, 0),
        Some("c2") => (true, false, 0),
        Some("ru") => (false, true, 0),
        Some("frA") => (false, false, b'A'),
        Some("frC") => (false, false, b'C'),
        Some("frD") => (false, false, b'D'),
        Some("frE") => (false, false, b'E'),
        Some(x) => usage(format!("unknown option `{x}`")),
    };
    if frame != 0 && !matches!(f[0], "spec" | "implfo" | "implff" | "implso" | "implsf") {
        usage(format!("`fr*` is for `spec`, `implfo`, `implff`, `implso` and `implsf` only, not `{}`", f[0]));
    }
    if matches!(f[0], "implfo" | "implff" | "implso" | "implsf") && frame == 0 {
        usage(format!("`{}` needs a frame variant `frA`, `frC`, `frD` or `frE`", f[0]));
    }
    if reuse && !matches!(f[0], "spec" | "implf" | "implf0") {
        usage(format!("`ru` is for `spec`, `implf` and `implf0` only, not `{}`", f[0]));
    }
    let nom10 = f[0] == "spec-nom10";
    (Args { h1: b(v[0], true), h2: b(v[1], false), mutant, reading, cancel2, nom10, reuse, frame }, imp)
}

fn main() -> ExitCode {
    traceforge::program::main_with_model(
        traceforge::program::Program {
            // The frame cell observes the peer only: its obligation is about what the client reads.
            visible: &|a| {
                let roles: &[&str] = if parse(a).0.frame != 0 { &["client"] } else { &["client", "server"] };
                roles.iter().map(|n| n.to_string()).collect()
            },
            // The specification side never runs a mutant: a mutant is compared against the
            // unmodified specification.
            spec: &|a| env::entry(Args { mutant: 0, ..parse(a).0 }, spec::server),
            imp: &|a| {
                let (p, imp) = parse(a);
                if p.nom10 {
                    usage("`spec-nom10` is a spec-side selector".to_string());
                }
                if p.mutant > 0 {
                    env::entry(p, spec::server)
                } else {
                    match imp {
                        Imp::Fixed => env::entry(p, imp_fixed::server),
                        Imp::FixedPerToken => env::entry(p, imp_fixed::server_per_token),
                        Imp::FrameOld => env::entry(p, imp_fixed::server_frame_old),
                        Imp::FrameFixed => env::entry(p, imp_fixed::server_frame_fixed),
                        Imp::SinkOld => env::entry(p, imp_fixed::server_sink_old),
                        Imp::SinkFixed => env::entry(p, imp_fixed::server_sink_fixed),
                        Imp::Threaded => imp_threaded::entry(p),
                        Imp::ThreadedFixed => imp_threaded_fixed::entry(p),
                        Imp::ThreadedPred => imp_threaded_pred::entry(p),
                        Imp::ThreadedFixedPred => imp_threaded_fixed_pred::entry(p),
                        Imp::Plain => env::entry(p, imp::server),
                    }
                }
            },
        },
        traceforge::ConsType::FIFO,
    )
}
