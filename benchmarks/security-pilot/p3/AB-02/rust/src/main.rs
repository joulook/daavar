//! P3 row AB-02 (JWS key trust for signed Agent Cards): a model-only cell. Step 0 found no
//! Agent Card signature verification in a2a-java or a2a-rs (README), so the "programs" are the
//! §8.4.3 specification program, its trust-anchor strengthening, and three client models (`anchor`,
//! `jku`, `cache`) plus a probe, all hypothetical designs of ours; environment (trust anchor, adversary key host, A's operator,
//! adversary K = 2, user, monitor) identical for all. Structure copied from P3 row AB-06
//! (`benchmarks/security-pilot/p3/AB-06/rust/src/main.rs`, Daavar main e1c755e).
//!
//! ARGS: `<spec|spec-anchor|anchor|jku|cache|probe>,<seq|conc>[,plain|verdict|anc|rev]`
//! - the spec side runs only `spec` and `spec-anchor`; the impl side runs any;
//! - `anc`/`rev`: monitor runs (`count impl --assertions-as-err`); `plain`/`verdict`: exports.
//!
//! Visible: `user`; with `verdict` also `monitor`. Model: fifo (the client is the only notifier).

mod client;
mod env;
mod msgs;

use std::process::ExitCode;
use std::sync::Arc;

use env::{named, parse, usage, Flag, Form};
use traceforge::{send_msg_as, Visibility};

fn entry(a: &[String], spec_side: bool) -> traceforge::program::Entry {
    let args = parse(a);
    if spec_side && !matches!(args.form, Form::Spec | Form::SpecAnchor) {
        usage("the spec side runs only `spec` and `spec-anchor`".to_string());
    }
    Arc::new(move || {
        let mon = named("monitor", move || env::monitor(args));
        let user = named("user", env::user);
        let anchor = named("anchor", env::anchor);
        let xhost = named("xhost", env::xhost);
        let client = named("client", move || client::client(args));
        let adv = named("adv", move || env::adversary(args));
        let owner = named("owner", move || env::owner(args));
        let w = msgs::Ids { mon, user, anchor, xhost, client, adv, owner };
        for t in [anchor, xhost, client, adv, owner] {
            send_msg_as(t, Visibility::Invisible, msgs::Msg::Wire(w));
        }
    })
}

fn main() -> ExitCode {
    traceforge::conformance::register_value_hash::<msgs::Msg>();
    traceforge::program::main_with_model(
        traceforge::program::Program {
            visible: &|a| {
                if parse(a).flag == Flag::Verdict {
                    vec!["user".to_string(), "monitor".to_string()]
                } else {
                    vec!["user".to_string()]
                }
            },
            spec: &|a| entry(a, true),
            imp: &|a| entry(a, false),
        },
        traceforge::ConsType::FIFO,
    )
}
