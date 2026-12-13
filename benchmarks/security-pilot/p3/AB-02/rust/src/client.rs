//! The verifying client in its forms. No SDK code is ported: neither a2a-java (369ee867,
//! 3f321f1c, upstream main bc7f9d74) nor a2a-rs (7b6de5d, 4842220, upstream main b874531)
//! verifies Agent Card signatures (README "Step 0"), so every form is a model.
//!
//! Specification (A2A v1.0.0 `docs/specification.md` l.2092-2110, §8.4.3): "Clients verifying Agent
//! Card signatures **MUST**: 1. Extract the signature from the `signatures` array 2. Retrieve the
//! public key using the `kid` and `jku` (or from a trusted key store) [...] 6. Verify the signature
//! against the canonicalized payload"; "Clients **MAY** maintain a trusted key store for known
//! agent providers"; "Expired or revoked keys **MUST NOT** be used for verification".
//! Readings (ours, modelling choices, not consequences of the text): R1 step 2 is a choice per
//! card between the two retrieval branches; R2 the text names no revocation source: the trust anchor
//! is taken as the authority, queried by a fetch the client issues after receiving the card; a
//! revocation the anchor processes after answering that fetch and before the acceptance is concurrent
//! with the acceptance and is not covered (causal past = of the messages the client has read; an
//! unread buffered message does not count, `env.rs` `Proc`); R3 closed world: a key unknown to the anchor counts as not
//! revoked (so the `jku` branch can accept KX); R4 canonicalisation and algorithms (steps 3-5) are
//! abstracted: every modelled card is well formed and its signature is valid under key k iff it was
//! made with k. Scope: P-rev is "no acceptance under a key whose revocation is in the acceptance's
//! causal past"; expiry is not modelled; zero P-rev violations do not establish atomic freshness.
//! Strengthening (ours): `SpecAnchor` = the trusted key store only.

use traceforge::{send_msg, Nondet};

use crate::env::{note, Args, Form, Proc};
use crate::msgs::{Host, KSt, Key, Msg, Who};

pub fn client(args: Args) {
    let mut p = Proc::new();
    let w = p.wire();
    let adv = w.adv;
    if args.seq {
        p.take(|m| matches!(m, Msg::Go { .. }));
    }
    let host = |h: Host| if h == Host::HostA { w.anchor } else { w.xhost };
    // Cache: initialised with KA's state before the client processes any card (cards that arrive
    // meanwhile stay buffered); in `seq` this happens after `Go`, so the cache holds Revoked and the
    // sequential zero holds by definition (the revocation precedes the fill); in `conc` a fill
    // that precedes the revocation can yield a P-rev violation when a later KA acceptance has
    // consumed a causal chain from the revocation (staleness on one causal chain, not a race).
    let mut cache: Vec<(Key, KSt)> = vec![];
    if args.form == Form::Cache {
        let st = p.fetch(w.anchor, Who::Client, Key::KA);
        cache.push((Key::KA, st));
    }
    loop {
        let m = p.take(|m| matches!(m, Msg::Card { .. } | Msg::Bye { .. }));
        let (req, kid, jku, sig) = match m {
            Msg::Bye { .. } => break,
            Msg::Card { req, kid, jku, sig, .. } => (req, kid, jku, sig),
            _ => unreachable!(),
        };
        let ok = match args.form {
            Form::Spec => {
                let b: usize = (0..2).nondet(); // R1: 0 = kid and jku, 1 = trusted key store
                if b == 0 {
                    let st = p.fetch(host(jku), Who::Client, kid);
                    let rv = p.fetch(w.anchor, Who::Client, kid); // R2
                    st == KSt::Valid && rv != KSt::Revoked && sig == kid // R3
                } else {
                    let st = p.fetch(w.anchor, Who::Client, kid);
                    st == KSt::Valid && sig == kid
                }
            }
            Form::SpecAnchor | Form::Anchor => {
                let st = p.fetch(w.anchor, Who::Client, kid);
                st == KSt::Valid && sig == kid
            }
            Form::Jku => {
                let st = p.fetch(host(jku), Who::Client, kid);
                st == KSt::Valid && sig == kid
            }
            Form::Cache => {
                let st = match cache.iter().find(|(k, _)| *k == kid) {
                    Some((_, st)) => *st,
                    None => {
                        let st = p.fetch(w.anchor, Who::Client, kid);
                        cache.push((kid, st));
                        st
                    }
                };
                st == KSt::Valid && sig == kid
            }
            Form::Probe => {
                let st = p.fetch(w.anchor, Who::Client, kid);
                st != KSt::Unknown && sig == kid
            }
        };
        if ok {
            note(w.mon, Msg::NAccept { key: kid, g: p.g });
        }
        send_msg(w.user, Msg::Result { req, kid, jku, ok });
        send_msg(adv, Msg::Done { req, g: p.g });
    }
    send_msg(w.anchor, Msg::Bye { g: p.g });
    send_msg(w.xhost, Msg::Bye { g: p.g });
    send_msg(w.user, Msg::End);
    note(w.mon, Msg::NFin);
}
