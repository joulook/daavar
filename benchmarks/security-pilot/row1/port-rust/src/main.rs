//! Pilot row 1, Rust side (TraceForge): the a2a-rs push path after a configuration's deletion
//! (catalogue AB-04 / AT-05). Model fifo. Twin of the Java `Row1` (same roles, visible vocabulary,
//! ARGS and modes).
//!
//! ARGS `<side>,<mode>,<events>,<reading>,<k>`: side `port` or `portfix` on `impl` (ignored on `spec`); mode
//! `plain` (no monitor, no notes), `assert` (assertion monitor; `count impl --assertions-as-err`), `verdict` (the
//! monitor is visible and sends `Verdict(ok)` to itself); events 1 or 2; reading `commit` or `ack`; k the
//! adversary's step bound.
//!
//! Roles: `agent` (the executor's events), `owner` (the adversary: principal Owner, capability `del` =
//! DeleteTaskPushNotificationConfig of a configuration id in K, K0 = {t1, c1, c2}, always waits), `hook1`,
//! `hook2` (webhooks of P1, P2), the spec's `server` or the port's `handler`, `store`, `drive`, and `monitor`.
//! Visible: `owner`, `hook1`, `hook2` (+ `monitor` in verdict mode).
#[path = "../../adversary/adv.rs"]
mod adv;
#[path = "../../monitor/monitor.rs"]
mod monitor;
mod msgs;
mod port;
#[path = "../../spec/spec.rs"]
mod spec;

use monitor::{Clock, Mode};
use msgs::{Wiring, M, C1, C2, TASK};
use std::process::ExitCode;
use std::sync::Arc;
use traceforge::thread::{self, JoinHandle, ThreadId};
use traceforge::{send_msg, send_msg_as, Visibility};

#[derive(Clone, Debug)]
struct Args {
    fixed: bool,
    mode: Mode,
    events: u32,
    ack: bool,
    k: usize,
}

fn parse(a: &[String]) -> Args {
    let f: Vec<&str> = a.first().map(|s| s.split(',').collect()).unwrap_or_default();
    if f.len() != 5 {
        eprintln!("usage: -- <port|portfix>,<plain|assert|verdict>,<events>,<commit|ack>,<k>");
        std::process::exit(2);
    }
    Args {
        fixed: f[0] == "portfix",
        mode: match f[1] {
            "plain" => Mode::Plain,
            "assert" => Mode::Assert,
            "verdict" => Mode::Verdict,
            m => panic!("mode {m}"),
        },
        events: f[2].parse().unwrap(),
        ack: f[3] == "ack",
        k: f[4].parse().unwrap(),
    }
}

fn hook(main: ThreadId, vis_fin: bool) {
    let w = msgs::wiring(main);
    loop {
        match traceforge::recv_msg_block::<M>() {
            M::Post { .. } => send_msg(w.poster, M::PostResp),
            M::Close => break,
            m => panic!("hook: unexpected {m:?}"),
        }
    }
    if vis_fin {
        send_msg_as(w.monitor.unwrap(), Visibility::Invisible, M::NVisFin);
    }
}

fn owner(main: ThreadId, k: usize, vis_fin: bool) {
    let w = msgs::wiring(main);
    let front = w.front;
    adv::Adversary::new("Owner", k, adv::Knowledge::seed(&[TASK], &[C1, C2]), true)
        .cap(adv::Action {
            name: "del",
            enabled: |kn| kn.has(adv::Type::Config) && kn.has(adv::Type::Task),
            body: Box::new(move |kn| {
                let c = kn.pick(adv::Type::Config);
                send_msg(front, M::DeleteReq { task: TASK.into(), config: c });
                match traceforge::recv_msg_block::<M>() {
                    M::DeleteOk { task, config } => {
                        kn.learn(adv::Type::Task, &task); // learn
                        kn.learn(adv::Type::Config, &config);
                    }
                    m => panic!("owner: unexpected {m:?}"),
                }
            }),
        })
        .run();
    send_msg(front, M::Bye);
    if vis_fin {
        send_msg_as(w.monitor.unwrap(), Visibility::Invisible, M::NVisFin);
    }
}

fn run(a: Args, spec_side: bool) {
    let named = |n: &str| thread::Builder::new().name(n.to_string());
    let me = thread::current().id();
    let notes = a.mode != Mode::Plain;
    let vis_fin = a.mode == Mode::Verdict;
    let mut hs: Vec<JoinHandle<()>> = Vec::new();
    let mon: Option<ThreadId> = if notes {
        let (mode, n) = (a.mode, if spec_side { 1 } else { 3 });
        let h = named("monitor").spawn(move || monitor::monitor(mode, n, 3)).unwrap();
        let id = h.thread().id();
        hs.push(h);
        Some(id)
    } else {
        None
    };
    let mut spawn = |n: &str, f: Box<dyn FnOnce() + Send>| -> ThreadId {
        let h = named(n).spawn(f).unwrap();
        let id = h.thread().id();
        hs.push(h);
        id
    };
    let (front, poster, store) = if spec_side {
        let ev = a.events;
        let s = spawn("server", Box::new(move || spec::server(me, ev, Clock::new(0, mon))));
        (s, s, None)
    } else {
        let (ack, fixed, ev) = (a.ack, a.fixed, a.events);
        let st = spawn("store", Box::new(move || port::store(me, ack, Clock::new(0, mon))));
        let hd = spawn("handler", Box::new(move || port::handler(me, ack, Clock::new(1, mon))));
        let dr = spawn("drive", Box::new(move || port::drive(me, ev, fixed, Clock::new(2, mon))));
        (hd, dr, Some(st))
    };
    let (k, events) = (a.k, a.events);
    let h1 = spawn("hook1", Box::new(move || hook(me, vis_fin)));
    let h2 = spawn("hook2", Box::new(move || hook(me, vis_fin)));
    let ow = spawn("owner", Box::new(move || owner(me, k, vis_fin)));
    let ag = spawn("agent", Box::new(move || {
        let _ = msgs::wiring(me);
        for ev in 1..=events {
            send_msg(poster, M::Event(ev));
        }
    }));
    let w = Wiring { monitor: mon, owner: ow, hook1: h1, hook2: h2, front, poster, store };
    let mut targets = vec![h1, h2, ow, ag, front];
    if poster != front {
        targets.push(poster);
    }
    if let Some(s) = store {
        targets.push(s);
    }
    for t in targets {
        send_msg_as(t, Visibility::Invisible, M::Init(w.clone()));
    }
    for h in hs {
        let _ = h.join();
    }
}

fn main() -> ExitCode {
    traceforge::conformance::register_value_hash::<M>();
    traceforge::program::main_with_model(
        traceforge::program::Program {
            visible: &|a| {
                let v: &[&str] = if parse(a).mode == Mode::Verdict {
                    &["owner", "hook1", "hook2", "monitor"]
                } else {
                    &["owner", "hook1", "hook2"]
                };
                v.iter().map(|s| s.to_string()).collect()
            },
            spec: &|a| {
                let p = parse(a);
                Arc::new(move || run(p.clone(), true))
            },
            imp: &|a| {
                let p = parse(a);
                Arc::new(move || run(p.clone(), false))
            },
        },
        traceforge::ConsType::FIFO,
    )
}
