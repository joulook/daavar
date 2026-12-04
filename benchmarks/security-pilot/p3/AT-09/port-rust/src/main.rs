//! P3 AT-09, Rust side (TraceForge): the a2a-rs subscribe path against concurrent event processing (catalogue
//! AT-09, audit completeness; the shape of a2a-java issue #1370). Model fifo. Twin of the Java `At09` (same visible vocabulary, ARGS, modes).
//!
//! ARGS `<side>,<mode>,<events>,<ending>,<k>`: side `port` (a2a-rs 7b6de5d) or `portswap` (mutant: state read before
//! the receiver subscribes; the non-vacuity probe) on `impl` (ignored on `spec`); mode `plain`, `assert` (`count
//! impl --assertions-as-err`), `verdict` (the monitor is visible); events 1..8; ending `open` or `final` (the last
//! event is terminal); k the adversary's step bound (at most 4).
//!
//! Roles: `agent` (the executor's events), `observer` (the adversary: principal Observer, capability `observe` =
//! SubscribeToTask of a task id in K, K0 = {t1}, waits for the stream's first item; then Bye and reads its open
//! streams to their ends in arrival order), the spec's `server` or the port's `handler`, `tstore`, `drive`,
//! `active`, and `monitor`. Visible: `observer` (+ `monitor` in verdict mode).
#[path = "../../adversary/adv.rs"]
mod adv;
#[path = "../../monitor/monitor.rs"]
mod monitor;
mod msgs;
mod port;
#[path = "../../spec/spec.rs"]
mod spec;

use monitor::{Mode, Notifier};
use msgs::{Wiring, M, TASK};
use std::process::ExitCode;
use std::sync::Arc;
use traceforge::thread::{self, JoinHandle, ThreadId};
use traceforge::{send_msg, send_msg_as, Visibility};

#[derive(Clone, Debug)]
struct Args {
    swap: bool,
    mode: Mode,
    events: u32,
    fin: bool,
    k: usize,
}

fn parse(a: &[String]) -> Args {
    let f: Vec<&str> = a.first().map(|s| s.split(',').collect()).unwrap_or_default();
    if f.len() != 5 {
        eprintln!("usage: -- <port|portswap>,<plain|assert|verdict>,<events>,<open|final>,<k>");
        std::process::exit(2);
    }
    let a = Args {
        swap: match f[0] {
            "port" | "spec" => false,
            "portswap" => true,
            s => panic!("side {s}"),
        },
        mode: match f[1] {
            "plain" => Mode::Plain,
            "assert" => Mode::Assert,
            "verdict" => Mode::Verdict,
            m => panic!("mode {m}"),
        },
        events: f[2].parse().unwrap(),
        fin: match f[3] {
            "open" => false,
            "final" => true,
            e => panic!("ending {e}"),
        },
        k: f[4].parse().unwrap(),
    };
    assert!((1..=8).contains(&a.events) && a.k <= monitor::MAX_REQ);
    a
}

fn observer(main: ThreadId, k: usize, vis_fin: bool) {
    let w = msgs::wiring(main);
    let front = w.front;
    let opened = std::rc::Rc::new(std::cell::RefCell::new(Vec::<u32>::new()));
    let next = std::rc::Rc::new(std::cell::Cell::new(1u32));
    let (o2, n2) = (opened.clone(), next.clone());
    adv::Adversary::new("Observer", k, adv::Knowledge::seed(&[TASK], &[]), true)
        .cap(adv::Action {
            name: "observe",
            enabled: |kn| kn.has(adv::Type::Task),
            body: Box::new(move |kn| {
                let req = n2.get();
                n2.set(req + 1);
                let t = kn.pick(adv::Type::Task);
                send_msg(front, M::Subscribe { req, task: t });
                match traceforge::recv_tagged_msg_block::<_, M>(move |t, tag| t == front && tag == Some(msgs::T_REPLY)) {
                    M::TaskItem { req: r, task, fin, .. } if r == req => {
                        kn.learn(adv::Type::Task, &task); // learn
                        if !fin {
                            o2.borrow_mut().push(req); // a terminal Task ends its stream
                        }
                    }
                    M::SubErr { req: r } if r == req => {}
                    m => panic!("observer: unexpected {m:?}"),
                }
            }),
        })
        .run();
    send_msg(front, M::Bye);
    let mut live = opened.borrow().clone();
    while !live.is_empty() {
        match traceforge::recv_msg_block::<M>() {
            M::End { req } => live.retain(|&r| r != req),
            M::Item { req, fin: true, .. } => live.retain(|&r| r != req),
            M::Item { .. } => {}
            m => panic!("observer: unexpected {m:?}"),
        }
    }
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
    let mut spawn = |n: &str, f: Box<dyn FnOnce() + Send>| -> ThreadId {
        let h = named(n).spawn(f).unwrap();
        let id = h.thread().id();
        hs.push(h);
        id
    };
    // The monitor needs the notifiers' ids: it reads them from its wiring message (Init) first.
    let mon = if notes {
        let mode = a.mode;
        Some(spawn(
            "monitor",
            Box::new(move || {
                let w = msgs::wiring(me);
                let ns = if w.tstore.is_some() {
                    vec![w.tstore.unwrap(), w.front, w.active.unwrap()]
                } else {
                    vec![w.front]
                };
                monitor::monitor(mode, ns, w.observer)
            }),
        ))
    } else {
        None
    };
    let (front, sink, tstore, active) = if spec_side {
        let ev = a.events;
        let s = spawn("server", Box::new(move || spec::server(me, ev, Notifier::new(0, mon))));
        (s, s, None, None)
    } else {
        let (swap, ev) = (a.swap, a.events);
        let hd = spawn("handler", Box::new(move || port::handler(me, swap, Notifier::new(1, mon))));
        let st = spawn("tstore", Box::new(move || port::tstore(me, Notifier::new(0, mon))));
        let dr = spawn("drive", Box::new(move || port::drive(me, ev)));
        let ac = spawn("active", Box::new(move || port::active(me, Notifier::new(2, mon))));
        (hd, dr, Some(st), Some(ac))
    };
    let (k, events, fin) = (a.k, a.events, a.fin);
    let ob = spawn("observer", Box::new(move || observer(me, k, vis_fin)));
    let ag = spawn(
        "agent",
        Box::new(move || {
            for ev in 1..=events {
                send_msg(sink, M::Event { ev, fin: fin && ev == events });
            }
        }),
    );
    let _ = ag;
    let w = Wiring { monitor: mon, observer: ob, front, sink, tstore, active };
    let mut targets = vec![ob, front];
    if sink != front {
        targets.push(sink);
    }
    targets.extend(tstore);
    targets.extend(active);
    targets.extend(mon);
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
                let v: &[&str] =
                    if parse(a).mode == Mode::Verdict { &["observer", "monitor"] } else { &["observer"] };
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
