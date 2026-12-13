//! P3 AB-05, Rust side (TraceForge): artifact chunk integrity on the a2a-rs subscribe path (catalogue AB-05,
//! A2ABreak #5). Model fifo. Twin of the Java `Ab05` (same visible vocabulary, ARGS, modes, clients). Adapted from
//! P3 AT-09's port-rust/src/main.rs (chunks, the client's assembly, AB-05's notes, the disconnect clients).
//!
//! ARGS `<side>,<mode>,<chunks>,<k>,<client>`: side `port` (a2a-rs 7b6de5d) or `portswap` (mutant: state read before
//! the receiver subscribes; the non-vacuity probe) on `impl` (ignored on `spec`); mode `plain`, `assert`, `aloss`,
//! `adup` (`count impl --assertions-as-err`), `verdict` (the monitor is visible); chunks 1..8; k the adversary's
//! step bound (at most 4); client `live`, `discsnap`, `disckeep` (as Ab05.java).
//!
//! Roles: `agent` (the executor's chunks; notifier 0), `observer` (the adversary: principal Subscriber; notifier
//! 1), the spec's `server` or the port's `handler`, `tstore`, `drive`, `active`, and `monitor`. Visible: `observer`
//! (+ `monitor` in verdict mode).
//!
//! Disconnect clients: TraceForge guards see sender and tag only (ADVERSARY-API rev 3 §2), so `resume` drains the
//! items that have arrived from the stream source (`active`, or the spec server) without a per-stream filter; with
//! K = 2 the only stream open at `resume` is the first one, so this equals the Java twin's per-stream guard. The
//! disconnect cells are run with K = 2 only.
#[path = "../../adversary/adv.rs"]
mod adv;
#[path = "../../monitor/monitor.rs"]
mod monitor;
mod msgs;
mod port;
#[path = "../../spec/spec.rs"]
mod spec;

use monitor::{Mode, Notifier};
use msgs::{client_apply, Wiring, M, TASK};
use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::process::ExitCode;
use std::rc::Rc;
use std::sync::Arc;
use traceforge::thread::{self, JoinHandle, ThreadId};
use traceforge::{send_msg, send_msg_as, Visibility};

#[derive(Clone, Copy, PartialEq, Debug)]
enum Client {
    Live,
    DiscSnap,
    DiscKeep,
}

#[derive(Clone, Debug)]
struct Args {
    swap: bool,
    mode: Mode,
    events: u32,
    k: usize,
    client: Client,
}

fn parse(a: &[String]) -> Args {
    let f: Vec<&str> = a.first().map(|s| s.split(',').collect()).unwrap_or_default();
    if f.len() != 5 {
        eprintln!("usage: -- <port|portswap>,<plain|assert|aloss|adup|verdict>,<chunks>,<k>,<live|discsnap|disckeep>");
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
            "aloss" => Mode::Aloss,
            "adup" => Mode::Adup,
            "verdict" => Mode::Verdict,
            m => panic!("mode {m}"),
        },
        events: f[2].parse().unwrap(),
        k: f[3].parse().unwrap(),
        client: match f[4] {
            "live" => Client::Live,
            "discsnap" => Client::DiscSnap,
            "disckeep" => Client::DiscKeep,
            c => panic!("client {c}"),
        },
    };
    assert!((1..=8).contains(&a.events) && a.k <= monitor::MAX_REQ);
    a
}

/// The subscriber (adversary process); a2a-java's client rule for its artifact (msgs::client_apply).
fn observer(main: ThreadId, k: usize, client: Client, nt: Notifier) {
    let w = msgs::wiring(main);
    let front = w.front;
    let source = w.active.unwrap_or(w.front); // where stream items come from
    let opened = Rc::new(RefCell::new(Vec::<u32>::new()));
    let art = Rc::new(RefCell::new(BTreeMap::<u32, u64>::new())); // live: each stream's tracker
    let mine = Rc::new(Cell::new(0u64)); // disconnect clients: the one client's a1
    let current = Rc::new(Cell::new(0u32)); // disconnect clients: the stream it reads (0: none)
    let next = Rc::new(Cell::new(1u32));
    let ended = Rc::new(RefCell::new(Vec::<u32>::new())); // streams whose End the drain consumed
    // SubscribeToTask: the call and its first item; returns the request id (0 if refused).
    let subscribe = {
        let (opened, art, mine, next) = (opened.clone(), art.clone(), mine.clone(), next.clone());
        Rc::new(move |kn: &mut adv::Knowledge| -> u32 {
            let req = next.get();
            next.set(req + 1);
            let t = kn.pick(adv::Type::Task);
            send_msg(front, M::Subscribe { req, task: t });
            match traceforge::recv_tagged_msg_block::<_, M>(move |t, tag| t == front && tag == Some(msgs::T_REPLY)) {
                M::TaskItem { req: r, task, parts, .. } if r == req => {
                    kn.learn(adv::Type::Task, &task); // learn
                    kn.learn(adv::Type::Stream, &req.to_string()); // learn the stream id
                    opened.borrow_mut().push(req);
                    match client {
                        Client::Live => {
                            art.borrow_mut().insert(req, parts); // CTM:45-51
                        }
                        Client::DiscSnap => mine.set(parts), // the new tracker's Task
                        Client::DiscKeep => {
                            // only the first subscription's Task; the resubscription's is ignored
                            if opened.borrow().len() == 1 {
                                mine.set(parts);
                            }
                        }
                    }
                    req
                }
                M::SubErr { req: r } if r == req => 0,
                m => panic!("observer: unexpected {m:?}"),
            }
        })
    };
    let mut a = adv::Adversary::new("Subscriber", k, adv::Knowledge::seed(&[TASK], &[]), true);
    if client == Client::Live {
        let sub = subscribe.clone();
        a = a.cap(adv::Action {
            name: "observe",
            enabled: |kn| kn.has(adv::Type::Task),
            body: Box::new(move |kn| {
                (*sub)(kn);
            }),
        });
    } else {
        let (sub, cur) = (subscribe.clone(), current.clone());
        a = a.cap(adv::Action {
            name: "observe",
            enabled: |kn| kn.has(adv::Type::Task) && !kn.has(adv::Type::Stream),
            body: Box::new(move |kn| cur.set((*sub)(kn))),
        });
        let (sub, cur, mine2, ended2) = (subscribe.clone(), current.clone(), mine.clone(), ended.clone());
        a = a.cap(adv::Action {
            name: "resume",
            enabled: |kn| kn.has(adv::Type::Stream),
            body: Box::new(move |kn| {
                kn.pick(adv::Type::Stream); // K = 2: the one stream id
                if cur.get() != 0 {
                    // the items that have arrived (non-blocking receives)
                    while let Some(m) = traceforge::recv_tagged_msg::<_, M>(move |t, tag| t == source && tag.is_none()) {
                        match m {
                            M::Item { ev, append, .. } => mine2.set(client_apply(mine2.get(), ev, append)),
                            // a2a-rs: the execution finished and the stream ended (h:578, the drive's finish
                            // h:680); nothing follows on it
                            M::End { req } => {
                                ended2.borrow_mut().push(req);
                                break;
                            }
                            m => panic!("observer: unexpected {m:?}"),
                        }
                    }
                }
                cur.set((*sub)(kn)); // disconnect, then resubscribe
            }),
        });
    }
    a.run();
    send_msg(front, M::Bye);
    let mut live: Vec<u32> = opened.borrow().iter().copied().filter(|r| !ended.borrow().contains(r)).collect();
    while !live.is_empty() {
        match traceforge::recv_msg_block::<M>() {
            M::End { req } => live.retain(|&r| r != req),
            M::Item { req, ev, append } => {
                if client == Client::Live {
                    let mut a = art.borrow_mut();
                    let c = a[&req];
                    a.insert(req, client_apply(c, ev, append)); // CTM:89-106
                } else if req == current.get() {
                    mine.set(client_apply(mine.get(), ev, append));
                }
            }
            m => panic!("observer: unexpected {m:?}"),
        }
    }
    if client == Client::Live {
        for r in opened.borrow().iter() {
            nt.assembled(*r, art.borrow()[r]);
        }
    } else if !opened.borrow().is_empty() {
        nt.assembled(0, mine.get());
    }
    nt.fin();
}

fn run(a: Args, spec_side: bool) {
    let named = |n: &str| thread::Builder::new().name(n.to_string());
    let me = thread::current().id();
    let notes = a.mode != Mode::Plain;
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
                monitor::monitor(mode, vec![w.agent, w.observer])
            }),
        ))
    } else {
        None
    };
    let (front, sink, tstore, active) = if spec_side {
        let ev = a.events;
        let s = spawn("server", Box::new(move || spec::server(me, ev)));
        (s, s, None, None)
    } else {
        let (swap, ev) = (a.swap, a.events);
        let hd = spawn("handler", Box::new(move || port::handler(me, swap)));
        let st = spawn("tstore", Box::new(move || port::tstore(me)));
        let dr = spawn("drive", Box::new(move || port::drive(me, ev)));
        let ac = spawn("active", Box::new(move || port::active(me)));
        (hd, dr, Some(st), Some(ac))
    };
    let (k, events, client) = (a.k, a.events, a.client);
    let ob = spawn("observer", Box::new(move || observer(me, k, client, Notifier::new(1, mon))));
    let ag = spawn(
        "agent",
        Box::new(move || {
            let w = msgs::wiring(me);
            let nt = Notifier::new(0, w.monitor);
            for ev in 1..=events {
                nt.sent(ev); // before the event is exposed
                send_msg(w.sink, M::Event { ev, append: ev > 1 }); // c1 creates a1, c2.. append
            }
            nt.fin();
        }),
    );
    let w = Wiring { monitor: mon, observer: ob, front, sink, tstore, active, agent: ag };
    let mut targets = vec![ob, front, ag];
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
