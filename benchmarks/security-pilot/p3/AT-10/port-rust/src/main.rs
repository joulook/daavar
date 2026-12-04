//! P3 row AT-10, A2A cancel form (catalogue AT-10, our form for A2A): property P, no event of task t is written to the
//! client (its task stream or its push webhook) after its CancelTask(t) is acknowledged (P', option `excan`: the
//! CANCELED status itself exempt; monitor/monitor.rs). Harness shape after pilot row 2's
//! port-rust/src/main.rs (Daavar main 792b8b6).
//!
//! ARGS `<prog>[,mon][,k<K>]` (one comma-separated argument). prog: `spec` (spec/spec.rs), `rs` (a2a-rs 7b6de5d,
//! port_rs.rs), `rsfix` (rs with our push-admission gate, rev 2; `admit`: write point at the admission), `rsprobe` (rs acknowledging before its own events: a
//! non-vacuity probe of the stream channel, not the SDK), `java` (a2a-java 369ee867, port_java.rs), `javafix` (java with our fixes (a)+(b); `javafixa`: (a) only, the native patch's form) (java
//! with our artifact guard). The spec side always runs `spec`; the impl side runs the program named. `mon`: notes on
//! and the monitor asserting (`monp` / `mons`: on pushes only / on stream items only) (run with `--model causal --assertions-as-err`); without it, no notes (exports). `k<K>`:
//! the adversary's bound (default 2; the adversary has two actions, each at most once, so K > 2 equals K = 2).
//! `excan`: the monitor checks P' (the CANCELED status exempt, monitor.rs) instead of P. `handoff` (java only): note the push write at the processor's hand-off to the push chain instead of the POST.
//!
//! Roles: `client` (the adversary, adversary/client.rs), `reader` (the client's open task stream), `hook` (its push
//! webhook) behind the hidden relay `wire`, `executor` (the agent), the server processes of the program, `monitor`. Visible: client, reader, hook.
#[path = "../../adversary/client.rs"]
mod client;
#[path = "../../monitor/monitor.rs"]
mod monitor;
mod msgs;
mod port_java;
mod port_rs;
#[path = "../../spec/spec.rs"]
mod spec;

use msgs::*;
use std::process::ExitCode;
use std::sync::Arc;
use traceforge::program::Entry;
use traceforge::thread::{self, ThreadId};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Prog {
    Spec,
    Rs,
    RsFix,
    RsProbe,
    Java,
    JavaFix,
    JavaFixA,
}

fn usage(why: String) -> ! {
    eprintln!("p3-at10: {why}\nusage: <bin> count|export spec|impl [options] -- <spec|rs|rsfix|rsprobe|java|javafix|javafixa>[,mon|monp|mons][,handoff][,excan][,admit][,k<K>]");
    std::process::exit(2)
}

fn parse(a: &[String]) -> (Prog, Args) {
    if a.len() != 1 {
        usage(format!("expected 1 argument, got {}", a.len()));
    }
    let f: Vec<&str> = a[0].split(',').collect();
    let p = match f[0] {
        "spec" => Prog::Spec,
        "rs" => Prog::Rs,
        "rsfix" => Prog::RsFix,
        "rsprobe" => Prog::RsProbe,
        "java" => Prog::Java,
        "javafix" => Prog::JavaFix,
        "javafixa" => Prog::JavaFixA,
        s => usage(format!("unknown program `{s}`")),
    };
    let mut args = Args { k: 2, mon: false, chans: (true, true), handoff: false, excan: false, admit: false };
    for x in &f[1..] {
        match *x {
            "mon" => args.mon = true,
            "monp" => (args.mon, args.chans) = (true, (true, false)),
            "mons" => (args.mon, args.chans) = (true, (false, true)),
            "handoff" => args.handoff = true,
            "excan" => args.excan = true,
            "admit" => args.admit = true,
            x if x.starts_with('k') => args.k = x[1..].parse().unwrap_or_else(|_| usage(format!("bad `{x}`"))),
            x => usage(format!("unknown option `{x}`")),
        }
    }
    (p, args)
}

fn spawn(name: &str, f: impl FnOnce() + Send + 'static) -> thread::JoinHandle<()> {
    thread::Builder::new().name(name.to_string()).spawn(f).unwrap()
}

fn id(h: &thread::JoinHandle<()>) -> ThreadId {
    h.thread().id()
}

fn run(p: Prog, args: Args) {
    let fins = match p {
        Prog::Spec => 1,
        Prog::Rs | Prog::RsFix | Prog::RsProbe => 3, // drive, canceler, mgr
        Prog::Java | Prog::JavaFix | Prog::JavaFixA => 3,            // processor, canceler, pusher
    };
    let mon = if args.mon { Some(id(&spawn("monitor", move || monitor::monitor(fins, args.chans, args.excan)))) } else { None };
    // The visible threads are spawned before the program communicates (TraceForge conformance §8); they learn their
    // peers from invisible start-up messages.
    let me = thread::current().id();
    let reader = id(&spawn("reader", client::reader));
    let hook = id(&spawn("hook", move || {
        let w: ThreadId = match traceforge::recv_tagged_msg_block_as::<_, Wire>(traceforge::Visibility::Invisible, move |t, _| t == me) {
            Wire(w) => w,
        };
        client::hook(w)
    }));
    let k = args.k;
    let cl = id(&spawn("client", move || {
        let (front, exec) = match traceforge::recv_tagged_msg_block_as::<_, Wire2>(traceforge::Visibility::Invisible, move |t, _| t == me) {
            Wire2(f, e) => (f, e),
        };
        client::client(front, exec, k)
    }));
    let wire = |pushers: u32| {
        let w = id(&spawn("wire", move || client::wire(hook, pushers)));
        traceforge::send_msg_as(hook, traceforge::Visibility::Invisible, Wire(w));
        w
    };
    let start_client = |front: ThreadId, exec: ThreadId| {
        traceforge::send_msg_as(cl, traceforge::Visibility::Invisible, Wire2(front, exec));
    };
    match p {
        Prog::Spec => {
            let hook = wire(1);
            let srv = spawn("server", move || {
                let c: ThreadId = match traceforge::recv_tagged_msg_block_as::<_, Wire>(traceforge::Visibility::Invisible, move |t, _| t == me) {
                    Wire(c) => c,
                };
                spec::server(c, reader, hook, mon)
            });
            let s = id(&srv);
            let exec = id(&spawn("executor", move || client::executor(s)));
            traceforge::send_msg_as(s, traceforge::Visibility::Invisible, Wire(cl));
            start_client(s, exec);
            srv.join().unwrap();
        }
        Prog::Rs | Prog::RsFix | Prog::RsProbe => {
            let (fixed, probe, admit) = (p == Prog::RsFix, p == Prog::RsProbe, args.admit);
            let hook = wire(2); // drive, canceler
            let store = spawn("store", port_rs::store);
            let st = id(&store);
            let mgr = spawn("mgr", move || port_rs::mgr(reader, mon));
            let mg = id(&mgr);
            let drive = spawn("drive", move || port_rs::drive(st, mg, hook, mon, fixed, admit));
            let dr = id(&drive);
            let exec = id(&spawn("executor", move || client::executor(dr)));
            let canc = spawn("canceler", move || {
                let c: ThreadId = match traceforge::recv_tagged_msg_block_as::<_, Wire>(traceforge::Visibility::Invisible, move |t, _| t == me) {
                    Wire(c) => c,
                };
                port_rs::canceler(st, mg, c, hook, mon, fixed, probe)
            });
            let ca = id(&canc);
            traceforge::send_msg_as(ca, traceforge::Visibility::Invisible, Wire(cl));
            start_client(ca, exec);
            drive.join().unwrap();
            canc.join().unwrap();
            traceforge::send_msg(mg, M::Req(me, Box::new(M::XEnd)));
            traceforge::send_msg(st, M::Req(me, Box::new(M::SEnd)));
            mgr.join().unwrap();
            store.join().unwrap();
        }
        Prog::Java | Prog::JavaFix | Prog::JavaFixA => {
            // fix (a): the artifact guard (both fixed forms); fix (b): the cancel waits (javafix only)
            let fix_a = p != Prog::Java;
            let fixed = p == Prog::JavaFix;
            let handoff = args.handoff;
            let wire = wire(1);
            let st = id(&spawn("store", move || port_java::store(fix_a)));
            let kids = id(&spawn("children", port_java::children));
            let pu = id(&spawn("pusher", move || {
                let c = if fixed {
                    match traceforge::recv_tagged_msg_block_as::<_, Wire>(traceforge::Visibility::Invisible, move |t, _| t == me) {
                        Wire(c) => Some(c),
                    }
                } else {
                    None
                };
                port_java::pusher(wire, mon, handoff, c)
            }));
            let proc_ = spawn("processor", move || port_java::processor(st, kids, pu, reader, mon, handoff));
            let pr = id(&proc_);
            let exec = id(&spawn("executor", move || client::executor(pr)));
            let canc = spawn("canceler", move || {
                let c: ThreadId = match traceforge::recv_tagged_msg_block_as::<_, Wire>(traceforge::Visibility::Invisible, move |t, _| t == me) {
                    Wire(c) => c,
                };
                port_java::canceler(st, kids, pr, c, mon, fixed)
            });
            let ca = id(&canc);
            traceforge::send_msg_as(ca, traceforge::Visibility::Invisible, Wire(cl));
            start_client(ca, exec);
            if fixed {
                traceforge::send_msg_as(pu, traceforge::Visibility::Invisible, Wire(ca));
            }
            proc_.join().unwrap();
        }
    }
}

/// Start-up wiring (invisible): one peer's thread id (the client's to its front, the relay's to the hook, the
/// canceler's to the fixed Java pusher).
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
struct Wire(ThreadId);

/// Start-up wiring (invisible): the client's front and the executor.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
struct Wire2(ThreadId, ThreadId);

fn entry(p: Prog, args: Args) -> Entry {
    Arc::new(move || run(p, args))
}

fn main() -> ExitCode {
    traceforge::program::main_with_model(
        traceforge::program::Program {
            visible: &|_| vec!["client".to_string(), "reader".to_string(), "hook".to_string()],
            spec: &|a| {
                let (_, args) = parse(a);
                entry(Prog::Spec, args)
            },
            imp: &|a| {
                let (p, args) = parse(a);
                entry(p, args)
            },
        },
        traceforge::ConsType::FIFO,
    )
}
