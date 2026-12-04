//! P3 row AT-02, Rust side (TraceForge, model fifo): no subscription stream of a task stays open after the task's
//! terminal state is committed (catalogue AT-02, A2A v1.0.0 §3.1.6), on the a2a-rs 7b6de5d subscribe path.
//! Harness shape after pilot row 1's port-rust/src/main.rs.
//!
//! ARGS `<side>,<mode>,<scen>,<cont>,<k>`: side `port` (the SDK) or `probe` (non-vacuity: the store read before the
//! registration) on `impl` (ignored on `spec`); mode `plain` / `assert` / `verdict` (row 1's meanings); scen `exec`
//! (the task is Working with a running execution) or `idle` (the task is InputRequired, between turns, no
//! execution); cont `cont0` / `cont1` (an environment client sends one continuation message); k the adversary's
//! step bound.
//!
//! Roles: `owner` (the adversary: principal Owner, capability `cancel` = CancelTask of a task id in K, K0 = {t1},
//! always waits), `client` (subscribes once to t1 and reads its stream), the spec's `server`, `exec`, `cont` or
//! the port's `canceler`, `subh`, `store`, `mgr`, `drive1`/`drive2`, `hsend`, and `monitor`. Visible: `owner`,
//! `client` (+ `monitor` in verdict mode).
#[path = "../../adversary/adv.rs"]
mod adv;
#[path = "../../monitor/monitor.rs"]
mod monitor;
mod msgs;
mod port;
#[path = "../../spec/spec.rs"]
mod spec;

use monitor::Mode;
use msgs::{St, Wiring, M, TASK};
use std::process::ExitCode;
use std::sync::Arc;
use traceforge::thread::{self, JoinHandle, ThreadId};
use traceforge::{send_msg, send_msg_as, Visibility};

#[derive(Clone, Debug)]
struct Args {
    probe: bool,
    mode: Mode,
    exec: bool,
    cont: bool,
    k: usize,
}

fn parse(a: &[String]) -> Args {
    let f: Vec<&str> = a.first().map(|s| s.split(',').collect()).unwrap_or_default();
    if f.len() != 5 {
        eprintln!("usage: -- <port|probe>,<plain|assert|verdict>,<exec|idle>,<cont0|cont1>,<k>");
        std::process::exit(2);
    }
    Args {
        probe: f[0] == "probe",
        mode: match f[1] {
            "plain" => Mode::Plain,
            "assert" => Mode::Assert,
            "verdict" => Mode::Verdict,
            m => panic!("mode {m}"),
        },
        exec: match f[2] {
            "exec" => true,
            "idle" => false,
            s => panic!("scen {s}"),
        },
        cont: match f[3] {
            "cont0" => false,
            "cont1" => true,
            s => panic!("cont {s}"),
        },
        k: f[4].parse().unwrap(),
    }
}

fn client(main: ThreadId, vis_fin: bool) {
    let w = msgs::wiring(main);
    send_msg(w.subh, M::SubscribeReq { task: TASK.into() });
    loop {
        match traceforge::recv_msg_block::<M>() {
            M::Item(_) | M::ItemErr => {}
            M::End | M::SubErr | M::Quit => break,
            m => panic!("client: unexpected {m:?}"),
        }
    }
    if vis_fin {
        send_msg_as(w.monitor.unwrap(), Visibility::Invisible, M::NVisFin);
    }
}

fn owner(main: ThreadId, k: usize, vis_fin: bool) {
    let w = msgs::wiring(main);
    let front = w.canceler;
    adv::Adversary::new("Owner", k, adv::Knowledge::seed(&[TASK], &[]), true)
        .cap(adv::Action {
            name: "cancel",
            enabled: |kn| kn.has(adv::Type::Task),
            body: Box::new(move |kn| {
                let t = kn.pick(adv::Type::Task);
                send_msg(front, M::CancelReq { task: t });
                match traceforge::recv_msg_block::<M>() {
                    M::CancelOk(_) | M::CancelErr => {}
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
    let vis_fin = a.mode == Mode::Verdict;
    let mut later: Vec<JoinHandle<()>> = Vec::new(); // joined after the shutdown
    let mon: Option<ThreadId> = if a.mode != Mode::Plain {
        let (mode, n) = (a.mode, if spec_side { 1 } else { 2 });
        let h = named("monitor").spawn(move || monitor::monitor(mode, n, 2)).unwrap();
        let id = h.thread().id();
        later.push(h);
        Some(id)
    } else {
        None
    };
    let (k, scen_exec, cont) = (a.k, a.exec, a.cont);
    let mut first: Vec<JoinHandle<()>> = Vec::new(); // joined before the shutdown (port)
    let mut targets: Vec<ThreadId> = Vec::new();
    let w;
    let mut mgr_id = None;
    if spec_side {
        // the server is spawned first; exec and cont learn its id by closure
        let (tx_exec, srv);
        {
            let hs = named("server").spawn(move || {
                let exec: ThreadId = match traceforge::recv_tagged_msg_block_as::<_, M>(Visibility::Invisible, move |t, _| t == me) {
                    M::Init(w) => w.mgr.unwrap(), // the exec id travels in the `mgr` slot of a first Init
                    m => panic!("server: {m:?}"),
                };
                spec::server(me, exec, scen_exec, cont)
            });
            let h = hs.unwrap();
            srv = h.thread().id();
            later.push(h);
            let he = named("exec").spawn(move || spec::executor(srv)).unwrap();
            tx_exec = he.thread().id();
            later.push(he);
            if cont {
                later.push(named("cont").spawn(move || spec::cont(srv)).unwrap());
            }
        }
        let ow = named("owner").spawn(move || owner(me, k, vis_fin)).unwrap();
        let owid = ow.thread().id();
        later.push(ow);
        let cl = named("client").spawn(move || client(me, vis_fin)).unwrap();
        let clid = cl.thread().id();
        later.push(cl);
        w = Wiring { monitor: mon, owner: owid, client: clid, canceler: srv, subh: srv, store: None, mgr: None };
        let mut pre = w.clone();
        pre.mgr = Some(tx_exec);
        send_msg_as(srv, Visibility::Invisible, M::Init(pre));
        targets.extend([srv, owid, clid]);
    } else {
        let init = if scen_exec { St::Working } else { St::InputRequired };
        let st = named("store").spawn(move || port::store(me, init)).unwrap();
        let stid = st.thread().id();
        later.push(st);
        let mg = named("mgr").spawn(move || port::mgr(me, scen_exec, init)).unwrap();
        let mgid = mg.thread().id();
        mgr_id = Some(mgid);
        later.push(mg);
        let probe = a.probe;
        let sh = named("subh").spawn(move || port::subh(me, probe)).unwrap();
        let shid = sh.thread().id();
        later.push(sh);
        let ca = named("canceler").spawn(move || port::canceler(me)).unwrap();
        let caid = ca.thread().id();
        first.push(ca);
        if scen_exec {
            first.push(named("drive1").spawn(move || port::drive(stid, mgid, 1)).unwrap());
        }
        if cont {
            first.push(named("hsend").spawn(move || port::hsend(stid, mgid)).unwrap());
        }
        let ow = named("owner").spawn(move || owner(me, k, vis_fin)).unwrap();
        let owid = ow.thread().id();
        first.push(ow);
        let cl = named("client").spawn(move || client(me, vis_fin)).unwrap();
        let clid = cl.thread().id();
        later.push(cl);
        w = Wiring {
            monitor: mon,
            owner: owid,
            client: clid,
            canceler: caid,
            subh: shid,
            store: Some(stid),
            mgr: Some(mgid),
        };
        targets.extend([stid, mgid, shid, caid, owid, clid]);
    }
    for t in targets {
        send_msg_as(t, Visibility::Invisible, M::Init(w.clone()));
    }
    for h in first {
        let _ = h.join();
    }
    if let Some(m) = mgr_id {
        // every request handler and execution has returned
        send_msg(m, M::XShutdown);
    }
    for h in later {
        let _ = h.join();
    }
}

fn main() -> ExitCode {
    traceforge::conformance::register_value_hash::<M>();
    traceforge::program::main_with_model(
        traceforge::program::Program {
            visible: &|a| {
                let v: &[&str] =
                    if parse(a).mode == Mode::Verdict { &["owner", "client", "monitor"] } else { &["owner", "client"] };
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
