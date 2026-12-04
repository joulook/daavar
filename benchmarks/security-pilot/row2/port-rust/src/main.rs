//! Security pilot, row 2 (catalogue row AT-10, session form): rmcp's Streamable HTTP session
//! close (HTTP DELETE) racing a `tools/call` in flight, with the client as the adversary (revoke,
//! delay; K = 2) and a monitor for "no write on session s after its close is acknowledged".
//!
//! Programs (one Must program per side, TraceForge's shared main):
//! * `spec`: the specification program (`../../spec/spec.rs`);
//! * `port`: rmcp at 2d777864 (`port.rs`);
//! * `portfix`: `port` with the proposed fix shape (`port.rs`, `fixed`).
//! Shared: the client-adversary and the tool (`../../adversary/client.rs`), the monitor
//! (`../../monitor/monitor.rs`), the messages (`msgs.rs`).
//!
//! ARGS: `<spec|port|portfix>[,mon][,k<K>][,c<C>][,p<P>][,s<S>]` (one comma-separated argument). The spec side always
//! runs `spec`; the impl side runs the program named (so `spec,mon` on the impl side is the
//! specification's monitor run). `mon`: notes on and the monitor asserting (run with
//! `--model causal` and `--assertions-as-err`); without it there are no notes and no monitor
//! (exports). `k<K>`: the adversary's bound (default 2). `c<C>`: the port's channel capacity
//! (default 16, rmcp's default; the specification's stream is unbounded). `p<P>`: the progress
//! notifications the tool sends and awaits before it waits for `Release` (default 1). `s<S>`: the
//! progress notifications it then sends from spawned tasks, not awaited (default 0; the native
//! test's tool is `c2,p2,s1`).
//!
//! Visible thread: `client`. Default model: fifo.

#[path = "../../adversary/client.rs"]
mod client;
#[path = "../../monitor/monitor.rs"]
mod monitor;
mod msgs;
mod port;
#[path = "../../spec/spec.rs"]
mod spec;

use std::process::ExitCode;
use std::sync::Arc;

use msgs::*;
use traceforge::program::Entry;
use traceforge::thread::{self, ThreadId};
use traceforge::{recv_tagged_msg_block, send_msg};

const USAGE: &str = "`<spec|port|portfix>[,mon][,k<K>][,c<C>][,p<P>][,s<S>]`";

fn usage(why: String) -> ! {
    eprintln!("security-pilot-row2: {why}\nusage: <bin> count|export|online spec|impl [options] -- {USAGE}");
    std::process::exit(2)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Prog {
    Spec,
    Port,
    PortFix,
}

fn parse(a: &[String]) -> (Prog, Args) {
    if a.len() != 1 {
        usage(format!("expected 1 argument, got {}", a.len()));
    }
    let f: Vec<&str> = a[0].split(',').collect();
    let p = match f[0] {
        "spec" => Prog::Spec,
        "port" => Prog::Port,
        "portfix" => Prog::PortFix,
        s => usage(format!("unknown program `{s}`")),
    };
    let mut args = Args { k: 2, mon: false, cap: 16, prog: 1, spawned: 0 };
    let num = |x: &str| -> u32 { x[1..].parse().unwrap_or_else(|_| usage(format!("bad number in `{x}`"))) };
    for x in &f[1..] {
        match *x {
            "mon" => args.mon = true,
            x if x.starts_with('k') => args.k = num(x),
            x if x.starts_with('c') && num(x) > 0 => args.cap = num(x) as usize,
            x if x.starts_with('p') => args.prog = num(x),
            // At most 63: the service's 64-slot sink proxy never binds (port.rs header).
            x if x.starts_with('s') && num(x) <= 63 => args.spawned = num(x),
            x => usage(format!("unknown option `{x}`")),
        }
    }
    (p, args)
}

/// The specification program: `server` spawns the tool, the stream endpoint and the client.
fn launch_spec(args: Args, mon: Option<ThreadId>) {
    let named = |n: &str| thread::Builder::new().name(n.to_string());
    let s = named("server")
        .spawn(move || {
            let me = thread::current().id();
            let named = |n: &str| thread::Builder::new().name(n.to_string());
            let h1 = named("handler1")
                .spawn(move || {
                    let init: M = recv_tagged_msg_block(move |tid, _| tid == me);
                    let M::InitTool { client } = init else { panic!("handler1: no Init") };
                    client::handler(me, client, args.prog, args.spawned)
                })
                .unwrap()
                .thread()
                .id();
            let sse = named("stream")
                .spawn(move || {
                    let init: M = recv_tagged_msg_block(move |tid, _| tid == me);
                    let M::InitTool { client } = init else { panic!("stream: no Init") };
                    client::stream(client, me, None, mon)
                })
                .unwrap()
                .thread()
                .id();
            let cl = named("client").spawn(move || client::client(me, sse, h1, args.k)).unwrap().thread().id();
            send_msg(h1, M::InitTool { client: cl });
            send_msg(sse, M::InitTool { client: cl });
            spec::server(cl, h1, sse, mon);
        })
        .unwrap();
    s.join().unwrap();
}

/// Runs `p`; with `mon`, first spawns the monitor (fins: spec 1 notifier, port 2).
fn run(p: Prog, args: Args) {
    let mon = if args.mon {
        let fins = if p == Prog::Spec { 1 } else { 2 };
        Some(
            thread::Builder::new()
                .name("monitor".to_string())
                .spawn(move || monitor::monitor(fins, true))
                .unwrap()
                .thread()
                .id(),
        )
    } else {
        None
    };
    match p {
        Prog::Spec => launch_spec(args, mon),
        Prog::Port => port::launch(args, mon, false),
        Prog::PortFix => port::launch(args, mon, true),
    }
}

fn entry(p: Prog, args: Args) -> Entry {
    Arc::new(move || run(p, args))
}

fn main() -> ExitCode {
    traceforge::program::main_with_model(
        traceforge::program::Program {
            visible: &|_| vec!["client".to_string()],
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
