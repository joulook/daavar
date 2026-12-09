//! rmcp-timeout-cancel: one `tools/call` of an rmcp client with a request timeout, checked against the
//! MCP text under two readings of "believed to still be in-progress".
//! ARGS: `impl`, `fixed`, or `<spec|mutant1|mutant2|mutant3> <issued|in-progress>`. Bad arguments print a
//! `usage:` line on stderr and exit 2. Visible threads: `client`, `server`. Model: fifo.

mod env;
mod imp;
mod msgs;
mod spec;

use std::process::ExitCode;

use traceforge::thread::ThreadId;

const USAGE: &str = "usage: tf_rmcp_timeout_cancel count|export|online spec|impl [options] -- impl | fixed | <spec|mutant1|mutant2|mutant3> <issued|in-progress>";

#[derive(Clone, Copy, PartialEq)]
enum Which {
    Spec,
    Impl,
    Fixed,
    Mutant(u8),
}

/// The program and, for the specification and its mutants, whether the second clause is on.
fn parse(args: &[String]) -> (Which, bool) {
    let usage = |why: String| -> ! {
        eprintln!("rmcp-timeout-cancel: {why}");
        eprintln!("{USAGE}");
        std::process::exit(2)
    };
    // the driver passes the fields as one comma-separated argument
    let args: Vec<String> = args.iter().flat_map(|a| a.split(',')).map(str::to_string).collect();
    match args.as_slice() {
        [a] if a == "impl" => (Which::Impl, false),
        [a] if a == "fixed" => (Which::Fixed, false),
        [a, r] => {
            let which = match a.as_str() {
                "spec" => Which::Spec,
                "mutant1" => Which::Mutant(1),
                "mutant2" => Which::Mutant(2),
                "mutant3" => Which::Mutant(3),
                _ => usage(format!("unknown program {a:?}")),
            };
            let in_progress = match r.as_str() {
                "issued" => false,
                "in-progress" => true,
                _ => usage(format!("unknown reading {r:?}")),
            };
            (which, in_progress)
        }
        _ => usage(format!("bad arguments {args:?}")),
    }
}

fn client_of(args: &[String]) -> fn(ThreadId) {
    let (which, in_progress) = parse(args);
    macro_rules! pick {
        ($f:ident) => {
            if in_progress {
                spec::$f::<true> as fn(ThreadId)
            } else {
                spec::$f::<false>
            }
        };
    }
    match which {
        Which::Impl => imp::client::<false>,
        Which::Fixed => imp::client::<true>,
        Which::Spec => pick!(client),
        Which::Mutant(1) => pick!(client_mutant1),
        Which::Mutant(2) => pick!(client_mutant2),
        Which::Mutant(_) => pick!(client_mutant3),
    }
}

fn main() -> ExitCode {
    traceforge::program::main_with_model(
        traceforge::program::Program {
            visible: &|a| {
                parse(a);
                ["client", "server"].iter().map(|n| n.to_string()).collect()
            },
            spec: &|a| {
                if parse(a).0 != Which::Spec {
                    eprintln!("rmcp-timeout-cancel: the spec side takes `spec <reading>`\n{USAGE}");
                    std::process::exit(2)
                }
                env::entry(client_of(a))
            },
            imp: &|a| {
                if parse(a).0 == Which::Spec {
                    eprintln!("rmcp-timeout-cancel: the impl side takes `impl`, `fixed` or a mutant\n{USAGE}");
                    std::process::exit(2)
                }
                env::entry(client_of(a))
            },
        },
        traceforge::ConsType::FIFO,
    )
}
