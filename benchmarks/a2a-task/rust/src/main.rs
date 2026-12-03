//! A2A task benchmark: one task, one stream, a cancel racing the task's completion, then a read
//! (and optionally a second cancel), as Must programs run by TraceForge's shared main
//! (`traceforge::program`).
//!
//! * spec: the specification program, from the A2A specification at
//!   a2aproject/A2A 5f931b8a25fe66789f987ec4a55fc16ee9fe41ee (`spec.rs`);
//! * impl: the a2a-rs server core at a2aproject/a2a-rs 700a6a28eb001f6fc32bc9446078ff87bdd18c6c,
//!   rewritten (`imp.rs`);
//! * implf: the same core with the two proposed fixes applied (task-first stream and
//!   message-stream close), rewritten (`imp_fixed.rs`).
//!
//! Both run the same client and executor (`env.rs`) and the same messages (`msgs.rs`).
//!
//! ARGS: `<spec|impl|spec2|impl2>,<a|b|n>[,recancel]` (one comma-separated argument); `spec2`/`impl2`
//! select the delegation scenario (client, serverA, execA, serverB, execB; no recancel), and
//! `spec2g`/`impl2g` the same with the gated delegation contract (execA cancels downstream only
//! after the downstream `Status{Working}`); `implf`/`impl2f`/`impl2gf` run the fixed SDK
//! (`imp_fixed.rs`) in place of `impl`/`impl2`/`impl2g`, with the same second and third fields;
//! `mutant<n>` (n = 1..4)
//! runs a deliberately wrong one-server program on the impl side (`count impl -- mutant1,a`).
//! * `a`: the executor hands the task over before reporting `working`; `b`: it reports
//!   `working` first; `n`: the executor is the agent's model as a nondeterministic procedure
//!   (`env::call_llm`): a plain Message, or a task reported in any of the scripted ways;
//! * `recancel`: after the read, the client cancels the terminal task again.
//!
//! Experiment 4 (VOCAB-4 §2): `<spec|impl|implf>,<a|b|n>,col-<a|b|c|d>[,part-<msg|tasks|taskw>[,done-<yes|no>]]`
//! selects column A-D (a subscriber `sub`, visible, next to `client` and `server`; no recancel);
//! `part-*` (with `n` only) fixes the executor's first choice (`msg` the Message, `tasks` a task
//! with `Submit` first, `taskw` a task with `Working` first) and `done-*` (with `part-tasks` or
//! `part-taskw` only) its `Completed`-at-once choice. Every other form is column `Old` (no `sub`).
//!
//! Experiment 5 (the experiment-5 vocabulary §2): `<spec|implf>,<a|b|n>,col-<a|d>,auth-<c0|c1|c2|all>[,cancel-auth][,part-…][,done-…]`
//! selects an auth scenario (the executor's branch (c) and the unobserved `authority`); `cancel-auth`
//! moves the client's cancel trigger to `Status{1,t1,AuthRequired,false}`. The fields after `col-*`
//! are keywords, each at most once and in this order: `auth-*`, `cancel-auth`, `part-*`, `done-*`;
//! without `auth-*` the accepted forms and their meaning are experiment 4's.
//!
//! Experiment 5 reduced cells: `rep-1` (after `done-*`). Experiment 6 (the experiment-6 design): after `done-*`
//! the keywords `rep-0` | `rep-1`, `cancel-between`, `sub-2`, `fix668`, `union`, each at most once and
//! in this order. `rep-0` (auth, `part-tasks`): the interrupted path is `Submit, AuthRequired`;
//! `sub-2` (auth, so `col-a`/`col-d`): the second subscriber `sub6` on stream 6 (visible);
//! `cancel-between` (only in the design's cell: `col-a`, `auth-c0`, no `cancel-auth`, `part-tasks`,
//! `done-no`, `rep-0`, `sub-2`): G6's gated client, and M22-E6 in `spec`; `fix668` (with `cancel-between`): the
//! `implf` side runs the fixed between-turns release (`spec` ignores it); `union` (with
//! `cancel-between`): the `spec` side runs the labelled acceptance union of §6 (`implf` ignores it).
//! E6's cell: `<spec|implf>,n,col-a,auth-c0,part-tasks,done-no,rep-0,cancel-between,sub-2`.
//!
//! The first field names the side the arguments are meant for; it is checked against nothing
//! (the shared main's subcommand chooses the side), so one ARGS string serves both sides.
//!
//! Bad arguments print the reason and a `usage:` line on stderr and exit 2 (no panic).
//!
//! Visible threads: `client`, `server` (and `sub` in columns A-D, also `sub6` with `sub-2`; `serverA`, `serverB` in place of
//! `server` with delegation). Model: fifo by default.
//! Example: `<bin> count spec --model fifo -- spec,a`.

mod env;
mod imp;
mod imp_fixed;
mod msgs;
mod mutants;
mod spec;

use std::process::ExitCode;

use msgs::{Args, AuthArg, Column, Done, Part};

const PROGRAM: &str = "a2a-task";
const USAGE: &str = "`<spec|impl|implf|spec2|impl2|impl2f|spec2g|impl2g|impl2gf|mutant<n>>,<a|b|n>[,recancel|local|deleg|delegmsg|delegtask[-<s|w>[<c|w>]]]` or `<spec|impl|implf>,<a|b|n>,col-<a|b|c|d>[,part-<msg|tasks|taskw>[,done-<yes|no>]]` or `<spec|implf>,<a|b|n>,col-<a|d>,auth-<c0|c1|c2|all>[,cancel-auth][,part-<msg|tasks|taskw>[,done-<yes|no>]][,rep-0|rep-1][,cancel-between][,sub-2][,fix668][,union]`";

/// Reports a bad argument: the reason and the usage line on stderr, exit 2 (the usage convention:
/// a program never panics on its arguments).
fn usage(why: String) -> ! {
    eprintln!("{PROGRAM}: {why}\nusage: <bin> count|export|online spec|impl [options] -- {USAGE}");
    std::process::exit(2)
}

fn parse(args: &[String]) -> Args {
    if args.len() != 1 {
        usage(format!("expected 1 argument, got {} ({args:?})", args.len()));
    }
    let f: Vec<&str> = args[0].split(',').collect();
    // Experiment 4: a third field `col-*` selects a column; then optionally `part-*`, `done-*`.
    // Experiment 5: before them, optionally `auth-*` and then `cancel-auth` (keywords, in this order).
    let column = match f.get(2) {
        Some(&"col-a") => Column::A,
        Some(&"col-b") => Column::B,
        Some(&"col-c") => Column::C,
        Some(&"col-d") => Column::D,
        _ => Column::Old,
    };
    if column == Column::Old && !(2..=3).contains(&f.len()) {
        usage(format!("expected 2 or 3 fields in `{}`", args[0]));
    }
    if column != Column::Old {
        // Three fixed fields, then at most one each of auth-*, cancel-auth, part-*, done-*,
        // rep-0|rep-1, cancel-between, sub-2, fix668, union (experiment 6: 12, was 8).
        if f.len() > 12 {
            usage(format!("expected at most 12 fields in `{}`", args[0]));
        }
        if !matches!(f[0], "spec" | "impl" | "implf") {
            usage(format!("`{}` runs with `spec`, `impl` or `implf` only", f[2]));
        }
        let v = f[1];
        if !matches!(v, "a" | "b" | "n") {
            usage(format!("unknown variant `{v}`"));
        }
        // Keyword fields after `col-*`, each at most once, in the order `auth-*`, `cancel-auth`,
        // `part-*`, `done-*` (`stage` = the next allowed position).
        let (mut auth, mut cancel_auth, mut part, mut done) = (AuthArg::Off, false, Part::All, Done::Any);
        let (mut rep1, mut rep0, mut cancel_between, mut sub2, mut fix668, mut union) = (false, false, false, false, false, false);
        let (mut part_field, mut done_field) = ("", "");
        let mut stage = 0;
        for &x in &f[3..] {
            let (k, at) = match x {
                "auth-c0" | "auth-c1" | "auth-c2" | "auth-all" => (0, x),
                "cancel-auth" => (1, x),
                "part-msg" | "part-tasks" | "part-taskw" => (2, x),
                "done-yes" | "done-no" => (3, x),
                "rep-1" | "rep-0" => (4, x),
                "cancel-between" => (5, x),
                "sub-2" => (6, x),
                "fix668" => (7, x),
                "union" => (8, x),
                _ => usage(format!("unknown option `{x}`")),
            };
            if k < stage {
                usage(format!(
                    "`{at}` out of place in `{}` (order: auth-*, cancel-auth, part-*, done-*, rep-0|rep-1, cancel-between, sub-2, fix668, union)",
                    args[0]
                ));
            }
            stage = k + 1;
            match x {
                "auth-c0" => auth = AuthArg::C0,
                "auth-c1" => auth = AuthArg::C1,
                "auth-c2" => auth = AuthArg::C2,
                "auth-all" => auth = AuthArg::All,
                "cancel-auth" => cancel_auth = true,
                "part-msg" => part = Part::Msg,
                "part-tasks" => part = Part::TaskS,
                "part-taskw" => part = Part::TaskW,
                "done-yes" => done = Done::Yes,
                "done-no" => done = Done::No,
                "rep-1" => rep1 = true,
                "rep-0" => rep0 = true,
                "cancel-between" => cancel_between = true,
                "sub-2" => sub2 = true,
                "fix668" => fix668 = true,
                _ => union = true,
            }
            if k == 2 {
                part_field = x;
            }
            if k == 3 {
                done_field = x;
            }
        }
        if part != Part::All && v != "n" {
            usage(format!("`{part_field}` splits the executor `n` only"));
        }
        if done != Done::Any && !matches!(part, Part::TaskS | Part::TaskW) {
            usage(format!("`{done_field}` splits `part-tasks` or `part-taskw` only"));
        }
        if cancel_auth && !auth.on() {
            usage(format!("`cancel-auth` needs an `auth-*` field in `{}`", args[0]));
        }
        // Experiment 6: column C's resubscription is stream 6, so no second subscriber there.
        if sub2 && column == Column::C {
            usage(format!("`sub-2` cannot run in `col-c` (column C's resubscription uses stream 6) in `{}`", args[0]));
        }
        if auth.on() && !matches!(column, Column::A | Column::D) {
            usage(format!("`auth-*` runs in columns `col-a` and `col-d` only (`{}`)", f[2]));
        }
        if rep1 && !(auth.on() && v == "n") {
            usage(format!("`rep-1` needs an `auth-*` field and the executor `n` in `{}`", args[0]));
        }
        if auth.on() && f[0] == "impl" {
            usage("`auth-*` runs with `spec` or `implf` only (`impl` has no subscribe handling)".to_string());
        }
        // Experiment 6 (the experiment-6 design §§1, 5).
        if rep0 && !(auth.on() && part == Part::TaskS) {
            usage(format!("`rep-0` needs an `auth-*` field and `part-tasks` in `{}`", args[0]));
        }
        if sub2 && !auth.on() {
            usage(format!("`sub-2` needs an `auth-*` field in `{}`", args[0]));
        }
        if cancel_between
            && !(sub2
                && column == Column::A
                && auth == AuthArg::C0
                && !cancel_auth
                && part == Part::TaskS
                && done == Done::No
                && rep0)
        {
            // M22-E6 is scoped to the experiment-6 cell and its §6 variants only, and the gate shares
            // the keyword: `cancel-between` is refused everywhere else.
            usage(format!(
                "`cancel-between` runs only in the experiment-6 cell (`col-a`, `auth-c0`, no `cancel-auth`, `part-tasks`, `done-no`, `rep-0`, `sub-2`) in `{}`",
                args[0]
            ));
        }
        if (fix668 || union) && !cancel_between {
            usage(format!("`fix668` and `union` need `cancel-between` in `{}`", args[0]));
        }
        let llm = v == "n";
        let task_first = v != "b";
        return Args {
            task_first,
            recancel: false,
            delegation: false,
            mutant: 0,
            gated: false,
            llm,
            split: 0,
            b_kind: 0,
            b_cont: 0,
            column,
            part,
            done,
            auth,
            cancel_auth,
            rep1,
            rep0,
            cancel_between,
            sub2,
            fix668,
            union,
        };
    }
    let mut mutant = 0u8;
    let gated = matches!(f[0], "spec2g" | "impl2g" | "impl2gf");
    let delegation = match f[0] {
        "spec" | "impl" | "implf" => false,
        "spec2" | "impl2" | "spec2g" | "impl2g" | "impl2f" | "impl2gf" => true,
        s if s.starts_with("mutant") => {
            mutant = s[6..].parse().unwrap_or_else(|_| usage(format!("bad mutant `{s}`")));
            false
        }
        s => usage(format!("unknown side `{s}`")),
    };
    let llm = f[1] == "n";
    let task_first = match f[1] {
        "a" | "n" => true,
        "b" => false,
        v => usage(format!("unknown variant `{v}`")),
    };
    let (recancel, split) = match f.get(2) {
        None => (false, 0),
        Some(&"recancel") => (true, 0),
        Some(&"local") => (false, 1),
        Some(&"deleg") => (false, 2),
        Some(&"delegmsg") => (false, 3),
        Some(x) if x.starts_with("delegtask") => (false, 4),
        Some(x) => usage(format!("unknown option `{x}`")),
    };
    if split > 0 && !(delegation && f[1] == "n") {
        usage(format!("`{}` splits the delegation scenario with `n` only", f[2]));
    }
    if delegation && recancel {
        usage("no recancel in the delegation scenario".to_string());
    }
    // B's task branch: `delegtask-<k>[<c>]`, k = s (Submit first) or w (Working first), c = c
    // (Completed at once) or w (Working, then Completed or nothing more).
    let (mut b_kind, mut b_cont) = (0u8, 0u8);
    if let Some(x) = f.get(2).and_then(|x| x.strip_prefix("delegtask")) {
        let r: Vec<char> = x.strip_prefix('-').unwrap_or(x).chars().collect();
        if !x.is_empty() && (r.is_empty() || r.len() > 2 || !x.starts_with('-')) {
            usage(format!("bad split `{}`", f[2]));
        }
        let pick = |c: char| match c {
            's' | 'c' => 1u8,
            'w' => 2,
            _ => usage(format!("bad split `{}`", f[2])),
        };
        if let Some(&c) = r.first() {
            if c == 'c' {
                usage(format!("bad split `{}`", f[2]));
            }
            b_kind = pick(c);
        }
        if let Some(&c) = r.get(1) {
            if c == 's' {
                usage(format!("bad split `{}`", f[2]));
            }
            b_cont = pick(c);
        }
    }
    Args {
        task_first,
        recancel,
        delegation,
        mutant,
        gated,
        llm,
        split,
        b_kind,
        b_cont,
        column: Column::Old,
        part: Part::All,
        done: Done::Any,
        auth: AuthArg::Off,
        cancel_auth: false,
        rep1: false,
        rep0: false,
        cancel_between: false,
        sub2: false,
        fix668: false,
        union: false,
    }
}

/// The first field selects the fixed SDK (`implf`, `impl2f`, `impl2gf`); `parse` checks the rest.
fn fixed(args: &[String]) -> bool {
    matches!(args[0].split(',').next(), Some("implf" | "impl2f" | "impl2gf"))
}

fn main() -> ExitCode {
    // The payload types' hashes split the export index's chains by value (traceforge
    // `register_value_hash`); without them every signature of one shape shares a chain.
    traceforge::conformance::register_value_hash::<msgs::ToServer>();
    traceforge::conformance::register_value_hash::<msgs::ToClient>();
    traceforge::program::main_with_model(
        traceforge::program::Program {
            visible: &|a| {
                let p = parse(a);
                let names: &[&str] = if p.delegation {
                    &["client", "serverA", "serverB"]
                } else if p.column != Column::Old && p.sub2 {
                    // Experiment 6: the second subscriber.
                    &["client", "server", "sub", "sub6"]
                } else if p.column != Column::Old {
                    &["client", "server", "sub"]
                } else {
                    &["client", "server"]
                };
                names.iter().map(|n| n.to_string()).collect()
            },
            spec: &|a| env::entry(parse(a), spec::run),
            imp: &|a| {
                let p = parse(a);
                // On the impl side both forms used to panic during the exploration (`mutants.rs`
                // `server_n` and its `Reply` arm), so they are argument errors there; the spec side
                // ignores the mutant number and runs `spec::run` as before.
                if p.mutant > 4 {
                    usage(format!("unknown mutant `{}` (mutant1 to mutant4)", a[0].split(',').next().unwrap_or("")));
                }
                if p.mutant > 0 && p.llm {
                    usage("the mutants run with the fixed executor scripts only (variant a or b)".to_string());
                }
                if p.mutant > 0 {
                    env::entry(p, mutants::run)
                } else if fixed(a) {
                    env::entry(p, imp_fixed::run)
                } else {
                    env::entry(p, imp::run)
                }
            },
        },
        traceforge::ConsType::FIFO,
    )
}
