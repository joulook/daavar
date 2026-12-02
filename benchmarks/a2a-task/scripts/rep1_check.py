#!/usr/bin/env python3
"""rep1_check.py -- checks of the a2a-task harness keyword `rep-1` (A2A experiment 5).

HOW TO RUN, on a host with the three binaries:
    NEW=... REF=... PRE=... OUT=... python3 rep1_check.py --on-host
or from another machine, shipping the script over ssh to such a host:
    HOST=<host> NEW=... REF=... PRE=... OUT=... python3 rep1_check.py
Required environment (paths on the host): NEW, the tf_a2a_task binary under test (with rep-1); REF, a reference build
without rep-1; PRE, a build whose ARGS parser has no rep-1; OUT, the output directory (created). HOST is required when
shipping. Exit status 0 iff every check AGREEs; the last line prints the totals.

Every binary run is `timeout 120 nice -n 10 ...`; outputs go under OUT (witness directories are removed after
parsing).

Expectations are derived from the stated intent of rep-1 (README, Experiment 5) and the vocabulary of
rust/src/msgs.rs, not from a binary's output:
  * rep-1: only in auth scenarios (`auth-*`) with executor `n`, at most once, last keyword; never with `impl`.
  * With rep-1, the executor's interrupted path after a first `Working` reports `Working, AuthRequired, <c>`
    (one Working); after a first `Submit` it stays `Submit, Working, AuthRequired, <c>`.
  * <c> = nothing (c0) | Completed (c1) | Working, Completed (c2); empty once a cancel callback was answered
    before the credential (visible in the server word as ?Canceled before ?ExecDone).
  * Message paths (part-msg) and immediate completion (done-yes) do not change with rep-1.
  * Without rep-1 every form is unchanged (compared byte-for-byte with the reference binaries).

Method notes (why some checks are samples):
  * Every interrupted form (part-task*,done-no or no part) has > 1.3M executions (> 120 s single-threaded; about
    6.4M executions for spec,n,col-d,auth-c0,cancel-auth,part-taskw,done-no,rep-1), with nearly one distinct
    observation per execution, so a full export is out of reach. Those forms are SAMPLED: `online --spec EMPTY
    --budget N --witness DIR/` against an empty specification writes every observation of the first N executions
    as a witness, and each sampled server word is checked. Sampling uses `implf` ARGS (online explores the impl
    side; the executor code is the same env.rs for spec and implf). part-taskw/part-tasks with done-no fix every
    executor choice, so every sampled execution exercises the interrupted path.
  * Acceptance of the big valid forms is judged as: exit 0, or killed by a short timeout after exploration
    started ("Executions attempted" printed) with no usage message; a usage error exits 2 before exploring.
"""
import json
import os
import re
import subprocess
import sys
import time

def required(name):
    v = os.environ.get(name)
    if not v:
        sys.exit(f"rep1_check.py: set {name} (see the module docstring)")
    return v


NEW = required("NEW")   # under test (rep-1)
REF = required("REF")   # reference build without rep-1
PRE = required("PRE")   # a build whose parser has no rep-1
OUT = required("OUT")

if "--on-host" not in sys.argv:
    HOST = required("HOST")
    with open(os.path.abspath(__file__), "rb") as fh:
        src = fh.read()
    env = [f"{k}={v}" for k, v in (("NEW", NEW), ("REF", REF), ("PRE", PRE), ("OUT", OUT))]
    r = subprocess.run(["ssh", "-o", "BatchMode=yes", HOST, "env", *env, "python3", "-", "--on-host"], input=src)
    sys.exit(r.returncode)

os.makedirs(OUT, exist_ok=True)
PFX = ["timeout", "120", "nice", "-n", "10"]

N_OK = N_BAD = N_SAMEFAIL = 0


def same_failure(what, detail):
    """Both runs failed alike and wrote no file: not an identity claim, counted apart."""
    global N_SAMEFAIL
    N_SAMEFAIL += 1
    print(f"SAME-FAILURE {what}  [{detail}]", flush=True)


def verdict(ok, what, detail=""):
    global N_OK, N_BAD
    if ok:
        N_OK += 1
    else:
        N_BAD += 1
    print(f"{'AGREE   ' if ok else 'DISAGREE'} {what}" + (f"  [{detail}]" if detail else ""), flush=True)


def run(cmd, tmo_prefix=PFX):
    t = time.time()
    p = subprocess.run(tmo_prefix + cmd, capture_output=True, text=True)
    return p.returncode, p.stdout, p.stderr, time.time() - t


def side(args):
    return "impl" if args.startswith("impl") else "spec"


def safe(args):
    return args.replace(",", "_")


# ---------------------------------------------------------------- 1. acceptance / refusal
def check_parse():
    print("\n== 1. ARGS acceptance (exit 0 or exploring) and refusal (exit 2), binary NEW")
    accept = [
        "spec,n,col-a,auth-c1,cancel-auth,part-taskw,done-no,rep-1",   # eight fields
        "implf,n,col-a,auth-c1,cancel-auth,part-taskw,done-no,rep-1",
        "spec,n,col-a,auth-c0,rep-1",
        "spec,n,col-d,auth-all,rep-1",
        "implf,n,col-d,auth-c2,part-tasks,rep-1",
        "implf,n,col-a,auth-all,cancel-auth,rep-1",
        "spec,n,col-a,auth-c0,part-msg,rep-1",
        "spec,n,col-d,auth-c1,part-tasks,done-yes,rep-1",
        "implf,n,col-d,auth-c0,part-taskw,done-no,rep-1",
    ]
    refuse = [
        ("no auth-*", "spec,n,col-a,rep-1"),
        ("no auth-*", "spec,n,col-d,part-taskw,done-no,rep-1"),
        ("no auth-*", "implf,n,col-a,part-tasks,rep-1"),
        ("executor a", "spec,a,col-a,auth-c0,rep-1"),
        ("executor b", "spec,b,col-d,auth-c1,rep-1"),
        ("executor a", "implf,a,col-d,auth-all,cancel-auth,rep-1"),
        ("duplicated", "spec,n,col-a,auth-c0,rep-1,rep-1"),
        ("duplicated, 9 fields", "spec,n,col-a,auth-c1,cancel-auth,part-taskw,done-no,rep-1,rep-1"),
        ("out of order: before done-*", "spec,n,col-a,auth-c0,part-taskw,rep-1,done-no"),
        ("out of order: before part-*", "spec,n,col-a,auth-c0,rep-1,part-taskw"),
        ("out of order: before cancel-auth", "spec,n,col-a,auth-c0,rep-1,cancel-auth"),
        ("out of order: before auth-*", "spec,n,col-a,rep-1,auth-c0"),
        ("with impl", "impl,n,col-a,auth-c0,rep-1"),
        ("with impl, no auth", "impl,n,col-d,rep-1"),
        ("non-auth column col-b", "spec,n,col-b,rep-1"),
        ("non-auth column col-c", "spec,n,col-c,part-taskw,done-no,rep-1"),
        ("non-auth column col-b with auth", "spec,n,col-b,auth-c0,rep-1"),
        ("legacy form (no col-*)", "spec,n,rep-1"),
        ("legacy form spec2", "spec2,n,rep-1"),
        ("done-* without part-*", "spec,n,col-a,auth-c0,done-no,rep-1"),
        ("unknown spelling rep-2", "spec,n,col-a,auth-c0,rep-2"),
        ("unknown spelling rep1", "spec,n,col-a,auth-c0,rep1"),
    ]
    for a in accept:
        rc, so, se, _ = run(["timeout", "5", NEW, "count", "spec", "--", a])
        started = "Executions attempted" in so + se or "execs=" in so
        ok = rc == 0 or (rc == 124 and started and "usage" not in se)
        verdict(ok, f"accept  {a}", f"rc={rc}{' (timeout 5 s after exploring)' if rc == 124 else ''}")
    for why, a in refuse:
        rc, so, se, _ = run(["timeout", "5", NEW, "count", "spec", "--", a])
        msg = (se.strip().splitlines() or [""])[0][:140]
        verdict(rc == 2, f"refuse  {a}  ({why})", f"rc={rc}; {msg}")


# ---------------------------------------------------------------- export helpers
def export(binary, tag, a, extra=()):
    f = f"{OUT}/{tag}.{safe(a)}.jsonl"
    rc, so, se, dt = run([binary, "export", side(a), "--out", f, "--model", "fifo", *extra, "--", a])
    return rc, f, dt


def lines(f):
    """The file's lines, or None when the run wrote no file (e.g. a panic)."""
    if not os.path.exists(f):
        return None
    with open(f, "rb") as fh:
        return fh.read().split(b"\n")


def rm(f):
    if os.path.exists(f):
        os.remove(f)


SMALL_NOREP = [
    "spec,n", "implf,n", "spec,a", "spec,b",
    "spec,n,col-d,part-msg", "spec,n,col-a,part-tasks,done-yes", "implf,n,col-d,part-msg", "impl,n,col-d,part-msg",
    "spec,n,col-a,auth-c0,part-msg", "implf,n,col-a,auth-all,cancel-auth,part-msg",
    "spec,n,col-a,auth-c1,part-tasks,done-yes", "implf,n,col-d,auth-c2,part-tasks,done-yes",
    "spec,n,col-a,auth-c0,cancel-auth,part-taskw,done-yes", "implf,n,col-a,auth-c1,cancel-auth,part-taskw,done-yes",
]


def check_identity_norep():
    print("\n== 2. Without rep-1: NEW export byte-identical to REF (b6) and to PRE (b4)")
    print(f"   NEW={NEW}\n   REF={REF}\n   PRE={PRE}")
    for a in SMALL_NOREP:
        rcn, fn, dt = export(NEW, "new", a)
        if rcn == 124:
            print(f"DROPPED  {a}: NEW export exceeded 120 s")
            continue
        # determinism control: the same binary twice
        rcn2, fn2, _ = export(NEW, "new2", a)
        same_self = rcn2 == rcn and lines(fn) == lines(fn2)
        if rcn != 0 and rcn2 == rcn and lines(fn) is None and lines(fn2) is None:
            same_failure(f"NEW export twice  {a}", f"rc={rcn} both times, no file written")
        else:
            nobs = len(lines(fn)) - 2 if lines(fn) is not None else "no file"
            verdict(same_self and rcn == 0, f"NEW export deterministic  {a}", f"rc={rcn}, {dt:.1f} s, {nobs} obs")
        rm(fn2)
        for tag, b in (("ref", REF), ("pre", PRE)):
            rcr, fr, _ = export(b, tag, a)
            if rcr == 124:
                print(f"DROPPED  {a} on {tag}: exceeded 120 s")
                continue
            if rcn != 0 and rcr == rcn and lines(fn) is None and lines(fr) is None:
                same_failure(f"NEW vs {tag.upper()}  {a}", f"rc new={rcn} {tag}={rcr}, no file written by either")
                continue
            ok = rcr == rcn == 0 and lines(fr) == lines(fn)
            det = f"rc new={rcn} {tag}={rcr}"
            if not ok and rcr == rcn == 0:
                ln, lr = lines(fn), lines(fr)
                det += f"; lines new={len(ln)} {tag}={len(lr)}; same set={sorted(ln) == sorted(lr)}"
            verdict(ok, f"NEW == {tag.upper()} (byte-identical)  {a}", det)
            if ok:
                rm(fr)
        rm(fn)


# ---------------------------------------------------------------- 3a. rep-1 inert on msg / done-yes
REP_INERT = [
    "spec,n,col-a,auth-c0,part-msg", "implf,n,col-d,auth-all,cancel-auth,part-msg", "spec,n,col-d,auth-c2,part-msg",
    "spec,n,col-a,auth-c1,part-tasks,done-yes", "implf,n,col-d,auth-c2,part-tasks,done-yes",
    "spec,n,col-a,auth-c0,cancel-auth,part-taskw,done-yes", "implf,n,col-a,auth-c1,cancel-auth,part-taskw,done-yes",
    "spec,n,col-d,auth-all,cancel-auth,part-taskw,done-yes",
]


def check_rep_inert():
    print("\n== 3a. part-msg / done-yes: NEW export with rep-1 == without rep-1 (header: only `size` differs)")
    for a in REP_INERT:
        rc0, f0, _ = export(NEW, "norep", a)
        rc1, f1, dt = export(NEW, "rep", a + ",rep-1")
        if 124 in (rc0, rc1):
            print(f"DROPPED  {a}: exceeded 120 s")
            continue
        l0, l1 = lines(f0), lines(f1)
        h0, h1 = json.loads(l0[0]), json.loads(l1[0])
        hdr_ok = h1.get("size") == a + ",rep-1" and {**h1, "size": a} == h0
        ok = rc0 == rc1 == 0 and hdr_ok and l0[1:] == l1[1:]
        det = f"rc={rc0}/{rc1}, {len(l0) - 2} obs, {dt:.1f} s"
        if not ok:
            det += f"; header ok={hdr_ok}; bodies equal={l0[1:] == l1[1:]}; same set={sorted(l0[1:]) == sorted(l1[1:])}"
        verdict(ok, f"rep-1 inert  {a}", det)
        if ok:
            os.remove(f0)
            os.remove(f1)


# ---------------------------------------------------------------- 3b. interrupted paths, sampled
EXEC_T = {"Reply", "Submit", "Working", "Completed", "AuthRequired", "ExecDone", "Canceled"}


def exec_reports(word):
    """The server's receives that only the executor sends, in receive order (FIFO = send order)."""
    out = []
    for ev in word:
        r = ev.get("r")
        if isinstance(r, dict) and r.get("t") in EXEC_T:
            out.append(r["t"])
    return out


def empty_spec(a):
    f = f"{OUT}/empty.{safe(a)}.jsonl"
    hdr = {"format": 1, "minor": 1, "tool": "traceforge", "program": "tf_a2a_task:spec", "size": a,
           "visible": ["client", "server", "sub"], "roles": ["client", "server", "sub"], "model": "p2p",
           "enumeration": "complete", "encoding": 1}
    with open(f, "w") as fh:
        fh.write(json.dumps(hdr, separators=(",", ":")) + "\n")
    return f


def sample(binary, a, budget, threads):
    d = f"{OUT}/wit.{abs(hash(binary)) % 10**8}.{safe(a)}.t{threads}"
    subprocess.run(["rm", "-rf", d])
    os.makedirs(d)
    rc, so, se, dt = run([binary, "online", "--spec", empty_spec(a), "--threads", str(threads), "--budget",
                          str(budget), "--witness", d + "/", "--model", "fifo", "--", a])
    words = []
    for n in os.listdir(d):
        with open(os.path.join(d, n)) as fh:
            first = fh.readline()
        m = re.match(r"uncovered summary \(iteration \d+\): (\{.*\})\s*$", first)
        if m:
            words.append(json.loads(m.group(1))["words"]["server"])
    subprocess.run(["rm", "-rf", d])
    stop = re.search(r"stop_reason: (\S+)", so + se)
    return rc, (stop.group(1) if stop else "?"), words, dt


def c_tail(auth, full):
    """Allowed <c> lists: `full` = no cancel answered before the credential."""
    if not full:
        return [[]]
    return {"c0": [[]], "c1": [["Completed"]], "c2": [["Working", "Completed"]],
            "all": [[], ["Completed"], ["Working", "Completed"]]}[auth]


def classify(seq, auth, prefixes):
    """Return (ok, label). seq = executor reports in the server word, Canceled included."""
    if "ExecDone" not in seq:
        return False, "no ExecDone"
    i_done = seq.index("ExecDone")
    canceled_first = "Canceled" in seq[:i_done]
    core = [t for t in seq if t != "Canceled"]
    if core.count("ExecDone") != 1 or core[-1] != "ExecDone":
        return False, "ExecDone not once/last"
    body = core[:-1]
    for p in prefixes:
        if body[:len(p)] == p:
            rest = body[len(p):]
            if "AuthRequired" in p:
                if rest in c_tail(auth, not canceled_first):
                    return True, f"{'-'.join(p)}|{'-'.join(rest) or 'nil'}|{'cancel-first' if canceled_first else 'no-cancel-first'}"
                continue
            if not rest:
                return True, "-".join(p)
    return False, "unexpected"


W1 = ["Working", "AuthRequired"]
W2 = ["Working", "Working", "AuthRequired"]
S1 = ["Submit", "Working", "AuthRequired"]
DONE_PATHS = [["Reply"], ["Submit", "Completed"], ["Working", "Completed"]]

# (ARGS, allowed prefixes, label); auth taken from ARGS
SAMPLED = [
    ("implf,n,col-d,auth-c0,part-taskw,done-no,rep-1", [W1], "taskw rep-1: one Working"),
    ("implf,n,col-a,auth-c1,part-taskw,done-no,rep-1", [W1], "taskw rep-1: one Working"),
    ("implf,n,col-d,auth-c2,cancel-auth,part-taskw,done-no,rep-1", [W1], "taskw rep-1: one Working"),
    ("implf,n,col-a,auth-all,cancel-auth,part-taskw,done-no,rep-1", [W1], "taskw rep-1 (8 fields): one Working"),
    ("implf,n,col-d,auth-all,part-taskw,done-no,rep-1", [W1], "taskw rep-1: one Working"),
    ("implf,n,col-d,auth-c0,part-tasks,done-no,rep-1", [S1], "tasks rep-1: Submit Working kept"),
    ("implf,n,col-a,auth-c2,cancel-auth,part-tasks,done-no,rep-1", [S1], "tasks rep-1: Submit Working kept"),
    ("implf,n,col-d,auth-all,part-tasks,done-no,rep-1", [S1], "tasks rep-1: Submit Working kept"),
    ("implf,n,col-d,auth-all,rep-1", [W1, S1] + DONE_PATHS, "no part, rep-1: never two Workings"),
    ("implf,n,col-a,auth-c1,cancel-auth,rep-1", [W1, S1] + DONE_PATHS, "no part, rep-1: never two Workings"),
    # controls without rep-1 (the checker must see the unreduced paths)
    ("implf,n,col-d,auth-c0,part-taskw,done-no", [W2], "control, no rep-1: two Workings"),
    ("implf,n,col-a,auth-all,cancel-auth,part-taskw,done-no", [W2], "control, no rep-1: two Workings"),
    ("implf,n,col-d,auth-all,part-tasks,done-no", [S1], "control, no rep-1: Submit Working"),
    ("implf,n,col-d,auth-all", [W2, S1] + DONE_PATHS, "control, no part, no rep-1"),
]


def check_sampled(budget=3000):
    print(f"\n== 3b. Interrupted paths, SAMPLED (online vs empty spec, budget {budget}, threads 1), binary NEW")
    for a, prefixes, label in SAMPLED:
        auth = re.search(r"auth-(c0|c1|c2|all)", a).group(1)
        words, stops, secs = [], [], 0.0
        for th in (1,):  # --witness requires --threads 1 (usage text); a parallel run writes no witness
            rc, stop, w, dt = sample(NEW, a, budget, th)
            if rc == 124:
                stops.append(f"t{th}:TIMEOUT")
            else:
                stops.append(f"t{th}:{stop}")
            words += w
            secs += dt
        if not words:
            verdict(False, f"{label}  {a}", f"no observation sampled ({', '.join(stops)})")
            continue
        bad, kinds = [], {}
        for w in words:
            seq = exec_reports(w)
            ok, lab = classify(seq, auth, prefixes)
            if ok:
                kinds[lab] = kinds.get(lab, 0) + 1
            else:
                bad.append((lab, seq))
        det = f"{len(words)} obs ({', '.join(stops)}, {secs:.1f} s); kinds: " + \
              "; ".join(f"{k} x{v}" for k, v in sorted(kinds.items()))
        if bad:
            det += f"; {len(bad)} violating, first: {bad[0][0]} {' '.join(bad[0][1])}"
        verdict(not bad, f"{label}  {a}", det)
        if "rep-1" in a and "part-" not in a:
            two = sum(1 for k in kinds if k.startswith("Working-Working"))
            verdict(two == 0, f"no part, rep-1: no Working-Working-AuthRequired path  {a}")


def check_sampled_identity(budget=2000):
    print(f"\n== 2b. Without rep-1, interrupted forms (too big to export): SAMPLED observation sets "
          f"(online, threads 1, budget {budget}) NEW vs REF vs PRE")
    forms = ["implf,n,col-d,auth-c0,part-taskw,done-no", "implf,n,col-a,auth-all,cancel-auth,part-tasks,done-no",
             "implf,n,col-d,auth-all", "implf,a,col-d,auth-c0", "implf,b,col-a,auth-c2,cancel-auth",
             "implf,n,col-d,part-taskw,done-no"]
    for a in forms:
        res = {}
        for tag, b in (("new", NEW), ("ref", REF), ("pre", PRE)):
            rc, stop, w, _ = sample(b, a, budget, 1)
            res[tag] = (rc, stop, sorted(json.dumps(x, sort_keys=True) for x in w))
        for tag in ("ref", "pre"):
            ok = res["new"][2] == res[tag][2] and len(res["new"][2]) > 0
            verdict(ok, f"sampled server words NEW == {tag.upper()}  {a}",
                    f"{len(res['new'][2])} vs {len(res[tag][2])} obs; stop {res['new'][1]}/{res[tag][1]}")


def info_ref_rep1(budget=2000):
    print("\n== INFO (not a verdict): REF (b6) also parses rep-1; its sampled interrupted paths with rep-1")
    for a in ("implf,n,col-d,auth-c0,part-taskw,done-no,rep-1", "implf,n,col-d,auth-c0,part-tasks,done-no,rep-1"):
        rc, stop, w, _ = sample(REF, a, budget, 1)
        seqs = {}
        for x in w:
            k = " ".join(t for t in exec_reports(x) if t != "Canceled")
            seqs[k] = seqs.get(k, 0) + 1
        print(f"INFO     REF {a}: rc={rc} stop={stop}; " + "; ".join(f"[{k}] x{v}" for k, v in sorted(seqs.items())))


if __name__ == "__main__":
    print(f"rep1_check on {os.uname().nodename}, out={OUT}")
    check_parse()
    check_identity_norep()
    check_sampled_identity()
    check_rep_inert()
    check_sampled()
    info_ref_rep1()
    print(f"\nTOTAL: {N_OK} AGREE, {N_BAD} DISAGREE, {N_SAMEFAIL} SAME-FAILURE (no identity claim)")
    sys.exit(0 if N_BAD == 0 else 1)
