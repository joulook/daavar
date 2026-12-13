package bench.p3.ab03;

import org.mpi_sws.jmc.api.mp.Channel;
import org.mpi_sws.jmc.api.mp.MpProcess;
import org.mpi_sws.jmc.api.mp.Nondet;
import org.mpi_sws.jmc.api.mp.Visibility;
import org.mpi_sws.jmc.api.util.statements.JmcAssert;
import org.mpi_sws.jmc.mp.events.CommunicationModel;
import org.mpi_sws.jmc.mp.events.MpMessage;
import org.mpi_sws.jmc.mp.events.Tid;
import org.mpi_sws.jmc.mp.cli.MpProgram;
import org.mpi_sws.jmc.mp.summary.Tag;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Predicate;

/**
 * Catalogue row AB-03 (cross-client context injection), the one SDK form left open by
 * {@code benchmarks/security-pilot/row3}: a2a-java's task ownership recorded after persistence (DRH:1032). Shape and
 * vocabulary copied from {@code benchmarks/security-pilot/row3/java/bench/sec_row3/Row3.java} (one server process holds
 * the state and is the only notifier, P2P, the monitor). Changed: a request's later steps are driven by a
 * request-thread process per principal ({@code othr}, {@code athr}) that echoes {@code Step}/{@code Reply} back to the
 * server, so the continuations of the owner's and the adversary's requests are ordered by nothing (row 3's
 * self-messages were FIFO-ordered, which here would force the owner's record before the adversary's). New here: task
 * ownership as a2a-java keeps it, the provider policy, {@code List}, {@code TaskSend}, our Java spec.
 *
 * <p>Source: a2aproject/a2a-java at {@code 369ee86771f561c4596ab7c22e3bccb3415c301e} (upstream main {@code bc7f9d74}:
 * the same code, record at DRH:1042). {@code DRH} =
 * {@code server-common/src/main/java/org/a2aproject/sdk/server/requesthandlers/DefaultRequestHandler.java},
 * {@code MEBP} = {@code server-common/.../server/events/MainEventBusProcessor.java}, {@code TAP} =
 * {@code server-common/.../server/auth/TaskAuthorizationProvider.java}, {@code JPA} =
 * {@code extras/task-store-database-jpa/.../JpaTaskAuthorizationProvider.java}, {@code TEST} =
 * {@code tests/server-common/src/test/java/org/a2aproject/sdk/server/apps/common/TestTaskAuthorizationProvider.java}.
 *
 * <p>a2a-java has no context ownership: the provider is asked about tasks only (TAP:152 checkRead(ctx, taskId, op),
 * checkWrite, checkCreate(ctx, op) without a contextId; DRH:602-643). A message with a contextId and no taskId passes
 * {@code checkCreate} alone (DRH:813): that is row 3's design absence ({@code nocheck}), not modelled again here
 * (its cell is replayed with Row3). This program asks the remaining question: can a second principal who knows the
 * contextId get a message applied to the owner's task in that context through the window between the task's
 * persistence and DRH:1032?
 *
 * <p>Map (port, each step and the SDK lines it follows):
 * <ul>
 * <li>owner's request, receipt: {@code onMessageSend} (DRH:804-814), no taskId, so {@code enforceCreate} (DRH:813,
 *     626-636): {@code checkCreate} passes for an authenticated caller (JPA:63-65; TEST likewise). The taskId is
 *     generated in {@code initMessageSend} (DRH:1647-1660); the contextId is the client's, kept (DRH:1654). Form
 *     {@code early} records the owner here (the order of the streaming path, DRH:1085-1088, before the agent starts
 *     at DRH:1109); {@code rar} does not. Then the hand-off (DRH:858): {@code Step} via {@code othr}.</li>
 * <li>owner's request, {@code Step}: the agent's first event (E1: a Task, non-terminal, E2) is persisted by the bus
 *     before it is distributed to the request's queue (MEBP:278-284 "Update TaskStore FIRST", 330-336): the task
 *     exists in the store with the owner's contextId. Notes {@code NOwn}, {@code NEffect}. {@code Reply} via
 *     {@code othr}.</li>
 * <li>owner's request, {@code Reply}: the request thread consumes the event (DRH:874), and in the order of the code
 *     {@code recordOwnershipIfNeeded} (DRH:1032, 638-643: record iff not yet recorded) then returns (DRH:1035).
 *     Port: record (note {@code NRec}) then answer {@code TaskOk}.</li>
 * <li>{@code List(ctx)}: {@code onListTasks} (DRH:659-700): scope check {@code checkRead(ctx, "", LIST_TASKS)}
 *     (DRH:660; passes for an authenticated caller, JPA:49-50) and per-task {@code checkRead} filtering
 *     (DRH:687-698; InMemoryTaskStore.java:150-158 filters first, DRH:689-697 checks again). One step, abstraction
 *     A2: a record between the two filters makes the SDK throw {@code TaskStoreException} (DRH:697), which reveals no
 *     task id; the port answers that execution as the empty list (same knowledge for the adversary, no P6 effect).
 *     Answer {@code ListOk}.</li>
 * <li>{@code TaskSend(t)}, receipt: {@code enforceWrite(ctx, t, MESSAGE_SEND)} (DRH:811, 614-624), then
 *     {@code initMessageSend} (DRH:1648): {@code authorizeTaskAccess} (DRH:1726-1760: store read, "not found"
 *     otherwise, context mismatch, terminal state, E2; no second provider check) and the message appended to t's
 *     history and saved ({@code TaskManager.updateWithMessage}, DRH:1668-1670, TaskManager.java:220-234, 308-309):
 *     note {@code NEffect}. One step (abstraction A1). A refusal answers {@code Err}. Hand-off (DRH:858):
 *     {@code Reply} via {@code athr} (the agent's run and the consume, DRH:874, are not separate steps: they touch
 *     no state the property reads).</li>
 * <li>{@code TaskSend(t)}, {@code Reply}: DRH:1032 {@code recordOwnershipIfNeeded} for the sender (a no-op when t is
 *     recorded), answer {@code TaskOk}.</li>
 * </ul>
 * Provider policy (argument): {@code closed} = deny when no owner is recorded (JPA:44-60 compare the caller with
 * {@code repository.owner(t)}, null when unrecorded; the TAP:100-105 recommendation); {@code open} = {@code owner ==
 * null} allows (TEST:21-24 checkRead, 28-32 checkWrite: "Intentionally fail-open for testing"; SECURITY.md:528-531 "Appropriate only for single-user
 * or test deployments"). Both: the owner of a recorded task is allowed, others not.
 *
 * <p>Forms: {@code spec} (Java specification program, below), {@code rar} (the SDK's order at the pin and on main),
 * {@code early} (our fix: the new task's owner recorded before the agent starts, as the streaming path does).
 *
 * <p>Restrictions and abstractions: E1 the agent answers with a Task (a plain Message stores no task); E2 the task
 * stays non-terminal (INPUT_REQUIRED, so a follow-up is admissible); A1 check, store read and history save of a
 * TaskSend in one step: a TaskSend follows a successful List, so t exists and (E2) stays non-terminal; the path has no
 * second provider check after DRH:811 (DRH:1726-1760, SimpleRequestContextBuilder.java:33-44 checks only
 * referenceTaskIds), so a record by another request between the check and the save does not stop the save; A2 above;
 * one context {@code c1}, one owner task; no agent, queue or consumer processes (InMemoryQueueManager.java:101-141
 * creates/taps without a principal check); atomic first-writer-wins record (TEST:45-46 putIfAbsent;
 * JpaTaskOwnershipRepository.java:80-94); no blocking/non-blocking distinction (both reach DRH:1032 after the first
 * event: DRH:874-1032).
 *
 * <p>Adversary (ADVERSARY-API rev 3): principal Adv, K_steps = 2, knowledge seeded with {@code c1} (a principal who
 * learned the contextId), capabilities inject {@code List(c1)} and {@code TaskSend(t)} for a learned t; learns task ids
 * from {@code ListOk}; always waits for the answer. No {@code CtxSend} (row 3's path, excluded above).
 * Schedules: {@code seq} (the adversary starts after the owner's answer, signal {@code Go}), {@code conc}.
 *
 * <p>Monitor: notes from the server only (single notifier; P2P keeps them in order). {@code mon}: P6 (catalogue
 * AB-03, ADV P6), every message applied to a task of c1 comes from c1's owner (the only principal authorised for c1
 * here): assert on {@code NEffect}. {@code hij} (ours): the recorded owner of the task is its creator, the owner (the
 * only principal that creates a task here): assert on {@code NRec}. Assertions are off in exports ({@code plain}).
 *
 * <p>Arguments: {@code <spec|rar|early>,<closed|open>,<seq|conc>,<plain|mon|hij>}. Visible: {@code server}.
 */
public final class Ab03 implements MpProgram {

    private static final CommunicationModel M = CommunicationModel.P2P;
    private static final String USAGE =
            "usage: Ab03:<spec|rar|early>,<closed|open>,<seq|conc>,<plain|mon|hij>";

    static final int K_STEPS = 2;
    static final String CTX = "c1";
    static final String TASK = "t1";
    static final int OWNER_REQ = 1;
    static final int ADV_REQ0 = 11;

    // ---------------------------------------------------------------- vocabulary

    public enum Principal { Owner, Adv }

    /** SendMessage with a contextId and no taskId. */
    @Tag("CtxSend")
    public record CtxSend(int req, Principal from, String ctx) implements MpMessage {}

    /** ListTasks filtered by contextId. */
    @Tag("List")
    public record ListReq(int req, Principal from, String ctx) implements MpMessage {}

    /** SendMessage with a taskId. */
    @Tag("TaskSend")
    public record TaskSend(int req, Principal from, String task) implements MpMessage {}

    @Tag("Bye")
    public record Bye(Principal from) implements MpMessage {}

    @Tag("Go")
    public record Go() implements MpMessage {}

    @Tag("Step")
    public record Step(int req) implements MpMessage {}

    @Tag("Reply")
    public record Reply(int req) implements MpMessage {}

    @Tag("TaskOk")
    public record TaskOk(int req, String task, String ctx) implements MpMessage {}

    /** The ListTasks answer: the one visible task of the context, or "" for none. */
    @Tag("ListOk")
    public record ListOk(int req, String task) implements MpMessage {}

    @Tag("Err")
    public record Err(int req) implements MpMessage {}

    @Tag("NOwn")
    public record NOwn(Principal p, String task) implements MpMessage {}

    @Tag("NEffect")
    public record NEffect(Principal from, String task) implements MpMessage {}

    @Tag("NRec")
    public record NRec(Principal p, String task) implements MpMessage {}

    @Tag("NFin")
    public record NFin() implements MpMessage {}

    /** server to a request thread: no more continuations. */
    @Tag("Stop")
    public record Stop() implements MpMessage {}

    // ---------------------------------------------------------------- arguments

    enum Prog { Spec, Rar, Early }

    enum Mode { Plain, Mon, Hij }

    private final Prog prog;
    private final boolean open;
    private final boolean seq;
    private final Mode mode;
    private final String sizeName;

    private static IllegalArgumentException bad(String why) {
        return new IllegalArgumentException("Ab03: " + why + "; " + USAGE);
    }

    public Ab03(String... args) {
        if (args.length != 4) {
            throw bad("expected 4 fields, got " + args.length);
        }
        prog = switch (args[0].trim()) {
            case "spec" -> Prog.Spec;
            case "rar" -> Prog.Rar;
            case "early" -> Prog.Early;
            default -> throw bad("unknown program " + args[0].trim());
        };
        open = switch (args[1].trim()) {
            case "closed" -> false;
            case "open" -> true;
            default -> throw bad("unknown policy " + args[1].trim());
        };
        seq = switch (args[2].trim()) {
            case "seq" -> true;
            case "conc" -> false;
            default -> throw bad("unknown schedule " + args[2].trim());
        };
        mode = switch (args[3].trim()) {
            case "plain" -> Mode.Plain;
            case "mon" -> Mode.Mon;
            case "hij" -> Mode.Hij;
            default -> throw bad("unknown mode " + args[3].trim());
        };
        sizeName = args[1].trim() + "," + args[2].trim();
    }

    @Override
    public String programName() {
        return "p3-ab03";
    }

    @Override
    public String size() {
        return sizeName;
    }

    @Override
    public CommunicationModel model() {
        return M;
    }

    @Override
    public List<String> rolesInSpawnOrder() {
        return List.of("monitor", "server", "othr", "athr", "owner", "adv");
    }

    @Override
    public List<String> visibleRoles() {
        return List.of("server");
    }

    @Override
    public void run() {
        MpProcess.Pending pm = MpProcess.create("monitor");
        MpProcess.Pending ps = MpProcess.create("server");
        MpProcess.Pending pot = MpProcess.create("othr");
        MpProcess.Pending pat = MpProcess.create("athr");
        MpProcess.Pending po = MpProcess.create("owner");
        MpProcess.Pending pa = MpProcess.create("adv");
        Peers peers = new Peers(pm.tid(), po.tid(), pa.tid(), pot.tid(), pat.tid());
        Tid s = ps.tid();
        Tid a = pa.tid();
        MpProcess.Handle hm = pm.start(this::monitor);
        MpProcess.Handle hs = ps.start(() -> server(peers));
        MpProcess.Handle hot = pot.start(() -> requestThread(s));
        MpProcess.Handle hat = pat.start(() -> requestThread(s));
        MpProcess.Handle ho = po.start(() -> owner(s, a));
        MpProcess.Handle ha = pa.start(() -> adversary(s));
        hm.await();
        hs.await();
        hot.await();
        hat.await();
        ho.await();
        ha.await();
    }

    @Override
    public String toString() {
        return "Ab03(" + prog + "," + (open ? "open" : "closed") + "," + (seq ? "seq" : "conc") + "," + mode + ")";
    }

    // ---------------------------------------------------------------- environment

    record Peers(Tid mon, Tid owner, Tid adv, Tid othr, Tid athr) {

        Tid thread(Principal p) {
            return p == Principal.Owner ? othr : athr;
        }
    }

    /** A principal's request thread: echoes each continuation back to the server until {@code Stop}. */
    private static void requestThread(Tid srv) {
        while (true) {
            MpMessage m = Channel.recv(M);
            if (m instanceof Stop) {
                return;
            }
            Channel.send(M, srv, m);
        }
    }

    private static void note(Peers p, MpMessage n) {
        Channel.send(M, Visibility.INVISIBLE, p.mon(), n);
    }

    private static void answer(Peers p, Principal to, MpMessage m) {
        Channel.send(M, to == Principal.Owner ? p.owner() : p.adv(), m);
    }

    /** A buffered inbox: the first message satisfying {@code pred}, keeping the others. */
    static final class Inbox {
        final List<MpMessage> buf = new ArrayList<>();

        MpMessage take(Predicate<MpMessage> pred) {
            for (int i = 0; i < buf.size(); i++) {
                if (pred.test(buf.get(i))) {
                    return buf.remove(i);
                }
            }
            while (true) {
                MpMessage m = Channel.recv(M);
                if (pred.test(m)) {
                    return m;
                }
                buf.add(m);
            }
        }
    }

    /** The owner: one new task in its context c1, then (seq) the signal to the adversary, then Bye. */
    private void owner(Tid srv, Tid adv) {
        Inbox in = new Inbox();
        Channel.send(M, srv, new CtxSend(OWNER_REQ, Principal.Owner, CTX));
        in.take(m -> (m instanceof TaskOk t && t.req() == OWNER_REQ) || (m instanceof Err e && e.req() == OWNER_REQ));
        if (seq) {
            Channel.send(M, adv, new Go());
        }
        Channel.send(M, srv, new Bye(Principal.Owner));
    }

    /** The adversary: K_STEPS actions from {stop, List(c1), TaskSend(t) for a learned t}; always waits. */
    private void adversary(Tid srv) {
        Inbox in = new Inbox();
        if (seq) {
            in.take(m -> m instanceof Go);
        }
        List<String> tasks = new ArrayList<>();
        int next = ADV_REQ0;
        for (int step = 0; step < K_STEPS; step++) {
            int c = Nondet.chooseIndex(2 + tasks.size());
            if (c == 0) {
                break;
            }
            final int req = next;
            next += 1;
            if (c == 1) {
                Channel.send(M, srv, new ListReq(req, Principal.Adv, CTX));
            } else {
                Channel.send(M, srv, new TaskSend(req, Principal.Adv, tasks.get(c - 2)));
            }
            MpMessage r = in.take(m -> (m instanceof TaskOk t && t.req() == req)
                    || (m instanceof ListOk l && l.req() == req) || (m instanceof Err e && e.req() == req));
            if (r instanceof ListOk l && !l.task().isEmpty() && !tasks.contains(l.task())) {
                tasks.add(l.task());
            }
        }
        Channel.send(M, srv, new Bye(Principal.Adv));
    }

    private void monitor() {
        while (true) {
            MpMessage m = Channel.recv(M);
            if (m instanceof NOwn) {
                continue;
            } else if (m instanceof NEffect e) {
                if (mode == Mode.Mon) {
                    JmcAssert.check(e.from() == Principal.Owner, "P6: message applied to c1 by a principal not authorised for c1");
                }
            } else if (m instanceof NRec r) {
                if (mode == Mode.Hij) {
                    JmcAssert.check(r.p() == Principal.Owner, "hij: task owner recorded for a principal other than its creator");
                }
            } else if (m instanceof NFin) {
                return;
            } else {
                throw new IllegalStateException("monitor: unexpected " + m);
            }
        }
    }

    // ---------------------------------------------------------------- server state (port and spec)

    /** The task store (one task) and the provider's ownership record. */
    static final class State {
        boolean exists;
        Principal recorded;

        /** checkRead / checkWrite of the provider for task t (JPA:44-60 closed; TEST:21-32 open). */
        boolean allowed(boolean open, Principal caller) {
            return recorded == caller || (open && recorded == null);
        }

        void record(Peers p, Principal who) {
            if (recorded == null) {
                recorded = who;
                note(p, new NRec(who, TASK));
            }
        }
    }

    /** A request between admission and answer ({@code kind}: 0 new task, 2 applied). */
    private record Pending(int req, int kind, Principal from, MpMessage answer) {}

    private static Pending take(List<Pending> pending, int req) {
        for (int i = 0; i < pending.size(); i++) {
            if (pending.get(i).req() == req) {
                return pending.remove(i);
            }
        }
        throw new IllegalStateException("no pending request " + req);
    }

    private void server(Peers p) {
        State st = new State();
        List<Pending> pending = new ArrayList<>();
        int byes = 0;
        while (byes < 2) {
            MpMessage m = Channel.recv(M);
            if (m instanceof CtxSend c) {
                // DRH:813 checkCreate passes (authenticated); early: DRH:1085-1088 order (record before the agent)
                if (prog == Prog.Early) {
                    st.record(p, c.from());
                }
                pending.add(new Pending(c.req(), 0, c.from(), null));
                Channel.send(M, p.thread(c.from()), new Step(c.req()));
            } else if (m instanceof ListReq l) {
                // DRH:660 scope check passes; DRH:687-698 per-task checkRead (A2)
                boolean vis = st.exists && st.allowed(open, l.from());
                answer(p, l.from(), new ListOk(l.req(), vis ? TASK : ""));
            } else if (m instanceof TaskSend t) {
                // DRH:811 checkWrite, DRH:1726-1760 store read, DRH:1668-1670 history saved (A1)
                if (t.task().equals(TASK) && st.allowed(open, t.from()) && st.exists) {
                    note(p, new NEffect(t.from(), TASK));
                    pending.add(new Pending(t.req(), 2, t.from(), new TaskOk(t.req(), TASK, CTX)));
                    Channel.send(M, p.thread(t.from()), new Reply(t.req()));
                } else {
                    answer(p, t.from(), new Err(t.req()));
                }
            } else if (m instanceof Step s) {
                Pending q = take(pending, s.req());
                if (q.kind() == 0) {
                    // MEBP:278-284 persisted before distribution (330-336); spec: the owner recorded in this step
                    st.exists = true;
                    note(p, new NOwn(q.from(), TASK));
                    note(p, new NEffect(q.from(), TASK));
                    if (prog == Prog.Spec) {
                        st.record(p, q.from());
                    }
                    pending.add(new Pending(q.req(), 2, q.from(), new TaskOk(q.req(), TASK, CTX)));
                    Channel.send(M, p.thread(q.from()), new Reply(s.req()));
                } else {
                    throw new IllegalStateException("Step of an applied request " + s.req());
                }
            } else if (m instanceof Reply r) {
                // DRH:874 consume, DRH:1032 recordOwnershipIfNeeded (638-643), DRH:1035 return
                Pending q = take(pending, r.req());
                if (q.kind() != 2) {
                    throw new IllegalStateException("Reply of an unapplied request " + r.req());
                }
                st.record(p, q.from());
                answer(p, q.from(), q.answer());
            } else if (m instanceof Bye) {
                byes += 1;
            } else {
                throw new IllegalStateException("server: unexpected " + m);
            }
        }
        Channel.send(M, p.othr(), new Stop());
        Channel.send(M, p.athr(), new Stop());
        note(p, new NFin());
    }
}
