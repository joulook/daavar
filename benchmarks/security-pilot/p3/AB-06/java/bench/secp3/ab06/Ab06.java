package bench.secp3.ab06;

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
 * P3 row AB-06 (A2ABreak #6, concurrent access TOCTOU on a pending input): the a2a-java port of
 * {@code SendMessage} with the taskId of a task in INPUT_REQUIRED (the continuation path), in two forms,
 * with the adversary and the monitor; the Java twin of {@code rust/src/{msgs,env}.rs} (same processes,
 * messages, choices and notes). The specification program is the Rust one ({@code rust/src/spec.rs}).
 * Structure copied from pilot row 3 ({@code benchmarks/security-pilot/row3/java/bench/sec_row3/Row3.java},
 * Daavar main 9af88e0): processes, {@code Inbox}, notes, argument handling.
 *
 * <p>Source: a2aproject/a2a-java at {@code 369ee86771f561c4596ab7c22e3bccb3415c301e}; {@code DRH} =
 * {@code server-common/src/main/java/org/a2aproject/sdk/server/requesthandlers/DefaultRequestHandler.java},
 * {@code TM} = {@code server-common/.../server/tasks/TaskManager.java}, {@code MEBP} =
 * {@code server-common/.../server/events/MainEventBusProcessor.java}, {@code IMTS} =
 * {@code server-common/.../server/tasks/InMemoryTaskStore.java}.
 *
 * <p>Map (each port step, the SDK lines it follows):
 * <ul>
 * <li>hook: {@code onMessageSend} (DRH:805-814): a taskId, so {@code enforceWrite(context, taskId,
 *     MESSAGE_SEND)} (DRH:811, 614-624): no provider and authorization not required, or a provider that
 *     admits both principals (the prototype adversary's configuration D: both may answer). Port: receipt
 *     of {@code Answer}, passes.</li>
 * <li>admission read: {@code initMessageSend} (DRH:817, 1647) calls {@code authorizeTaskAccess} (DRH:1648,
 *     1726-1760): {@code taskStore.get} (DRH:1732), a final state → {@code UnsupportedOperationError}
 *     (DRH:1754-1758). Port: same receipt step: {@code store == 0} (COMPLETED) → {@code Err}; else the
 *     request remembers {@code q} = the stored question.</li>
 * <li>save of the snapshot: {@code taskManager.updateWithMessage(message, task)} (DRH:1670; TM:220-235) on
 *     the task read at DRH:1732: the status message goes into history, the state is kept, and
 *     {@code saveTask} (TM:233, 308-316) calls {@code taskStore.save}, which puts it unconditionally
 *     (IMTS:121-124). Port: at {@code Step}: {@code store = q}, {@code NState{q}}.</li>
 * <li>tap: {@code queueManager.createOrTap(taskId)} (DRH:836; InMemoryQueueManager.java:101-141): a child
 *     queue of the task's one main queue; a second continuation taps the same main queue. Port: the
 *     {@code Tap} step after {@code Step}: the request's tap opens.</li>
 * <li>start: {@code registerAndExecuteAgentAsync} (DRH:858, 1458-1528): the agent is submitted with this
 *     message's RequestContext (DRH:1469, 1512) and {@code runningAgents.put(taskId, cf)} (DRH:1526) replaces
 *     any running entry; no check of a running agent. Port: the {@code Start} step after
 *     {@code Tap}: {@code NApply{who, q}}, then {@code Turn}. {@code fixed} models our patch ({@code native/a2a-java-fix.diff}): right after
 *     the admission read, an answer to an INPUT_REQUIRED task reserves that input request, identified by the
 *     status timestamp ({@code updateWithMessage} keeps it), with an atomic {@code compute} on a per-task map
 *     holding the latest request answered; a request not newer than that one is refused
 *     ({@code InvalidRequestError}) before the save. Port: at {@code Step}, {@code q <= answered} →
 *     {@code Err}; else {@code answered = q}, then the save. Messages to tasks in other non-final states
 *     (refinements) are untouched by the patch and not modelled. Restriction: the model's questions have
 *     strictly increasing identities, i.e. it selects executions whose INPUT_REQUIRED timestamps strictly
 *     increase; TaskStatus.java:51-54 takes a supplied timestamp or the wall clock, which does not guarantee
 *     that, and a new request with an equal or older timestamp would be refused for good. Not modelled
 *     either: a failure after the reservation (context construction, the save) leaves the request reserved
 *     with no rollback. Both fail closed (refusals), so the model's zero says nothing about availability.</li>
 * <li>turn: the agent's final status event is persisted by the event bus: a fresh {@code TaskManager}
 *     per event (MEBP:284, 391-409), {@code saveTaskEvent} (TM:101-134) reads the stored task
 *     (TM:251-260) and {@code validateStateTransition} (TM:111, 285-295) refuses to overwrite a final
 *     state with a different one; the failure becomes an {@code InternalError} distributed instead of
 *     the event (MEBP:310-318, 336). Port: at {@code Turn}: outcome by {@code nondet} (COMPLETED or
 *     INPUT_REQUIRED with a new question); stored COMPLETED and outcome INPUT_REQUIRED → the error;
 *     else stored and {@code NState}. The event (or the error) reaches every open tap (MEBP:336).</li>
 * <li>answer: a tap receives the events distributed after it opened (MEBP:336); the request consumes it
 *     only after its agent is started (DRH:858, then DRH:873-874) and stops at the first event
 *     ({@code consumeAndBreakOnInterrupt}: a final or interrupting event, or an error); a blocking call then
 *     waits for the agent future it fetched, closes and drains its queue, and returns the task read from the
 *     store (DRH:870-1035, the read at DRH:982-989), or the error. Port: a tap keeps the first event it
 *     receives; a started request returns at the {@code Turn} step that delivers it (the turn's own request
 *     first, then the others by request number), a request not yet started returns in its {@code Start}
 *     step; the answer is {@code Err} for an error, else {@code TaskOk} with the state stored at the
 *     answering step. A request answered so is closed, and its own turn later answers no one. The server
 *     ends when both clients said {@code Bye} and every admitted request is refused or has had its turn.</li>
 * </ul>
 * Abstractions: the model selects agents that emit one final status event per turn (an agent emitting
 * WORKING first would store WORKING too: not modelled); no agent, queue or consumer processes (the event
 * bus's persistence and distribution of one event are the {@code Turn} step; a started consumer's return
 * is in the step that gives it its event, and the blocking return's later store read, DRH:982-989, is taken
 * at that step, so a reply never carries a state stored after it); the store's state is the stored question or COMPLETED; one task; history is not
 * modelled. <b>The form at the pin is {@code sdk}</b>: the final-state check at the admission read, an
 * unconditional save of the snapshot, a shared queue, and no running-agent check at the start.
 *
 * <p>Arguments: {@code <sdk|fixed>,<seq|conc>[,mon|term]}. Visible: {@code server}. Model P2P (fifo); the
 * server is the only notifier. Roles in spawn order: monitor, server, owner, adv.
 */
public final class Ab06 implements MpProgram {

    private static final CommunicationModel M = CommunicationModel.P2P;
    private static final String USAGE = "usage: Ab06:<sdk|fixed>,<seq|conc>[,mon|term]";

    /** The adversary's bound. */
    static final int K_STEPS = 2;
    static final int OWNER_REQ = 1;
    static final int ADV_REQ0 = 11;

    // ---------------------------------------------------------------- vocabulary (msgs.rs)

    public enum Principal { Owner, Adv }

    public enum St { InputRequired, Completed }

    @Tag("Answer")
    public record Answer(int req, Principal from) implements MpMessage {}

    @Tag("Bye")
    public record Bye(Principal from) implements MpMessage {}

    @Tag("Step")
    public record Step(int req) implements MpMessage {}

    @Tag("Tap")
    public record Tap(int req) implements MpMessage {}

    @Tag("Start")
    public record Start(int req) implements MpMessage {}

    @Tag("Turn")
    public record Turn(int req) implements MpMessage {}

    @Tag("TaskOk")
    public record TaskOk(int req, St st) implements MpMessage {}

    @Tag("Err")
    public record Err(int req) implements MpMessage {}

    @Tag("AdvDone")
    public record AdvDone() implements MpMessage {}

    @Tag("NApply")
    public record NApply(Principal who, int q) implements MpMessage {}

    @Tag("NState")
    public record NState(int q) implements MpMessage {}

    @Tag("NFin")
    public record NFin() implements MpMessage {}

    // ---------------------------------------------------------------- arguments

    enum Prog { Sdk, Fixed }

    private final Prog prog;
    private final boolean seq;
    private final boolean mon;
    private final boolean term;
    private final String sizeName;

    private static IllegalArgumentException bad(String why) {
        return new IllegalArgumentException("Ab06: " + why + "; " + USAGE);
    }

    public Ab06(String... args) {
        if (args.length != 2 && args.length != 3) {
            throw bad("expected 2 or 3 fields, got " + args.length);
        }
        prog = switch (args[0].trim()) {
            case "sdk" -> Prog.Sdk;
            case "fixed" -> Prog.Fixed;
            case "spec" -> throw bad("the specification is the Rust program");
            default -> throw bad("unknown program " + args[0].trim());
        };
        seq = switch (args[1].trim()) {
            case "seq" -> true;
            case "conc" -> false;
            default -> throw bad("unknown schedule " + args[1].trim());
        };
        String flag = args.length == 3 ? args[2].trim() : "";
        if (!flag.isEmpty() && !flag.equals("mon") && !flag.equals("term")) {
            throw bad("unknown flag " + flag);
        }
        mon = flag.equals("mon");
        term = flag.equals("term");
        sizeName = args[1].trim();
    }

    @Override
    public String programName() {
        return "secp3-ab06";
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
        return List.of("monitor", "server", "owner", "adv");
    }

    @Override
    public List<String> visibleRoles() {
        return List.of("server");
    }

    @Override
    public void run() {
        MpProcess.Pending pm = MpProcess.create("monitor");
        MpProcess.Pending ps = MpProcess.create("server");
        MpProcess.Pending po = MpProcess.create("owner");
        MpProcess.Pending pa = MpProcess.create("adv");
        Peers peers = new Peers(pm.tid(), po.tid(), pa.tid());
        Tid s = ps.tid();
        Tid o = po.tid();
        MpProcess.Handle hm = pm.start(this::monitor);
        MpProcess.Handle hs = ps.start(() -> server(peers, s));
        MpProcess.Handle ho = po.start(() -> owner(s));
        MpProcess.Handle ha = pa.start(() -> adversary(s, o));
        hm.await();
        hs.await();
        ho.await();
        ha.await();
    }

    @Override
    public String toString() {
        return "Ab06(" + prog + "," + (seq ? "seq" : "conc") + (mon ? ",mon" : "") + (term ? ",term" : "") + ")";
    }

    // ---------------------------------------------------------------- environment (env.rs)

    record Peers(Tid mon, Tid owner, Tid adv) {}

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

    private static Predicate<MpMessage> replied(int req) {
        return m -> (m instanceof TaskOk t && t.req() == req) || (m instanceof Err e && e.req() == req);
    }

    private void owner(Tid srv) {
        Inbox in = new Inbox();
        if (seq) {
            in.take(m -> m instanceof AdvDone);
        }
        Channel.send(M, srv, new Answer(OWNER_REQ, Principal.Owner));
        in.take(replied(OWNER_REQ));
        Channel.send(M, srv, new Bye(Principal.Owner));
    }

    private void adversary(Tid srv, Tid owner) {
        Inbox in = new Inbox();
        int next = ADV_REQ0;
        for (int step = 0; step < K_STEPS; step++) {
            int c = Nondet.chooseIndex(2);
            if (c == 0) {
                break;
            }
            final int req = next;
            next += 1;
            Channel.send(M, srv, new Answer(req, Principal.Adv));
            in.take(replied(req));
        }
        if (seq) {
            Channel.send(M, owner, new AdvDone());
        }
        Channel.send(M, srv, new Bye(Principal.Adv));
    }

    private void monitor() {
        int pending = 1;
        List<Integer> consumed = new ArrayList<>();
        while (true) {
            MpMessage m = Channel.recv(M);
            if (m instanceof NApply a) {
                if (mon) {
                    JmcAssert.check(a.q() != 0 && pending == a.q() && !consumed.contains(a.q()),
                            "P4: pending input consumed twice or against a stale question");
                }
                consumed.add(a.q());
            } else if (m instanceof NState s) {
                if (term) {
                    JmcAssert.check(!(pending == 0 && s.q() != 0), "term: COMPLETED task back in INPUT_REQUIRED");
                }
                pending = s.q();
            } else if (m instanceof NFin) {
                return;
            } else {
                throw new IllegalStateException("monitor: unexpected " + m);
            }
        }
    }

    // ---------------------------------------------------------------- the a2a-java port

    /** A request between its admission and its answer. */
    private static final class Req {
        final int req;
        final Principal from;
        final int q;          // the question the admission read (DRH:1732)
        boolean tapOpen;      // its child queue is open (DRH:836) and its consumer has not returned
        boolean started;      // its agent is started (DRH:858); its consumer runs from then on (DRH:873-874)
        int buffered;         // the first event its tap received: 0 none, 1 a task event, 2 an error
        boolean answered;     // the client has its answer
        boolean done;         // refused, or its turn is over

        Req(int req, Principal from, int q) {
            this.req = req;
            this.from = from;
            this.q = q;
        }
    }

    private static Req find(List<Req> reqs, int req) {
        for (Req r : reqs) {
            if (r.req == req) {
                return r;
            }
        }
        throw new IllegalStateException("no request " + req);
    }

    /**
     * The request's consumer stops at the first event of its tap (a final or interrupting event, or an error)
     * and the request returns (DRH:874-1035): {@code Err} for an error, else the task read from the store at
     * that point (DRH:982-989), here the stored state at this step.
     */
    private static void returnNow(Peers p, Req r, int store) {
        r.tapOpen = false;
        r.answered = true;
        answer(p, r.from, r.buffered == 2 ? new Err(r.req)
                : new TaskOk(r.req, store == 0 ? St.Completed : St.InputRequired));
    }

    /**
     * The event of a turn (or the persistence error) reaches every open tap (MEBP:310-336, EventQueue child
     * delivery); a tap keeps the first one it receives; a request whose agent is started returns at once, the
     * turn's own request first, then the others in increasing request number; a request not yet started
     * returns at its {@code Start}.
     */
    private static void distribute(Peers p, List<Req> reqs, int own, boolean err, int store) {
        List<Req> order = new ArrayList<>();
        order.add(find(reqs, own));
        for (Req r : reqs) {
            if (r.req != own) {
                order.add(r);
            }
        }
        for (Req r : order) {
            if (r.tapOpen && r.buffered == 0) {
                r.buffered = err ? 2 : 1;
                if (r.started) {
                    returnNow(p, r, store);
                }
            }
        }
    }

    private static boolean outstanding(List<Req> reqs) {
        for (Req r : reqs) {
            if (!r.done) {
                return true;
            }
        }
        return false;
    }

    private void server(Peers p, Tid me) {
        int store = 1;      // the stored task: its question, 0 = COMPLETED
        int nextQ = 2;
        int answered = 0;   // fixed only: the latest question an admitted answer reserved (0 none)
        List<Req> reqs = new ArrayList<>();
        int byes = 0;
        // the server's work ends when both clients said Bye and no admitted request is outstanding
        while (byes < 2 || outstanding(reqs)) {
            MpMessage m = Channel.recv(M);
            if (m instanceof Answer a) {
                // enforceWrite (DRH:811) passes; authorizeTaskAccess: get (DRH:1732), final (DRH:1754)
                if (store == 0) {
                    answer(p, a.from(), new Err(a.req()));
                } else {
                    reqs.add(new Req(a.req(), a.from(), store));
                    Channel.send(M, me, new Step(a.req()));
                }
            } else if (m instanceof Step s) {
                Req r = find(reqs, s.req());
                if (prog == Prog.Fixed && r.q <= answered) {
                    // fixed: the question read is not newer than the last one answered: refused before the save
                    r.done = true;
                    r.answered = true;
                    answer(p, r.from, new Err(r.req));
                } else {
                    if (prog == Prog.Fixed) {
                        answered = r.q;
                    }
                    // updateWithMessage (DRH:1670, TM:220-235): the snapshot saved unconditionally (IMTS:121-124)
                    store = r.q;
                    note(p, new NState(store));
                    Channel.send(M, me, new Tap(r.req));
                }
            } else if (m instanceof Tap t) {
                // createOrTap (DRH:836): a child queue of the task's main queue
                find(reqs, t.req()).tapOpen = true;
                Channel.send(M, me, new Start(t.req()));
            } else if (m instanceof Start t) {
                // registerAndExecuteAgentAsync (DRH:858, 1512 submit, 1526 put): no running-agent check;
                // then the request consumes its tap (DRH:873-874): an event already there ends it
                Req r = find(reqs, t.req());
                r.started = true;
                note(p, new NApply(r.from, r.q));
                Channel.send(M, me, new Turn(r.req));
                if (r.tapOpen && r.buffered != 0) {
                    returnNow(p, r, store);
                }
            } else if (m instanceof Turn t) {
                // the agent's final status (DRH:1469); MEBP:284 -> TM:111, 285-295 guard; MEBP:310-318 error
                find(reqs, t.req()).done = true;
                boolean completed = Nondet.chooseIndex(2) == 0;
                if (store == 0 && !completed) {
                    distribute(p, reqs, t.req(), true, store);
                } else if (completed) {
                    store = 0;
                    note(p, new NState(0));
                    distribute(p, reqs, t.req(), false, store);
                } else {
                    store = nextQ;
                    nextQ += 1;
                    note(p, new NState(store));
                    distribute(p, reqs, t.req(), false, store);
                }
            } else if (m instanceof Bye) {
                byes += 1;
            } else {
                throw new IllegalStateException("server: unexpected " + m);
            }
        }
        note(p, new NFin());
    }
}
