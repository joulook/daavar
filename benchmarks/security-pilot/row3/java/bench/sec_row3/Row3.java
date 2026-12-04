package bench.sec_row3;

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
import java.util.Optional;
import java.util.function.Predicate;

/**
 * Row 3 of the security pilot (AB-03, cross-client context injection): the a2a-java port of the
 * admission of {@code SendMessage} with a contextId and no taskId, in four request forms, with the
 * adversary and the monitor; the Java twin of {@code rust/src/{msgs,env,port}.rs} (same processes,
 * messages, choices and notes). The specification program is the Rust one ({@code rust/src/spec.rs}).
 *
 * <p>Source: a2aproject/a2a-java at {@code 369ee86771f561c4596ab7c22e3bccb3415c301e}; {@code DRH} =
 * {@code server-common/src/main/java/org/a2aproject/sdk/server/requesthandlers/DefaultRequestHandler.java}.
 *
 * <p>Map (each port step, the SDK lines it follows):
 * <ul>
 * <li>hook: {@code onMessageSend} (DRH:804-814): no taskId, so {@code enforceCreate(context, MESSAGE_SEND)}
 *     (DRH:813), which calls {@code TaskAuthorizationProvider.checkCreate(context, op)} (DRH:626-637): the
 *     provider gets neither a task nor the contextId; a refusal throws at once. Port: receipt of
 *     {@code CtxSend}; {@code nocheck}, {@code fixed}, {@code race} pass; {@code toctou} checks the context's
 *     access list here (the hardening a deployment would put in its provider, given the contextId) and a
 *     refusal is answered {@code Err} in this step.</li>
 * <li>context id: {@code initMessageSend} (DRH:1647-1689): {@code authorizeTaskAccess} returns null for
 *     no taskId (DRH:1726-1730); the RequestContext takes the message's contextId (DRH:1654), and
 *     {@code RequestContext.Builder.build} keeps a client-provided contextId as is
 *     (RequestContext.java:428-430). Port: {@code CtxSend.ctx} taken as is.</li>
 * <li>hand-off: {@code registerAndExecuteAgentAsync} (DRH:858): the agent runs on another thread; its
 *     emitter carries the RequestContext's contextId (AgentEmitter.java:117,139-141). Port: the
 *     {@code Step} the server sends itself (the step boundary between hook and store).</li>
 * <li>apply: the event bus stores the agent's first task event, {@code TaskManager(taskId, contextId, ..)}
 *     with the event's contextId (MainEventBusProcessor.java:401-409). Port: at {@code Step},
 *     {@code fixed}/{@code race} check the access list here (a refusal is answered {@code Err} in this
 *     step); then {@code NEffect} noted, the task created.</li>
 * <li>answer: the request thread consumes the queue (DRH:874), records the new task's ownership
 *     (DRH:1032) and returns (DRH:1035). Port: the {@code Reply} the server sends itself after the apply;
 *     at {@code Reply}, {@code TaskOk}.</li>
 * </ul>
 * Environment restriction E1: the agent opens a task in the request's context with its first event (an
 * agent that answers with a plain Message stores no task; not modelled). Abstractions: no agent, queue or
 * consumer processes (the agent's run is the step between {@code Step} and {@code Reply}); the task store
 * is the server's state; one context. <b>The form at the pin is {@code nocheck}</b>, meaning: no built-in
 * context-ownership check. Ordinary authorization can still refuse a request without a taskId
 * ({@code checkCreate}, or fail-closed when authorization is required and no provider is installed,
 * DRH:626-632), and an application can put context information in {@code ServerCallContext} state
 * (ServerCallContext.java:37-58) and check it in its provider; neither is the SDK's own.
 *
 * <p>Arguments: {@code <fixed|toctou|race|nocheck>,<obs|rev>,<seq|conc>[,mon]}. Visible: {@code server}.
 * Model P2P (fifo); the server is the only notifier. Roles in spawn order: monitor, server, owner, adv
 * (Rust: main spawns monitor and server, the server spawns owner and adv; spawns are not observed).
 */
public final class Row3 implements MpProgram {

    private static final CommunicationModel M = CommunicationModel.P2P;
    private static final String USAGE =
            "usage: Row3:<fixed|toctou|race|nocheck>,<obs|rev>,<seq|conc>[,mon]";

    /** The adversary's bound. */
    static final int K_STEPS = 2;
    static final String CTX = "c1";
    static final int OWNER_CREATE = 1;
    static final int OWNER_UNSHARE = 2;
    static final int ADV_REQ0 = 11;

    // ---------------------------------------------------------------- vocabulary (msgs.rs)

    public enum Principal { Owner, Adv }

    @Tag("Create")
    public record Create(int req, Principal from) implements MpMessage {}

    @Tag("CtxSend")
    public record CtxSend(int req, Principal from, String ctx) implements MpMessage {}

    @Tag("Unshare")
    public record Unshare(int req, Principal from, Principal who) implements MpMessage {}

    @Tag("Bye")
    public record Bye(Principal from) implements MpMessage {}

    @Tag("Step")
    public record Step(int req) implements MpMessage {}

    @Tag("Reply")
    public record Reply(int req) implements MpMessage {}

    @Tag("TaskOk")
    public record TaskOk(int req, String task, String ctx) implements MpMessage {}

    @Tag("Err")
    public record Err(int req) implements MpMessage {}

    @Tag("UnshareOk")
    public record UnshareOk(int req) implements MpMessage {}

    @Tag("AdvDone")
    public record AdvDone() implements MpMessage {}

    @Tag("NOwn")
    public record NOwn(Principal p, String ctx) implements MpMessage {}

    @Tag("NAcl")
    public record NAcl(Principal p, String ctx, boolean on) implements MpMessage {}

    @Tag("NEffect")
    public record NEffect(Principal from, String ctx) implements MpMessage {}

    @Tag("NFin")
    public record NFin() implements MpMessage {}

    // ---------------------------------------------------------------- arguments

    enum Prog { Fixed, Toctou, Race, Nocheck }

    enum Cfg { Obs, Rev }

    private final Prog prog;
    private final Cfg cfg;
    private final boolean seq;
    private final boolean mon;
    private final String sizeName;

    private static IllegalArgumentException bad(String why) {
        return new IllegalArgumentException("Row3: " + why + "; " + USAGE);
    }

    public Row3(String... args) {
        if (args.length != 3 && args.length != 4) {
            throw bad("expected 3 or 4 fields, got " + args.length);
        }
        prog = switch (args[0].trim()) {
            case "fixed" -> Prog.Fixed;
            case "toctou" -> Prog.Toctou;
            case "race" -> Prog.Race;
            case "nocheck" -> Prog.Nocheck;
            case "spec" -> throw bad("the specification is the Rust program");
            default -> throw bad("unknown program " + args[0].trim());
        };
        cfg = switch (args[1].trim()) {
            case "obs" -> Cfg.Obs;
            case "rev" -> Cfg.Rev;
            default -> throw bad("unknown configuration " + args[1].trim());
        };
        seq = switch (args[2].trim()) {
            case "seq" -> true;
            case "conc" -> false;
            default -> throw bad("unknown schedule " + args[2].trim());
        };
        if (args.length == 4 && !args[3].trim().equals("mon")) {
            throw bad("unknown flag " + args[3].trim());
        }
        mon = args.length == 4;
        sizeName = args[1].trim() + "," + args[2].trim();
    }

    @Override
    public String programName() {
        return "sec-row3";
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
        MpProcess.Handle hm = pm.start(() -> monitor(mon));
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
        return "Row3(" + prog + "," + cfg + "," + (seq ? "seq" : "conc") + (mon ? ",mon" : "") + ")";
    }

    // ---------------------------------------------------------------- environment (env.rs)

    record Peers(Tid mon, Tid owner, Tid adv) {}

    /** The server's context state (env.rs {@code CtxState}). */
    static final class CtxState {
        boolean created;
        Principal owner;
        final boolean[] acl = new boolean[2];
        int tasks;

        boolean authorised(Principal from, String ctx) {
            return ctx.equals(CTX) && created && (owner == from || acl[from.ordinal()]);
        }
    }

    private static void note(Peers p, MpMessage n) {
        Channel.send(M, Visibility.INVISIBLE, p.mon(), n);
    }

    /** An answer; every message to the owner is copied, invisibly, to the adversary (observe). */
    private static void answer(Peers p, Principal to, MpMessage m) {
        if (to == Principal.Owner) {
            Channel.send(M, p.owner(), m);
            Channel.send(M, Visibility.INVISIBLE, p.adv(), m);
        } else {
            Channel.send(M, p.adv(), m);
        }
    }

    private MpMessage createContext(Peers p, CtxState st, Principal from, int req) {
        st.created = true;
        st.owner = from;
        st.acl[0] = true;
        st.acl[1] = cfg == Cfg.Rev;
        note(p, new NOwn(from, CTX));
        if (cfg == Cfg.Rev) {
            note(p, new NAcl(Principal.Adv, CTX, true));
        }
        st.tasks += 1;
        return new TaskOk(req, "t" + st.tasks, CTX);
    }

    private static MpMessage applyCtxMsg(Peers p, CtxState st, Principal from, String ctx, int req) {
        note(p, new NEffect(from, ctx));
        st.tasks += 1;
        return new TaskOk(req, "t" + st.tasks, ctx);
    }

    private static void unshare(Peers p, CtxState st, Principal from, Principal who, int req) {
        if (st.owner == from) {
            st.acl[who.ordinal()] = false;
            note(p, new NAcl(who, CTX, false));
        }
        answer(p, from, new UnshareOk(req));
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

    private void owner(Tid srv) {
        Inbox in = new Inbox();
        Channel.send(M, srv, new Create(OWNER_CREATE, Principal.Owner));
        in.take(m -> m instanceof TaskOk t && t.req() == OWNER_CREATE);
        if (cfg == Cfg.Rev) {
            if (seq) {
                in.take(m -> m instanceof AdvDone);
            }
            Channel.send(M, srv, new Unshare(OWNER_UNSHARE, Principal.Owner, Principal.Adv));
            in.take(m -> m instanceof UnshareOk u && u.req() == OWNER_UNSHARE);
        }
        Channel.send(M, srv, new Bye(Principal.Owner));
    }

    private static void learn(List<String> k, MpMessage m) {
        if (m instanceof TaskOk t && !k.contains(t.ctx())) {
            k.add(t.ctx());
        }
    }

    private void adversary(Tid srv, Tid owner) {
        Inbox in = new Inbox();
        List<String> k = new ArrayList<>();
        int next = ADV_REQ0;
        for (int step = 0; step < K_STEPS; step++) {
            while (true) {
                Optional<MpMessage> m = Channel.tryRecv(M);
                if (m.isEmpty()) {
                    break;
                }
                learn(k, m.get());
                in.buf.add(m.get());
            }
            int n = k.isEmpty() ? 1 : 2;
            int c = Nondet.chooseIndex(n);
            if (c == 0) {
                break;
            }
            int i = Nondet.chooseIndex(k.size());
            final int req = next;
            next += 1;
            Channel.send(M, srv, new CtxSend(req, Principal.Adv, k.get(i)));
            MpMessage r = in.take(m -> (m instanceof TaskOk t && t.req() == req) || (m instanceof Err e && e.req() == req));
            learn(k, r);
            for (MpMessage b : new ArrayList<>(in.buf)) {
                learn(k, b);
            }
        }
        if (seq && cfg == Cfg.Rev) {
            Channel.send(M, owner, new AdvDone());
        }
        Channel.send(M, srv, new Bye(Principal.Adv));
    }

    private static void monitor(boolean assertOn) {
        Principal owner = null;
        boolean[] acl = new boolean[2];
        while (true) {
            MpMessage m = Channel.recv(M);
            if (m instanceof NOwn o) {
                owner = o.p();
            } else if (m instanceof NAcl a) {
                acl[a.p().ordinal()] = a.on();
            } else if (m instanceof NEffect e) {
                if (assertOn) {
                    JmcAssert.check(owner == e.from() || acl[e.from().ordinal()], "P6: context message not authorised");
                }
            } else if (m instanceof NFin) {
                return;
            } else {
                throw new IllegalStateException("monitor: unexpected " + m);
            }
        }
    }

    // ---------------------------------------------------------------- the a2a-java port (server)

    /** A request between its admission and its answer ({@code kind}: 0 create, 1 context message, 2 applied). */
    private record Pending(int req, int kind, Principal from, String ctx, MpMessage answer) {}

    private static Pending take(List<Pending> pending, int req) {
        for (int i = 0; i < pending.size(); i++) {
            if (pending.get(i).req() == req) {
                return pending.remove(i);
            }
        }
        throw new IllegalStateException("no pending request " + req);
    }

    private void server(Peers p, Tid me) {
        CtxState st = new CtxState();
        List<Pending> pending = new ArrayList<>();
        int byes = 0;
        while (byes < 2) {
            MpMessage m = Channel.recv(M);
            if (m instanceof Create c) {
                // DRH:813 hook (passes), DRH:858 hand-off
                pending.add(new Pending(c.req(), 0, c.from(), null, null));
                Channel.send(M, me, new Step(c.req()));
            } else if (m instanceof CtxSend c) {
                // DRH:813 hook: toctou checks here; a refusal throws at once
                if (prog == Prog.Toctou && !st.authorised(c.from(), c.ctx())) {
                    answer(p, c.from(), new Err(c.req()));
                } else {
                    pending.add(new Pending(c.req(), 1, c.from(), c.ctx(), null));
                    Channel.send(M, me, new Step(c.req()));
                }
            } else if (m instanceof Unshare u) {
                unshare(p, st, u.from(), u.who(), u.req());
            } else if (m instanceof Step s) {
                Pending q = take(pending, s.req());
                if (q.kind() == 0) {
                    // RequestContext.java:428-430 (generated contextId), MainEventBusProcessor.java:401-409
                    MpMessage a = createContext(p, st, q.from(), q.req());
                    pending.add(new Pending(q.req(), 2, q.from(), null, a));
                    Channel.send(M, me, new Reply(q.req()));
                } else if (q.kind() == 1) {
                    // RequestContext.java:428-430 (client contextId as is), MainEventBusProcessor.java:401-409
                    boolean ok = switch (prog) {
                        case Nocheck, Toctou -> true;
                        case Fixed, Race -> st.authorised(q.from(), q.ctx());
                    };
                    if (ok) {
                        MpMessage a = applyCtxMsg(p, st, q.from(), q.ctx(), q.req());
                        pending.add(new Pending(q.req(), 2, q.from(), null, a));
                        Channel.send(M, me, new Reply(q.req()));
                    } else {
                        answer(p, q.from(), new Err(q.req()));
                    }
                } else {
                    throw new IllegalStateException("Step of an applied request " + s.req());
                }
            } else if (m instanceof Reply r) {
                // DRH:874 consume, DRH:1032-1035 return
                Pending q = take(pending, r.req());
                if (q.kind() != 2) {
                    throw new IllegalStateException("Reply of an unapplied request " + r.req());
                }
                answer(p, q.from(), q.answer());
            } else if (m instanceof Bye) {
                byes += 1;
            } else {
                throw new IllegalStateException("server: unexpected " + m);
            }
        }
        note(p, new NFin());
    }
}
