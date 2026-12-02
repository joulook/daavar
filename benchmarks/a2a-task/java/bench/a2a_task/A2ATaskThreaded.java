package bench.a2a_task;

import bench.a2a_task.A2ATaskFixed.Cancel;
import bench.a2a_task.A2ATaskFixed.CancelCb;
import bench.a2a_task.A2ATaskFixed.CancelErr;
import bench.a2a_task.A2ATaskFixed.CancelOk;
import bench.a2a_task.A2ATaskFixed.Canceled;
import bench.a2a_task.A2ATaskFixed.Code;
import bench.a2a_task.A2ATaskFixed.Completed;
import bench.a2a_task.A2ATaskFixed.Err;
import bench.a2a_task.A2ATaskFixed.Exec;
import bench.a2a_task.A2ATaskFixed.Get;
import bench.a2a_task.A2ATaskFixed.GetOk;
import bench.a2a_task.A2ATaskFixed.MessageItem;
import bench.a2a_task.A2ATaskFixed.Reply;
import bench.a2a_task.A2ATaskFixed.SendStream;
import bench.a2a_task.A2ATaskFixed.Shutdown;
import bench.a2a_task.A2ATaskFixed.State;
import bench.a2a_task.A2ATaskFixed.Status;
import bench.a2a_task.A2ATaskFixed.StreamClose;
import bench.a2a_task.A2ATaskFixed.Submit;
import bench.a2a_task.A2ATaskFixed.TaskItem;
import bench.a2a_task.A2ATaskFixed.Working;
import org.mpi_sws.jmc.api.mp.Channel;
import org.mpi_sws.jmc.api.mp.MpProcess;
import org.mpi_sws.jmc.api.mp.Nondet;
import org.mpi_sws.jmc.mp.events.CommunicationModel;
import org.mpi_sws.jmc.mp.events.MpMessage;
import org.mpi_sws.jmc.mp.events.Tid;
import org.mpi_sws.jmc.mp.launch.MpProgram;
import org.mpi_sws.jmc.mp.summary.Tag;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;

/**
 * One A2A task, one stream, a cancel racing the task: the cancel path of a2a-java at
 * {@code 3f321f1c} with its threads and shared objects as Must processes, so that their interleavings are
 * enumerated instead of being fixed by one atomic step per message ({@link A2ATaskFixed}, column Old).
 *
 * <p>Source: a2aproject/a2a-java at {@code 3f321f1c}, {@code server-common/src/main/java/org/a2aproject/sdk/server/}:
 * {@code requesthandlers/DefaultRequestHandler} (DRH), {@code events/EventQueue} (EQ), {@code events/MainEventBus}
 * (MEB), {@code events/MainEventBusProcessor} (MEBP), {@code events/EventConsumer} (EC),
 * {@code events/InMemoryQueueManager} (IQM), {@code tasks/ResultAggregator} (RA), {@code tasks/TaskManager} (TM),
 * {@code tasks/InMemoryTaskStore} (TS), {@code tasks/AgentEmitter} (AE). The inventory, with every access and every
 * dropped access and its rule, is the line-by-line map of the a2a-java cancel path kept with the model's design notes.
 *
 * <p>Encoding (as {@code McpCancelThreaded}): every SDK thread that touches shared state is a process; every shared
 * object is a hidden process that answers one request per access, in program order; a monitor is a lock process
 * with the accesses inside it as their own requests. Visible: {@code client} and {@code server}. {@code server} is
 * the wire: it relays the client's requests to the request threads, the executor's reports to the agent and the
 * cancel, and the threads' writes to the client. {@code exec} is {@link A2ATaskFixed}'s executor, hidden; it sends
 * each report only after the agent thread asks for it ({@code JNext}), since the agent's {@code execute} emits
 * synchronously (AE 147). The server's messages with the threads have Java-only tags beginning with {@code J}; they
 * are removed from the server's word before any join.
 *
 * <p>Arguments: {@code implt,n[,part-<msg|tasks|taskw>[,done-<yes|no>]]}: variant {@code n} only, with
 * {@link A2ATaskFixed}'s splits of the executor's first choices (column Old has no other options here). Model:
 * fifo. Termination: the client's last send is {@code Shutdown}; the server sends it to {@code exec} and ends;
 * the daemons are left blocked.
 */
public final class A2ATaskThreaded implements MpProgram {

    private static final CommunicationModel M = CommunicationModel.P2P;
    private static final String T1 = "t1";

    // ---- event codes: kind * 10 + state ----

    static final int SUBMITTED = 1;
    static final int WORKING = 2;
    static final int COMPLETED = 3;
    static final int CANCELED = 4;

    static final int TASK = 10;
    static final int STATUS = 20;
    /** An {@code A2AError} event (the {@code InternalError} that replaces a rejected event, MEBP 314-318). */
    static final int ERROR = 30;
    static final int MESSAGE = 40;

    /** The stream completes (wire only). */
    static final int CLOSE = 99;

    private static int kind(int ev) {
        return ev / 10 * 10;
    }

    private static int state(int ev) {
        return ev % 10;
    }

    /** {@code TaskState.isFinal} for the states used here; 0 is "no task". */
    private static boolean finalState(int st) {
        return st == COMPLETED || st == CANCELED;
    }

    /** EQ 504-514 {@code isFinalEvent}: a final Task or status, or an error. A Message is not final here. */
    private static boolean eqFinal(int ev) {
        int k = kind(ev);
        return k == ERROR || ((k == TASK || k == STATUS) && finalState(state(ev)));
    }

    // ---- wire messages (server <-> threads, Java-only tags) ----

    /** server -> send: the client's {@code SendStream} (the request thread runs {@code onMessageSendStream}). */
    @Tag("JSendStream")
    public record JSendStream() implements MpMessage {}

    /** server -> cancel: the client's {@code Cancel}. */
    @Tag("JCancel")
    public record JCancel() implements MpMessage {}

    /** server -> get: the client's {@code Get}. */
    @Tag("JGet")
    public record JGet() implements MpMessage {}

    /** agent -> server: the agent's {@code execute} runs (DRH 1479); the server sends {@code Exec}. */
    @Tag("JExec")
    public record JExec() implements MpMessage {}

    /** server -> agent: the executor's next report, as an event code. */
    @Tag("JReport")
    public record JReport(int event) implements MpMessage {}

    /** cancel -> server: the executor's {@code cancel} is called (DRH 764); the server sends {@code CancelCb}. */
    @Tag("JCancelCb")
    public record JCancelCb() implements MpMessage {}

    /** server -> cancel: the executor's {@code cancel} emitted {@code Canceled}. */
    @Tag("JCanceled")
    public record JCanceled() implements MpMessage {}

    /** cons1 -> server: stream 1 writes an event (its code) or completes ({@link #CLOSE}). */
    @Tag("JStream")
    public record JStream(int code) implements MpMessage {}

    /** cancel -> server: the cancel's answer, 1 {@code CancelOk}, 2 {@code CancelErr}, 3 {@code Err}. */
    @Tag("JCancelAnswer")
    public record JCancelAnswer(int outcome) implements MpMessage {}

    /** get -> server: the stored state, 0 when absent. */
    @Tag("JGetAnswer")
    public record JGetAnswer(int state) implements MpMessage {}

    // ---- hidden messages between daemons and exec ----

    /** agent -> exec: the agent thread is ready for the executor's next report. */
    @Tag("JNext")
    public record JNext() implements MpMessage {}

    /** exec -> agent: the executor's {@code execute} returned. */
    @Tag("JReturned")
    public record JReturned() implements MpMessage {}

    /**
     * A thread starts another (an executor's {@code execute}/{@code runAsync}, or the transport's subscribe); for a
     * consumer, the main-queue instance its child was tapped on (the consumer's {@code queue}, EC 82), else 0.
     */
    @Tag("JStart")
    public record JStart(int instance) implements MpMessage {}

    /** A request to a shared object: the caller's index, the operation and its argument. */
    @Tag("JReq")
    public record JReq(int caller, int op, int arg) implements MpMessage {}

    /** An object's reply. */
    @Tag("JRep")
    public record JRep(int value) implements MpMessage {}

    // ---- callers (the index of a reply's destination) ----

    static final int SEND = 0;
    static final int AGENT = 1;
    static final int BUS = 2;
    static final int CONS1 = 3;
    static final int CONS2 = 4;
    static final int CANCEL = 5;
    static final int SUB2 = 6;
    static final int GET = 7;
    static final int CALLERS = 8;

    // ---- operations ----

    static final int GETV = 1;
    static final int SETV = 2;
    static final int PUT_IF_ABSENT = 3;
    static final int REMOVE = 4;
    static final int ACQUIRE = 5;
    static final int RELEASE = 6;
    static final int OFFER = 7;
    static final int TAKE = 8;
    static final int ADD = 9;
    static final int SNAPSHOT = 10;
    static final int IS_EMPTY = 11;
    static final int COMPLETE = 12;
    static final int JOIN = 13;
    static final int COUNT_DOWN = 14;
    static final int AWAIT = 15;

    /** {@code done}'s outcomes. */
    static final int NORMAL = 1;
    static final int EXCEPTIONAL = 2;

    private final int message;
    private final int submit;
    private final int complete;
    private final String sizeName;

    public static final String USAGE =
            "usage: bench.a2a_task.A2ATaskThreaded:implt,n[,part-<msg|tasks|taskw>[,done-<yes|no>]]";

    private static IllegalArgumentException bad(String why) {
        return new IllegalArgumentException("A2ATaskThreaded: " + why + "; " + USAGE);
    }

    /** @param args {@code implt}, {@code n}, optionally {@code part-*} and {@code done-*} */
    public A2ATaskThreaded(String... args) {
        if (args.length < 2 || args.length > 4 || !args[0].trim().equals("implt") || !args[1].trim().equals("n")) {
            throw bad("expected implt,n[,part-*[,done-*]], got " + java.util.Arrays.toString(args));
        }
        int msg = 0;
        int sub = 0;
        int cmp = 0;
        if (args.length >= 3) {
            switch (args[2].trim()) {
                case "part-msg" -> msg = 1;
                case "part-tasks" -> {
                    msg = 2;
                    sub = 1;
                }
                case "part-taskw" -> {
                    msg = 2;
                    sub = 2;
                }
                default -> throw bad("unknown option " + args[2]);
            }
        }
        if (args.length == 4) {
            if (sub == 0) {
                throw bad("done-* needs part-tasks or part-taskw");
            }
            switch (args[3].trim()) {
                case "done-yes" -> cmp = 1;
                case "done-no" -> cmp = 2;
                default -> throw bad("unknown option " + args[3]);
            }
        }
        this.message = msg;
        this.submit = sub;
        this.complete = cmp;
        StringBuilder sb = new StringBuilder("n");
        for (int i = 2; i < args.length; i++) {
            sb.append(',').append(args[i].trim());
        }
        this.sizeName = sb.toString();
    }

    @Override
    public String programName() {
        return "a2a-task";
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
        return List.of("server", "exec", "client");
    }

    @Override
    public List<String> visibleRoles() {
        return List.of("client", "server");
    }

    /** The shared objects' processes, as the threads see them (index 1 and 2 for instances and children). */
    record Objects(Tid busq, Tid store, Tid qmap, Tid[] children, Tid[] mlock, Tid[] mclosed, Tid[] cq,
            Tid[] clock, Tid[] cclosed, Tid[] pend, Tid[] subm, Tid capt, Tid err, Tid done, Tid latch) {}

    @Override
    public void run() {
        MpProcess.Pending server = MpProcess.create("server");
        MpProcess.Pending exec = MpProcess.create("exec");
        MpProcess.Pending client = MpProcess.create("client");
        MpProcess.Pending[] th = new MpProcess.Pending[CALLERS];
        for (int i = 0; i < CALLERS; i++) {
            th[i] = MpProcess.createDaemon();
        }
        Tid[] callers = new Tid[CALLERS];
        for (int i = 0; i < CALLERS; i++) {
            callers[i] = th[i].tid();
        }
        List<MpProcess.Pending> objs = new ArrayList<>();
        List<Runnable> objStarts = new ArrayList<>();
        Tid busq = object(objs, objStarts, () -> queueObject(callers));
        Tid store = object(objs, objStarts, () -> cellObject(callers));
        Tid qmap = object(objs, objStarts, () -> cellObject(callers));
        Tid[] children = new Tid[3];
        Tid[] mlock = new Tid[3];
        Tid[] mclosed = new Tid[3];
        Tid[] cq = new Tid[3];
        Tid[] clock = new Tid[3];
        Tid[] cclosed = new Tid[3];
        Tid[] pend = new Tid[3];
        Tid[] subm = new Tid[3];
        for (int i = 1; i <= 2; i++) {
            children[i] = object(objs, objStarts, () -> listObject(callers));
            mlock[i] = object(objs, objStarts, () -> lockObject(callers));
            mclosed[i] = object(objs, objStarts, () -> cellObject(callers));
            cq[i] = object(objs, objStarts, () -> queueObject(callers));
            clock[i] = object(objs, objStarts, () -> lockObject(callers));
            cclosed[i] = object(objs, objStarts, () -> cellObject(callers));
            pend[i] = object(objs, objStarts, () -> cellObject(callers));
            subm[i] = object(objs, objStarts, () -> cellObject(callers));
        }
        Tid capt = object(objs, objStarts, () -> cellObject(callers));
        Tid err = object(objs, objStarts, () -> cellObject(callers));
        Tid done = object(objs, objStarts, () -> futureObject(callers));
        Tid latch = object(objs, objStarts, () -> latchObject(callers));
        Objects o = new Objects(busq, store, qmap, children, mlock, mclosed, cq, clock, cclosed, pend, subm, capt,
                err, done, latch);
        Tid s = server.tid();
        Tid e = exec.tid();
        th[SEND].start(() -> send(s, o, callers));
        th[AGENT].start(() -> agent(s, e, o));
        th[BUS].start(() -> bus(o));
        th[CONS1].start(() -> consumer(s, o, 1, CONS1));
        th[CONS2].start(() -> consumer(s, o, 2, CONS2));
        th[CANCEL].start(() -> cancel(s, o, callers));
        th[SUB2].start(() -> sub2(o, callers));
        th[GET].start(() -> get(s, o));
        for (int i = 0; i < objs.size(); i++) {
            objs.get(i).start(objStarts.get(i));
        }
        List<MpProcess.Handle> hs = List.of(
                server.start(() -> server(client.tid(), e, callers)),
                exec.start(() -> exec(s, callers[AGENT])),
                client.start(() -> client(s)));
        for (MpProcess.Handle hd : hs) {
            hd.await();
        }
    }

    private static Tid object(List<MpProcess.Pending> objs, List<Runnable> starts, Runnable body) {
        MpProcess.Pending p = MpProcess.createDaemon();
        objs.add(p);
        starts.add(body);
        return p.tid();
    }

    // ---------------------------------------------------------------- environment (A2ATaskFixed, column Old)

    /** The request a client-bound message answers or belongs to. */
    private static int reqOf(MpMessage m) {
        if (m instanceof TaskItem x) {
            return x.req();
        } else if (m instanceof Status x) {
            return x.req();
        } else if (m instanceof StreamClose x) {
            return x.req();
        } else if (m instanceof MessageItem x) {
            return x.req();
        } else if (m instanceof CancelOk x) {
            return x.req();
        } else if (m instanceof CancelErr x) {
            return x.req();
        } else if (m instanceof GetOk x) {
            return x.req();
        } else if (m instanceof Err x) {
            return x.req();
        }
        throw new IllegalStateException("unexpected " + m);
    }

    /** A2ATaskFixed {@code client} without {@code recancel}. */
    private static void client(Tid server) {
        Channel.send(M, server, new SendStream(1));
        boolean canc = false;
        boolean answered = false;
        boolean closed = false;
        while (!(closed && (!canc || answered))) {
            MpMessage m = Channel.recv(M);
            if (m instanceof Status st && st.req() == 1 && st.state() == State.Working && !st.fin()
                    && !canc && !closed) {
                Channel.send(M, server, new Cancel(2, T1));
                canc = true;
            } else if (m instanceof StreamClose sc && sc.req() == 1) {
                closed = true;
            } else if (reqOf(m) == 2) {
                answered = true;
            }
        }
        Channel.send(M, server, new Get(3, T1));
        while (reqOf(Channel.recv(M)) != 3) {
            // other requests' messages are consumed
        }
        Channel.send(M, server, new Shutdown());
    }

    private static boolean choose(int fixed) {
        return fixed == 0 ? Nondet.chooseBoolean() : fixed == 1;
    }

    /**
     * A2ATaskFixed's executor with {@code n} ({@code callLlm}), each report sent only after the agent thread's
     * {@code JNext}; then {@code JReturned} to the agent after one more {@code JNext}. As in A2ATaskFixed's
     * {@code exec} (its loop runs {@code callLlm} to the end before it reads the next message), a {@code CancelCb}
     * is answered with {@code Canceled} only after the script, so the server receives the executor's messages in
     * the same order as there. {@code Shutdown}: it ends.
     */
    private void exec(Tid server, Tid agent) {
        MpMessage first = Channel.recv(M, x -> x instanceof Exec || x instanceof Shutdown);
        if (first instanceof Shutdown) {
            return;
        }
        if (!script(server)) {
            return;
        }
        if (!awaitNext(server)) {
            return;
        }
        Channel.send(M, agent, new JReturned());
        while (true) {
            MpMessage m = Channel.recv(M, x -> x instanceof CancelCb || x instanceof Shutdown);
            if (m instanceof Shutdown) {
                return;
            }
            Channel.send(M, server, new Canceled(T1));
        }
    }

    /** {@code callLlm}; false if {@code Shutdown} came first. */
    private boolean script(Tid server) {
        if (!awaitNext(server)) {
            return false;
        }
        if (choose(message)) {
            Channel.send(M, server, new Reply(T1));
            return true;
        }
        Channel.send(M, server, choose(submit) ? new Submit(T1) : new Working(T1));
        boolean at = choose(complete);
        if (!awaitNext(server)) {
            return false;
        }
        if (at) {
            Channel.send(M, server, new Completed(T1));
            return true;
        }
        Channel.send(M, server, new Working(T1));
        if (Nondet.chooseBoolean()) {
            if (!awaitNext(server)) {
                return false;
            }
            Channel.send(M, server, new Completed(T1));
        }
        return true;
    }

    /** Waits for the agent's {@code JNext}; a {@code CancelCb} stays queued until the script ends. */
    private static boolean awaitNext(Tid server) {
        return Channel.recv(M, x -> x instanceof JNext || x instanceof Shutdown) instanceof JNext;
    }

    // ---------------------------------------------------------------- the wire (visible)

    private static State st(int s) {
        return switch (s) {
            case SUBMITTED -> State.Submitted;
            case WORKING -> State.Working;
            case COMPLETED -> State.Completed;
            case CANCELED -> State.Canceled;
            default -> throw new IllegalStateException("no state " + s);
        };
    }

    /** The wire: relays and renders (A2ATaskFixed's stream and answers). */
    private static void server(Tid client, Tid exec, Tid[] th) {
        while (true) {
            MpMessage m = Channel.recv(M);
            if (m instanceof SendStream) {
                Channel.send(M, th[SEND], new JSendStream());
            } else if (m instanceof Cancel) {
                Channel.send(M, th[CANCEL], new JCancel());
            } else if (m instanceof Get) {
                Channel.send(M, th[GET], new JGet());
            } else if (m instanceof Shutdown) {
                Channel.send(M, exec, new Shutdown());
                return;
            } else if (m instanceof JExec) {
                Channel.send(M, exec, new Exec(T1));
            } else if (m instanceof Submit) {
                Channel.send(M, th[AGENT], new JReport(TASK + SUBMITTED));
            } else if (m instanceof Working) {
                Channel.send(M, th[AGENT], new JReport(STATUS + WORKING));
            } else if (m instanceof Completed) {
                Channel.send(M, th[AGENT], new JReport(STATUS + COMPLETED));
            } else if (m instanceof Reply) {
                Channel.send(M, th[AGENT], new JReport(MESSAGE));
            } else if (m instanceof JCancelCb) {
                Channel.send(M, exec, new CancelCb(T1));
            } else if (m instanceof Canceled) {
                Channel.send(M, th[CANCEL], new JCanceled());
            } else if (m instanceof JStream w) {
                Channel.send(M, client, render(w.code()));
            } else if (m instanceof JCancelAnswer a) {
                Channel.send(M, client, a.outcome() == 1 ? new CancelOk(2, T1, State.Canceled)
                        : a.outcome() == 2 ? new CancelErr(2, Code.TaskNotCancelable) : new Err(2, "*"));
            } else if (m instanceof JGetAnswer a) {
                Channel.send(M, client, a.state() == 0 ? new Err(3, "*") : new GetOk(3, T1, st(a.state())));
            } else {
                throw new IllegalStateException("server: unexpected " + m);
            }
        }
    }

    /** Stream 1's item for an event code (the transport's conversion, as A2ATaskFixed.consumeAtStream). */
    private static MpMessage render(int code) {
        if (code == CLOSE) {
            return new StreamClose(1);
        }
        return switch (kind(code)) {
            case TASK -> new TaskItem(1, T1, st(state(code)));
            case STATUS -> new Status(1, T1, st(state(code)), finalState(state(code)));
            case MESSAGE -> new MessageItem(1);
            case ERROR -> new Err(1, "*");
            default -> throw new IllegalStateException("render: " + code);
        };
    }

    // ---------------------------------------------------------------- object access

    /** One request to an object, then its reply. */
    private static int call(Tid object, int caller, int op, int arg) {
        Channel.send(M, object, new JReq(caller, op, arg));
        return Channel.recv(M, JRep.class).value();
    }

    // ---------------------------------------------------------------- the SDK's threads

    /** DRH 1050-1240 (MAP 13.4). */
    private static void send(Tid server, Objects o, Tid[] th) {
        Channel.recv(M, JSendStream.class);
        // DRH 1088-1089 registerInitialMessage/Task: R4, the bus's local state.
        int k = createOrTap(o, SEND, 1);
        if (k != 1) {
            throw new IllegalStateException("send: instance " + k);
        }
        // DRH 1119 registerAndExecuteAgentAsync: runAsync (1522); the whenComplete body and runningAgents: R3/R4.
        Channel.send(M, th[AGENT], new JStart(0));
        // DRH 1221-1237 finally: runningAgents.remove (R4), cleanupProducer (logging only). The transport then
        // subscribes the returned publisher: EC 102 starts stream 1's polling loop.
        Channel.send(M, th[CONS1], new JStart(k));
    }

    /**
     * IQM 101-142 for the caller, then the tap (EQ 575-577) of child {@code child}. A new main queue is instance
     * {@code child} (send creates 1, the cancel 2). Returns the instance tapped.
     */
    private static int createOrTap(Objects o, int self, int child) {
        int k = call(o.qmap(), self, GETV, 0); // IQM 103
        if (k != 0 && call(o.mclosed()[k], self, GETV, 0) == 1) { // IQM 107
            int s = call(o.store(), self, GETV, 0); // IQM 108, TS 274
            if (finalState(s)) {
                call(o.qmap(), self, REMOVE, 0); // IQM 111
                k = 0;
            }
        }
        if (k == 0) {
            int prev = call(o.qmap(), self, PUT_IF_ABSENT, child); // IQM 124-125
            k = prev == 0 ? child : prev;
        }
        call(o.children()[k], self, ADD, child); // EQ 576; DTSLH onSubscribe is empty
        return k;
    }

    /** The agent's runnable (DRH 1472-1505): the executor's reports, each enqueued on child 1's parent. */
    private static void agent(Tid server, Tid exec, Objects o) {
        Channel.recv(M, JStart.class);
        Channel.send(M, server, new JExec());
        while (true) {
            Channel.send(M, exec, new JNext());
            MpMessage m = Channel.recv(M, x -> x instanceof JReport || x instanceof JReturned);
            if (m instanceof JReturned) {
                return; // the whenComplete body: R3 (MAP 13.4)
            }
            enqueue(o, AGENT, 1, ((JReport) m).event());
        }
    }

    /** EQ 628-695 on instance {@code k} (MAP 13.4.1). */
    private static void enqueue(Objects o, int self, int k, int ev) {
        boolean fin = eqFinal(ev);
        List<Integer> awaiting = new ArrayList<>();
        if (fin) {
            for (int c : children(call(o.children()[k], self, SNAPSHOT, 0))) { // EQ 647
                if (expectFinalEvent(o, self, c)) {
                    awaiting.add(c);
                }
            }
        }
        // EQ 657 semaphore.acquire: R6.
        if (fin) {
            for (int c : children(call(o.children()[k], self, SNAPSHOT, 0))) { // EQ 670
                if (!awaiting.contains(c) && expectFinalEvent(o, self, c)) {
                    awaiting.add(c);
                }
            }
            if (awaiting.size() == 2 && Nondet.chooseBoolean()) {
                java.util.Collections.reverse(awaiting); // EQ 645, 675: a HashSet's order is unspecified
            }
            for (int c : awaiting) {
                submitExpectedFinalEvent(o, self, c); // EQ 675
            }
        }
        call(o.busq(), self, OFFER, k * 100 + ev); // EQ 685, MEB 20
    }

    /** A children snapshot, encoded as decimal digits in tap order. */
    private static List<Integer> children(int code) {
        List<Integer> l = new ArrayList<>();
        String s = Integer.toString(code);
        if (code != 0) {
            for (char ch : s.toCharArray()) {
                l.add(ch - '0');
            }
        }
        return l;
    }

    /** EQ 1107-1113. */
    private static boolean expectFinalEvent(Objects o, int self, int c) {
        call(o.clock()[c], self, ACQUIRE, 0);
        boolean ok = call(o.cclosed()[c], self, GETV, 0) == 0;
        if (ok) {
            int p = call(o.pend()[c], self, GETV, 0);
            call(o.pend()[c], self, SETV, p + 1);
        }
        call(o.clock()[c], self, RELEASE, 0);
        return ok;
    }

    /** EQ 1116-1123. */
    private static void submitExpectedFinalEvent(Objects o, int self, int c) {
        call(o.clock()[c], self, ACQUIRE, 0);
        if (call(o.pend()[c], self, GETV, 0) > 0) { // EQ 1117
            int p = call(o.pend()[c], self, GETV, 0); // EQ 1118, pendingFinalEvents--
            call(o.pend()[c], self, SETV, p - 1);
            if (call(o.cclosed()[c], self, GETV, 0) == 0) {
                int s = call(o.subm()[c], self, GETV, 0);
                call(o.subm()[c], self, SETV, s + 1);
            }
        }
        call(o.clock()[c], self, RELEASE, 0);
    }

    /** EQ 1066-1067. */
    private static boolean isAwaitingFinalEvent(Objects o, int self, int c) {
        call(o.clock()[c], self, ACQUIRE, 0);
        boolean aw = call(o.pend()[c], self, GETV, 0) > 0 || call(o.subm()[c], self, GETV, 0) > 0;
        call(o.clock()[c], self, RELEASE, 0);
        return aw;
    }

    /** The bus processor (MEBP 241-371, MAP 13.4). */
    private static void bus(Objects o) {
        boolean initialRegistered = true; // DRH 1088-1089 before the agent starts (R4); cleared at MEBP 285-288
        while (true) {
            int item = call(o.busq(), BUS, TAKE, 0); // MEB 37
            int k = item / 100;
            int ev = item % 100;
            int kd = kind(ev);
            boolean ok = true;
            if (kd == STATUS) {
                if (initialRegistered && call(o.store(), BUS, GETV, 0) == 0) { // MEBP 396-397
                    call(o.store(), BUS, SETV, SUBMITTED); // MEBP 398
                }
                int cur = call(o.store(), BUS, GETV, 0); // TM 259
                if (cur == 0) {
                    call(o.store(), BUS, SETV, SUBMITTED); // TM 262-263
                    cur = SUBMITTED;
                }
                if (finalState(cur) && cur != state(ev)) { // TM 290
                    ok = false;
                } else {
                    call(o.store(), BUS, SETV, state(ev)); // TM 130
                }
            } else if (kd == TASK) {
                int cur = call(o.store(), BUS, GETV, 0); // TM 73 -> 62
                if (cur != 0 && finalState(cur) && cur != state(ev)) { // TM 86-89
                    ok = false;
                } else {
                    call(o.store(), BUS, SETV, state(ev)); // TM 90
                }
            } else if (kd != MESSAGE) {
                throw new IllegalStateException("bus: an error event was enqueued: outside the scenario");
            }
            if (kd == TASK || kd == STATUS) {
                initialRegistered = false; // MEBP 285-288
            }
            int dist = ok ? ev : ERROR; // MEBP 292-293, 314-318
            // MEBP 324-327 push: projected away; 331, 341-348, 357-363, 368: dropped (MAP 13.4).
            for (int c : children(call(o.children()[k], BUS, SNAPSHOT, 0))) { // EQ 821
                if (call(o.cclosed()[c], BUS, GETV, 0) == 1 && !isAwaitingFinalEvent(o, BUS, c)) { // EQ 829
                    continue;
                }
                call(o.cq()[c], BUS, OFFER, dist); // EQ 989 (985: R1/R2)
                if (eqFinal(dist)) { // EQ 996-1002
                    call(o.clock()[c], BUS, ACQUIRE, 0);
                    if (call(o.subm()[c], BUS, GETV, 0) > 0) { // EQ 998
                        int s = call(o.subm()[c], BUS, GETV, 0); // EQ 999, submittedFinalEvents--
                        call(o.subm()[c], BUS, SETV, s - 1);
                    }
                    call(o.clock()[c], BUS, RELEASE, 0);
                }
            }
        }
    }

    /**
     * EC 102-318 on child {@code c} of instance {@code k}: stream 1 ({@code c} = 1, writing to the wire through the
     * stream's pipeline) or the cancel's consumer ({@code c} = 2, with RA's callbacks, RA 96-208). The instance is
     * the one the child was tapped on, carried by the start message.
     */
    private static void consumer(Tid server, Objects o, int c, int self) {
        int k = Channel.recv(M, JStart.class).instance();
        boolean firstEventSeen = false; // DRH 1264, the prepend's local state
        while (true) {
            int ev = call(o.cq()[c], self, TAKE, 0); // EC 131, EQ 1039 (C8); 107, 114, 129-130, 1017, 1022 dropped
            int kd = kind(ev);
            if (kd == ERROR) { // EC 240-244: the tube fails; the child is not closed
                if (c == 1) {
                    Channel.send(M, server, new JStream(ERROR)); // the transport's error item
                    Channel.send(M, server, new JStream(CLOSE));
                } else {
                    call(o.err(), self, SETV, 1); // RA 200
                    call(o.done(), self, COMPLETE, EXCEPTIONAL); // RA 201-202
                }
                return;
            }
            if (c == 1) { // EC 274 tube.send: the stream's pipeline (DRH 1132-1152, prepend 1261-1283)
                if (!firstEventSeen) {
                    firstEventSeen = true;
                    if (kd == STATUS) {
                        Channel.send(M, server, new JStream(TASK + SUBMITTED)); // initialTask, DRH 1072-1078
                    }
                }
                Channel.send(M, server, new JStream(ev));
            } else { // RA 96-195
                if (kd == MESSAGE) {
                    throw new IllegalStateException("a Message reached the cancel's consumer: outside the scenario");
                }
                if (kd == TASK) {
                    call(o.capt(), self, SETV, state(ev)); // RA 118 (117: R1)
                }
                call(o.done(), self, COMPLETE, NORMAL); // RA 159, 171 (170: R3)
            }
            boolean fin = kd == MESSAGE || ((kd == STATUS || kd == TASK) && finalState(state(ev))); // EC 248-256
            if (fin) {
                closeChild(o, self, c, k); // EC 280
                if (c == 1) {
                    Channel.send(M, server, new JStream(CLOSE)); // EC 297, 309-312 tube.complete
                } else {
                    call(o.done(), self, COMPLETE, NORMAL); // RA 203-206
                }
                return;
            }
        }
    }

    /** EQ 1166-1178, 478-488, 774-809, 904-921 and IQM 190-211 (MAP 13.4). */
    private static void closeChild(Objects o, int self, int c, int k) {
        call(o.clock()[c], self, ACQUIRE, 0);
        if (call(o.cclosed()[c], self, GETV, 0) == 0) { // EQ 480
            call(o.cclosed()[c], self, SETV, 1); // EQ 487; onClose(false) is empty
        }
        call(o.clock()[c], self, RELEASE, 0);
        if (call(o.children()[k], self, REMOVE, c) == 0) { // EQ 775
            return;
        }
        if (call(o.children()[k], self, IS_EMPTY, 0) == 0) { // EQ 789; onUnsubscribe is empty
            return;
        }
        if (!finalState(call(o.store(), self, GETV, 0))) { // EQ 798, TS 274
            return;
        }
        if (call(o.mclosed()[k], self, GETV, 0) == 1) { // EQ 905
            return;
        }
        if (finalState(call(o.store(), self, GETV, 0))) { // IQM 195
            call(o.qmap(), self, REMOVE, 0); // IQM 204
        }
        call(o.mlock()[k], self, ACQUIRE, 0); // EQ 920 -> 479
        if (call(o.mclosed()[k], self, GETV, 0) == 0) { // EQ 480
            call(o.mclosed()[k], self, SETV, 1); // EQ 487
        }
        call(o.mlock()[k], self, RELEASE, 0);
    }

    /** DRH 705-800 with RA 72-266 (MAP 13.4). */
    private static void cancel(Tid server, Objects o, Tid[] th) {
        Channel.recv(M, JCancel.class);
        // DRH 710-720 cancelLocks and the per-task monitor: R5.
        int s = call(o.store(), CANCEL, GETV, 0); // DRH 726
        if (s == 0) {
            Channel.send(M, server, new JCancelAnswer(3)); // DRH 727-729 TaskNotFoundError
            return;
        }
        if (finalState(s)) {
            Channel.send(M, server, new JCancelAnswer(2)); // DRH 732-735
            return;
        }
        int k = createOrTap(o, CANCEL, 2); // DRH 746
        Channel.send(M, server, new JCancelCb()); // DRH 764
        Channel.recv(M, JCanceled.class);
        enqueue(o, CANCEL, k, STATUS + CANCELED); // AE 389 -> 147, EQ 964-971
        // DRH 781 runningAgents.get: R4 (empty).
        Channel.send(M, th[SUB2], new JStart(k)); // RA 90
        call(o.latch(), CANCEL, AWAIT, 0); // RA 215
        int outcome;
        if (call(o.done(), CANCEL, JOIN, 0) == EXCEPTIONAL) { // RA 223-231
            outcome = 3;
        } else if (call(o.err(), CANCEL, GETV, 0) == 1) { // RA 238-240
            outcome = 3;
        } else {
            // RA 245 message: R2.
            int t = call(o.capt(), CANCEL, GETV, 0); // RA 247
            if (t == 0) {
                t = call(o.store(), CANCEL, GETV, 0); // RA 253 -> 269, TM 62
            }
            if (t == 0) {
                outcome = 3; // RA 258-260
            } else {
                outcome = t == CANCELED ? 1 : 2; // DRH 790-797
            }
        }
        // DRH 720 cancelLocks.remove and the monitor exit: R5; then the answer is written.
        Channel.send(M, server, new JCancelAnswer(outcome));
    }

    /** RA 90-93. */
    private static void sub2(Objects o, Tid[] th) {
        int k = Channel.recv(M, JStart.class).instance();
        call(o.latch(), SUB2, COUNT_DOWN, 0); // RA 92
        Channel.send(M, th[CONS2], new JStart(k)); // RA 93, EC 102
    }

    /** DRH 564-575. */
    private static void get(Tid server, Objects o) {
        Channel.recv(M, JGet.class);
        Channel.send(M, server, new JGetAnswer(call(o.store(), GET, GETV, 0))); // DRH 568
    }

    // ---------------------------------------------------------------- the shared objects

    /** A variable (volatile field, AtomicReference, or a one-key ConcurrentHashMap entry), initially 0. */
    private static void cellObject(Tid[] callers) {
        int v = 0;
        while (true) {
            JReq r = Channel.recv(M, JReq.class);
            int reply;
            switch (r.op()) {
                case GETV -> reply = v;
                case SETV -> {
                    v = r.arg();
                    reply = 0;
                }
                case PUT_IF_ABSENT -> {
                    reply = v;
                    if (v == 0) {
                        v = r.arg();
                    }
                }
                case REMOVE -> {
                    reply = v;
                    v = 0;
                }
                default -> throw new IllegalStateException("cell: op " + r.op());
            }
            Channel.send(M, callers[r.caller()], new JRep(reply));
        }
    }

    /** A monitor: an acquire is answered only while free; Must chooses among waiting acquires. */
    private static void lockObject(Tid[] callers) {
        boolean held = false;
        while (true) {
            boolean h = held;
            JReq r = (JReq) Channel.recv(M, x -> x instanceof JReq q && (h ? q.op() == RELEASE : q.op() == ACQUIRE));
            held = r.op() == ACQUIRE;
            Channel.send(M, callers[r.caller()], new JRep(0));
        }
    }

    /** A FIFO queue (LinkedBlockingQueue/Deque, never full here): a take is answered only when non-empty. */
    private static void queueObject(Tid[] callers) {
        ArrayDeque<Integer> q = new ArrayDeque<>();
        while (true) {
            boolean nonEmpty = !q.isEmpty();
            JReq r = (JReq) Channel.recv(M, x -> x instanceof JReq j && (j.op() == OFFER || nonEmpty));
            if (r.op() == OFFER) {
                q.add(r.arg());
                Channel.send(M, callers[r.caller()], new JRep(0));
            } else if (r.op() == TAKE) {
                Channel.send(M, callers[r.caller()], new JRep(q.poll()));
            } else {
                throw new IllegalStateException("queue: op " + r.op());
            }
        }
    }

    /** A main queue's children (CopyOnWriteArrayList): add, snapshot (digits in order), remove, isEmpty. */
    private static void listObject(Tid[] callers) {
        List<Integer> l = new ArrayList<>();
        while (true) {
            JReq r = Channel.recv(M, JReq.class);
            int reply;
            switch (r.op()) {
                case ADD -> {
                    l.add(r.arg());
                    reply = 0;
                }
                case SNAPSHOT -> {
                    int code = 0;
                    for (int c : l) {
                        code = code * 10 + c;
                    }
                    reply = code;
                }
                case REMOVE -> reply = l.remove(Integer.valueOf(r.arg())) ? 1 : 0;
                case IS_EMPTY -> reply = l.isEmpty() ? 1 : 0;
                default -> throw new IllegalStateException("list: op " + r.op());
            }
            Channel.send(M, callers[r.caller()], new JRep(reply));
        }
    }

    /** A CompletableFuture&lt;Void&gt;: the first completion wins; a join is answered once it is done. */
    private static void futureObject(Tid[] callers) {
        int outcome = 0;
        while (true) {
            boolean isDone = outcome != 0;
            JReq r = (JReq) Channel.recv(M, x -> x instanceof JReq j && (j.op() == COMPLETE || isDone));
            if (r.op() == COMPLETE) {
                if (outcome == 0) {
                    outcome = r.arg();
                }
                Channel.send(M, callers[r.caller()], new JRep(0));
            } else if (r.op() == JOIN) {
                Channel.send(M, callers[r.caller()], new JRep(outcome));
            } else {
                throw new IllegalStateException("future: op " + r.op());
            }
        }
    }

    /** A CountDownLatch(1): an await is answered once the count is 0. */
    private static void latchObject(Tid[] callers) {
        boolean open = false;
        while (true) {
            boolean isOpen = open;
            JReq r = (JReq) Channel.recv(M, x -> x instanceof JReq j && (j.op() == COUNT_DOWN || isOpen));
            if (r.op() == COUNT_DOWN) {
                open = true;
            } else if (r.op() != AWAIT) {
                throw new IllegalStateException("latch: op " + r.op());
            }
            Channel.send(M, callers[r.caller()], new JRep(0));
        }
    }
}
