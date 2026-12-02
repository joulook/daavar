package bench.a2a_task;

import org.mpi_sws.jmc.api.mp.Channel;
import org.mpi_sws.jmc.api.mp.MpProcess;
import org.mpi_sws.jmc.api.mp.Nondet;
import org.mpi_sws.jmc.api.mp.Visibility;
import org.mpi_sws.jmc.mp.events.CommunicationModel;
import org.mpi_sws.jmc.mp.events.MpMessage;
import org.mpi_sws.jmc.mp.events.Tid;
import org.mpi_sws.jmc.mp.launch.MpProgram;
import org.mpi_sws.jmc.mp.summary.Tag;

import java.util.ArrayList;
import java.util.List;

/**
 * One A2A task, one stream, a cancel racing the task's completion: the server core of the FIXED a2a-java
 * rewritten as one sequential process, with the subscribe-window fix.
 *
 * <p>This class is {@link A2ATaskFixed} with one change, in experiment 4 only: the subscribe-window fix of
 * a2a-java (local branch {@code fix/subscribe-window} on 369ee867, not upstream). There, {@code onSubscribeToTask}
 * reads the task and taps its queue inside {@code MainEventBusProcessor.withEventProcessingPaused} (cited
 * {@code DRH''}/{@code MEBP''}), and the bus holds the same lock from persisting an event to distributing it. So no
 * event is committed between the read and the tap: an accepted {@code ?Subscribe} attaches its child in its own
 * step. The server still sends {@code Tap{req}} to itself last in that step, as the vocabulary requires, and
 * {@code ?Tap} only discharges it, as the Rust twin's early branch does. Column {@code Old} runs exactly
 * {@link A2ATaskFixed}'s code.
 *
 * <p>Fixed SDK: {@link A2ATask} with the task-first-stream patch applied (the patch is built on a2a-java main
 * 586fdd54). Patched lines cited as {@code DRH'}/{@code MEBP'} with their line in the patched source. Only the
 * streaming send changes: when the stream's first executor event is a status update, the stream begins with the
 * baseline Task (SUBMITTED for a new task), then that event; a first Task or Message passes unchanged. Everything
 * else (messages, roles, client, executors, store, blocking/cancel/get paths) is {@link A2ATask} verbatim; the line
 * citations without a prime refer to f40664f8, as there.
 *
 * <p>Experiment 4 (columns A-D): the subscribe, the stream close and the end of the subscriber are those of
 * a2a-java {@code 369ee86771f561c4596ab7c22e3bccb3415c301e}, whose request handler, event bus and queues equal the
 * patched source above. Citations marked {@code @369ee867} refer to that commit; the JSON-RPC route is
 * {@code reference/jsonrpc/.../A2AServerRoutes} (RT) and the SSE writer
 * {@code reference/common/.../SseResponseWriter} (SRW); {@code InMemoryQueueManager} is IQM and {@code AsyncUtils}
 * AU. With the subscribe-window fix (above), {@code ?Subscribe} reads the store, answers (refusal, or the snapshot and
 * a {@code Tap} to the server itself) and attaches the stream's child in the same step; {@code ?Tap} only discharges
 * the self-message. Every event is therefore in the snapshot or reaches the new stream.
 *
 * <p>Source: a2aproject/a2a-java at {@code f40664f85f61d232fc794dfe9b7cdc8557bcd7b8},
 * {@code server-common/src/main/java/org/a2aproject/sdk/server/}: {@code requesthandlers/DefaultRequestHandler}
 * (DRH), {@code events/MainEventBusProcessor} (MEBP), {@code events/EventQueue} (EQ),
 * {@code events/EventConsumer} (EC), {@code tasks/TaskManager} (TM), {@code tasks/ResultAggregator}
 * (RA), {@code tasks/InMemoryTaskStore}; the JSON-RPC transport's
 * {@code transport/jsonrpc/src/main/java/org/a2aproject/sdk/transport/jsonrpc/handler/JSONRPCHandler}
 * (JH). Line numbers below refer to that commit.
 *
 * <p>Abstraction: the server handles each incoming message in one atomic step, and a step ends at
 * every external wait. The agent executor is the process {@code exec}, which is not visible. The bus processor's
 * commit and distribution of an executor event (MEBP 217-312) run in the step that receives that
 * event. The cancel's synchronous call of the executor's {@code cancel} (DRH 761) is an external
 * wait: the server sends {@code CancelCb} and returns to its mailbox; the call returns when the
 * executor's {@code Canceled} arrives (the scripted {@code cancel} emits exactly that one event and
 * returns). The subscribers' consumers are independent threads (EC 101), so the outputs one step
 * produces for different subscribers are sent in any interleaving that keeps each subscriber's own
 * order.
 *
 * <p>Arguments: the Rust twin's ARGS, {@code <impl|impl2|impl2g>,<a|b|n>[,<option>]}. In {@code n}
 * the executor is the agent's model as a nondeterministic procedure ({@code call_llm}): it answers
 * a plain Message ({@code Reply}, relayed as one {@code MessageItem} after which the stream closes),
 * or opens a task, reporting {@code Submit} or {@code Working} first, then {@code Completed} at once
 * or {@code Working} and then {@code Completed} or nothing more. {@code a} and {@code b} are its two
 * former fixed scripts ({@code Submit} first, or {@code Working} first, then {@code Completed} or
 * nothing). {@code recancel} (one server only) adds a second cancel after the {@code Get} unless the
 * stream carried a Message. For the delegation scenario with {@code n} the option is a part of the
 * exploration: {@code local}, {@code deleg}, {@code delegmsg}, {@code delegtask[-<s|w>[<c|w>]]}.
 * Visible: {@code client} and {@code server}, every send and receive; {@code exec} is not visible.
 * Model: fifo. The messages, the client and the executor mirror the Rust twin's ({@code msgs.rs},
 * {@code env.rs}) event for event.
 *
 * <p>Delegation, {@code impl2,<a|b|n>}: two instances of the same server. Instance A
 * ({@code serverA}) serves {@code client} and its executor {@code execA}. Instance B ({@code serverB})
 * serves {@code execA}, which delegates the task to it as an A2A client, and the single-server
 * executor {@code execB}. Visible: {@code client}, {@code serverA}, {@code serverB}.
 * {@code impl2g,<a|b|n>} is the same with the gated delegation contract: execA sends its cancel to B
 * only after B's stream has shown {@code Status{Working}}.
 *
 * <p>Experiment 4, {@code impl,<a|b|n>,col-<a|b|c|d>[,part-<msg|tasks|taskw>[,done-<yes|no>]]}: column A-D adds a
 * visible subscriber {@code sub} next to {@code client} and {@code server} (no {@code recancel}); {@code part-*}
 * (with {@code n} only) fixes the executor's first choice ({@code msg} the Message, {@code tasks} a task with
 * {@code Submit} first, {@code taskw} a task with {@code Working} first) and {@code done-*} (with {@code part-tasks}
 * or {@code part-taskw} only) its {@code Completed}-at-once choice. Every other form is column {@code Old} (no
 * {@code sub}). The client of these columns is {@link #client4}, the subscriber {@link #sub}; both mirror the Rust
 * twin's {@code env.rs} event for event. Requests 5 and 6 are {@code sub}'s, every other request the client's. The
 * server ends once it has the client's {@code Shutdown} and {@code sub}'s {@code End} and every cancel callback is
 * answered.
 *
 * <p>Termination (no daemons, no messages from main): the client's last send is {@code Shutdown};
 * the server records it and, once every cancel callback it sent has been answered by a
 * {@code Canceled}, sends {@code Shutdown} to the executor and ends; the executor ends on
 * {@code Shutdown}. This harness protocol is not part of a2a-java.
 */
public final class A2ATaskFixed2 implements MpProgram {

    /** Task states; {@code Completed} and {@code Canceled} are terminal. */
    public enum State { Submitted, Working, Completed, Canceled, AuthRequired }

    /** The code of a refused cancel. */
    public enum Code { TaskNotCancelable }

    /** The visible code of every other error: an observation says only "an error here". */
    private static final String ANY_ERROR = "*";

    /** The end of the run: client to server, then server to executor. */
    @Tag("Shutdown")
    public record Shutdown() implements MpMessage {}

    // ---- client -> server ----

    /** {@code message/stream}: a new task, streamed. */
    @Tag("SendStream")
    public record SendStream(int req) implements MpMessage {}

    /** {@code tasks/cancel}. */
    @Tag("Cancel")
    public record Cancel(int req, String task) implements MpMessage {}

    /** {@code tasks/get}. */
    @Tag("Get")
    public record Get(int req, String task) implements MpMessage {}

    // ---- server -> client ----

    /** A stream item carrying the Task object. */
    @Tag("TaskItem")
    public record TaskItem(int req, String task, State state) implements MpMessage {}

    /** A stream item carrying a status-update event; {@code fin} is true exactly on a terminal state. */
    @Tag("Status")
    public record Status(int req, String task, State state, boolean fin) implements MpMessage {}

    /** The end of the stream of request {@code req}. */
    @Tag("StreamClose")
    public record StreamClose(int req) implements MpMessage {}

    /** A successful cancel answer: the task as it is after the request. */
    @Tag("CancelOk")
    public record CancelOk(int req, String task, State state) implements MpMessage {}

    /** A cancel refused because the task is not cancelable. */
    @Tag("CancelErr")
    public record CancelErr(int req, Code code) implements MpMessage {}

    /** The answer to a read of the task. */
    @Tag("GetOk")
    public record GetOk(int req, String task, State state) implements MpMessage {}

    /** A stream item carrying a Message (the stream of a request answered without a task). */
    @Tag("MessageItem")
    public record MessageItem(int req) implements MpMessage {}

    /** Any other error, for any request; {@code code} is always {@code "*"}. */
    @Tag("Err")
    public record Err(int req, String code) implements MpMessage {}

    // ---- server <-> exec (observed at the server; the exec role is not visible) ----

    /** The executor has the task: a task snapshot in state submitted (variant a only). */
    @Tag("Submit")
    public record Submit(String task) implements MpMessage {}

    /** The executor is working on the task: a status update. */
    @Tag("Working")
    public record Working(String task) implements MpMessage {}

    /** The executor finished the task: a status update. */
    @Tag("Completed")
    public record Completed(String task) implements MpMessage {}

    /** The executor's {@code cancel} stopped the task: a status update. */
    @Tag("Canceled")
    public record Canceled(String task) implements MpMessage {}

    /** The executor answered with a plain Message instead of opening a task (internal). */
    @Tag("Reply")
    public record Reply(String task) implements MpMessage {}

    /** Start executing the task. */
    @Tag("Exec")
    public record Exec(String task) implements MpMessage {}

    /** Cancel callback: stop the task. */
    @Tag("CancelCb")
    public record CancelCb(String task) implements MpMessage {}

    // Experiment 5 (in-task authorisation). Exec -> server, in the server's word, auth scenarios only.
    // Names, field names and field order as msgs.rs; the tags are join keys.

    /**
     * The executor's report that the task needs a credential ({@code TASK_STATE_AUTH_REQUIRED}, AE 450-462).
     *
     * @param task the task id
     */
    @Tag("AuthRequired")
    public record AuthRequired(String task) implements MpMessage {}

    /**
     * The end of the executor's spontaneous reports for one {@code Exec} (callbacks are still answered after it).
     *
     * @param task the task id
     */
    @Tag("ExecDone")
    public record ExecDone(String task) implements MpMessage {}

    // Wholly hidden: exec <-> authority.

    /**
     * Exec asks the authority for the credential of a task.
     *
     * @param task the task id
     */
    @Tag("NeedCred")
    public record NeedCred(String task) implements MpMessage {}

    /**
     * The authority's answer: the credential (branches c1, c2).
     *
     * @param task the task id
     */
    @Tag("Cred")
    public record Cred(String task) implements MpMessage {}

    /**
     * The authority's answer: no credential (branch c0).
     *
     * @param task the task id
     */
    @Tag("NoCred")
    public record NoCred(String task) implements MpMessage {}

    // ---- experiment 4 (columns A-D only) ----

    /** The code of a refused subscribe ({@code SubErr}). */
    public enum SubCode { TaskNotFound, UnsupportedOperation, Other }

    /** Subscribe to the task's updates (from {@code sub}; request 5, or 6 in column C). */
    @Tag("Subscribe")
    public record Subscribe(int req, String task) implements MpMessage {}

    /** Close the stream of request {@code req} (from {@code client}, request 1, or {@code sub}, request 5); no answer. */
    @Tag("Disconnect")
    public record Disconnect(int req) implements MpMessage {}

    /** The subscriber's last message (its counterpart of the client's {@code Shutdown}). */
    @Tag("End")
    public record End() implements MpMessage {}

    /**
     * Experiment 6 ({@code sub-2}): the second subscriber's ({@code sub6}) last message, identifiable against
     * {@code sub}'s unit {@link End} (the Rust twin's {@code SubEnd{6}}); the server ends after both.
     */
    @Tag("SubEnd")
    public record SubEnd(int req) implements MpMessage {}

    /**
     * Experiment 6 ({@code cancel-between}), the hidden latch that gates the client (as the Rust twin's {@code Latch{n}}): from the server
     * to the client, latch 1 at the end of the step that took {@code ExecDone}, latch 2 once both subscribes are taken
     * and no {@code Tap} is outstanding; {@code n} is the number of messages the server had sent to the client before
     * it.
     */
    @Tag("Latch")
    public record Latch(int n) implements MpMessage {}

    /**
     * The server's message to itself (fifo): the attach step of an accepted {@code Subscribe{req,..}}, sent last in
     * the step that took that {@code Subscribe}, after {@code TaskItem{req,..}}; the stream is active from its receive.
     */
    @Tag("Tap")
    public record Tap(int req) implements MpMessage {}

    /** The refusal of a {@code Subscribe} of request {@code req}: no stream follows. */
    @Tag("SubErr")
    public record SubErr(int req, SubCode code) implements MpMessage {}

    /** From the client to the subscriber: the first response to request 1 was a stream item of the task. */
    @Tag("Go")
    public record Go(String task) implements MpMessage {}

    /** From the client to the subscriber: the first response to request 1 was not a task item. */
    @Tag("NoGo")
    public record NoGo() implements MpMessage {}

    /** Experiment 4's column: {@code Old} no subscriber (experiments 1-3, delegation); {@code A}-{@code D} with one. */
    private enum Column { Old, A, B, C, D }

    /** The split of a column by the executor's first choice: none, the Message, a task {@code Submit} first, a task {@code Working} first. */
    private enum Part { All, Msg, TaskS, TaskW }

    /** The secondary split: {@code Completed} at once ({@code Yes}) or {@code Working} first ({@code No}); none. */
    private enum Done { Any, Yes, No }

    /** Experiment 5 ({@code AuthArg}): the {@code auth-} argument; {@code Off} when none is given. */
    private enum AuthArg {
        Off, All, C0, C1, C2;

        /** An auth scenario: anything but {@code Off}. */
        boolean on() {
            return this != Off;
        }

        /** The credential outcome fixed in advance; null when open ({@code auth-all}) or {@code Off}. */
        Auth fixed() {
            return switch (this) {
                case C0 -> Auth.C0;
                case C1 -> Auth.C1;
                case C2 -> Auth.C2;
                default -> null;
            };
        }
    }

    /** Experiment 5 ({@code Auth}): branch (c)'s outcome, no credential (c0), Completed (c1), Working then Completed (c2). */
    private enum Auth { C0, C1, C2 }

    private static final CommunicationModel M = CommunicationModel.P2P;
    private static final String T1 = "t1";

    private final boolean submitFirst;
    private final boolean recancel;
    /** The delegation scenario: two server instances, the first one's executor a client of the second. */
    private final boolean delegation;
    /**
     * Delegation only: execA sends its cancel downstream only after the downstream stream has shown
     * {@code Status{Working}} (gated contract).
     */
    private final boolean gated;
    /** Variant {@code n}: the executor is the agent's model as a nondeterministic procedure. */
    private final boolean llm;
    /**
     * Delegation with {@code n} only, a part of the exploration: 0 every choice; 1 A answers
     * locally; 2 A delegates; 3 A delegates and B answers with a Message; 4 A delegates and B opens a
     * task.
     */
    private final int split;
    /** With split 4: B's first report, 0 any, 1 {@code Submit}, 2 {@code Working}. */
    private final int bKind;
    /** With split 4: B's continuation, 0 any, 1 {@code Completed} at once, 2 {@code Working} first. */
    private final int bCont;
    /** The variant and option fields, for the export header's size. */
    private final String sizeName;
    /** Experiment 4's column ({@code Old}: no subscriber). */
    private final Column column;
    /** Columns A-D only: the executor's first {@code call_llm} choice fixed in advance (split). */
    private final Part part;
    /** With {@code part} {@code TaskS} or {@code TaskW} only: the {@code Completed}-at-once choice fixed. */
    private final Done done;
    /**
     * Experiment 5 ({@code Args::auth}): the {@code auth-<k>} argument, {@code Off} when none is given. Anything but
     * {@code Off} is an auth scenario: exec's branch (c), the authority process, ExecDone. {@code Off} for every
     * legacy form, which then runs exactly as before.
     */
    private final AuthArg auth;
    /** Experiment 5 ({@code Args::cancel_auth}): the client's cancel fires on the AuthRequired status. */
    private final boolean cancelAuth;
    /**
     * Experiment 5 reduced cells ({@code Args::rep1}, variant n with an auth scenario only): {@link #callLlmAuth}'s
     * branch (c) follows one {@code Working} report instead of two.
     */
    private final boolean rep1;
    /**
     * Experiment 6 ({@code rep-0}; with {@code part-tasks}, auth and variant n only): no {@code Working} before
     * {@code AuthRequired}. With {@code part-tasks} the first report is {@code Submit}, so this suppresses the same
     * report as {@code rep-1}.
     */
    private final boolean rep0;
    /** Experiment 6 ({@code cancel-between}): the client cancels between turns, gated by a hidden latch. */
    private final boolean cancelBetween;
    /** Experiment 6 ({@code sub-2}): a second subscriber, {@code sub6}, on stream 6. */
    private final boolean sub2;

    /** The usage text of the constructor's arguments (MpLauncher's {@code Class:args} form). */
    public static final String USAGE = "usage: bench.a2a_task.A2ATaskFixed2:<impl|impl2|impl2g>,<a|b|n>[,recancel|local|deleg|delegmsg|delegtask[-<s|w>[<c|w>]]]"
            + " or <impl>,<a|b|n>,col-<a|b|c|d>[,part-<msg|tasks|taskw>[,done-<yes|no>]] (part-* with n only, done-* with part-tasks or part-taskw only)"
            + " or <impl>,<a|b|n>,col-<a|d>,auth-<c0|c1|c2|all>[,cancel-auth][,part-...][,done-...][,rep-1] (experiment 5; rep-1 with auth-* and n only)"
            + " or impl,n,col-a,auth-c0,part-tasks,done-no,rep-0,cancel-between,sub-2[,union] (experiment 6; union is"
            + " the specification side's and ignored here)";

    /** A bad argument: the reason and the usage text; MpLauncher reports it with exit 2. */
    private static IllegalArgumentException bad(String why) {
        return new IllegalArgumentException("A2ATaskFixed2: " + why + "; " + USAGE);
    }

    /**
     * @param args the Rust twin's ARGS fields: {@code impl}, {@code impl2} or {@code impl2g}; the
     *     variant {@code a}, {@code b} or {@code n}; optionally {@code recancel} (one server only) or,
     *     for the delegation scenario with {@code n}, a part: {@code local}, {@code deleg},
     *     {@code delegmsg}, {@code delegtask[-<s|w>[<c|w>]]}
     */
    public A2ATaskFixed2(String... args) {
        // Experiment 4: a third field col-* selects a column; then optionally part-*, done-*.
        Column col = Column.Old;
        if (args.length > 2) {
            col = switch (args[2].trim()) {
                case "col-a" -> Column.A;
                case "col-b" -> Column.B;
                case "col-c" -> Column.C;
                case "col-d" -> Column.D;
                default -> Column.Old;
            };
        }
        this.column = col;
        if (col != Column.Old) {
            if (args.length > 11) {
                throw bad("expected at most 11 arguments, got " + args.length);
            }
            if (!args[0].trim().equals("impl")) {
                throw bad(args[2].trim() + " runs with impl only");
            }
            String v = args[1].trim();
            if (!(v.equals("a") || v.equals("b") || v.equals("n"))) {
                throw bad("variant must be a, b or n, was " + args[1]);
            }
            // Keywords after col-*, in this order: auth-<k>, cancel-auth (experiment 5), part-*, done-*, rep-1 (experiment 5). The legacy
            // forms (part-* at 3, done-* at 4) parse as before.
            Part pt = Part.All;
            Done dn = Done.Any;
            AuthArg au = AuthArg.Off;
            boolean ca = false;
            boolean r1 = false;
            boolean r0 = false;
            boolean cb = false;
            boolean s2 = false;
            int stage = 0;
            String partArg = null;
            String doneArg = null;
            for (int i = 3; i < args.length; i++) {
                String a = args[i].trim();
                if (a.startsWith("auth-") && stage < 1) {
                    au = switch (a) {
                        case "auth-all" -> AuthArg.All;
                        case "auth-c0" -> AuthArg.C0;
                        case "auth-c1" -> AuthArg.C1;
                        case "auth-c2" -> AuthArg.C2;
                        default -> throw bad("unknown option " + a);
                    };
                    stage = 1;
                } else if (a.equals("cancel-auth") && stage == 1) {
                    ca = true;
                    stage = 2;
                } else if (a.startsWith("part-") && stage < 3) {
                    pt = switch (a) {
                        case "part-msg" -> Part.Msg;
                        case "part-tasks" -> Part.TaskS;
                        case "part-taskw" -> Part.TaskW;
                        default -> throw bad("unknown option " + a);
                    };
                    partArg = a;
                    stage = 3;
                } else if (a.startsWith("done-") && stage == 3) {
                    dn = switch (a) {
                        case "done-yes" -> Done.Yes;
                        case "done-no" -> Done.No;
                        default -> throw bad("unknown option " + a);
                    };
                    doneArg = a;
                    stage = 4;
                } else if (a.equals("rep-1") && stage < 5) {
                    r1 = true;
                    stage = 5;
                } else if (a.equals("rep-0") && stage < 5) {
                    r0 = true;
                    stage = 5;
                } else if (a.equals("cancel-between") && stage < 6) {
                    cb = true;
                    stage = 6;
                } else if (a.equals("sub-2") && stage < 7) {
                    s2 = true;
                    stage = 7;
                } else if (a.equals("fix668") && stage < 8) {
                    // The Rust twin's fixed port (a2a-rs needs the fix); a2a-java already broadcasts the executor's
                    // cancel event to every open subscription, so there is nothing to fix here.
                    throw bad("fix668 is the a2a-rs fix; a2a-java needs none: it broadcasts the cancel to every subscription");
                } else if (a.equals("union") && stage < 9) {
                    // The specification side's keyword (the acceptance union); the implementation ignores it, so that
                    // one ARGS string serves both sides of a join, as in the Rust twin.
                    stage = 9;
                } else {
                    throw bad("unknown or misplaced option " + a);
                }
            }
            if (au.on() && !(col == Column.A || col == Column.D)) {
                throw bad("auth-* runs with col-a or col-d only");
            }
            if (r1 && !(au.on() && v.equals("n"))) {
                throw bad("rep-1 needs an auth-* field and the variant n");
            }
            // Experiment 6: the three keywords are supported only together, in this one cell.
            if ((r0 || cb || s2) && !(r0 && cb && s2 && v.equals("n") && col == Column.A && au == AuthArg.C0 && !ca
                    && pt == Part.TaskS && dn == Done.No)) {
                throw bad("rep-0, cancel-between and sub-2 run together, in impl,n,col-a,auth-c0,part-tasks,done-no only");
            }
            if (!cb && java.util.Arrays.stream(args).anyMatch(x -> x.trim().equals("union"))) {
                throw bad("union needs cancel-between");
            }
            if (pt != Part.All && !v.equals("n")) {
                throw bad(partArg + " splits the executor n only");
            }
            if (dn != Done.Any && pt == Part.Msg) {
                throw bad(doneArg + " splits part-tasks or part-taskw only");
            }
            this.part = pt;
            this.done = dn;
            this.auth = au;
            this.cancelAuth = ca;
            this.rep1 = r1;
            this.rep0 = r0;
            this.cancelBetween = cb;
            this.sub2 = s2;
            this.llm = v.equals("n");
            this.submitFirst = !v.equals("b");
            this.delegation = false;
            this.gated = false;
            this.recancel = false;
            this.split = 0;
            this.bKind = 0;
            this.bCont = 0;
            List<String> rest = new ArrayList<>();
            for (int i = 2; i < args.length; i++) {
                rest.add(args[i].trim());
            }
            this.sizeName = v + "-" + String.join("-", rest);
            return;
        }
        this.part = Part.All;
        this.done = Done.Any;
        this.auth = AuthArg.Off;
        this.cancelAuth = false;
        this.rep1 = false;
        this.rep0 = false;
        this.cancelBetween = false;
        this.sub2 = false;
        if (args.length < 2 || args.length > 3) {
            throw bad("expected 2 or 3 arguments, got " + args.length);
        }
        String side = args[0].trim();
        this.delegation = switch (side) {
            case "impl" -> false;
            case "impl2", "impl2g" -> true;
            default -> throw bad("side must be impl, impl2 or impl2g, was " + args[0]);
        };
        this.gated = side.equals("impl2g");
        String variant = args[1].trim();
        this.llm = variant.equals("n");
        this.submitFirst = switch (variant) {
            case "a", "n" -> true;
            case "b" -> false;
            default -> throw bad("variant must be a, b or n, was " + args[1]);
        };
        String opt = args.length == 3 ? args[2].trim() : null;
        boolean rc = false;
        int sp = 0;
        if (opt != null) {
            if (opt.equals("recancel")) {
                rc = true;
            } else if (opt.equals("local")) {
                sp = 1;
            } else if (opt.equals("deleg")) {
                sp = 2;
            } else if (opt.equals("delegmsg")) {
                sp = 3;
            } else if (opt.startsWith("delegtask")) {
                sp = 4;
            } else {
                throw bad("unknown option " + opt);
            }
        }
        if (sp > 0 && !(delegation && llm)) {
            throw bad(opt + " splits the delegation scenario with n only");
        }
        this.recancel = rc;
        if (delegation && recancel) {
            throw bad("no recancel in the delegation scenario");
        }
        this.split = sp;
        int kind = 0;
        int cont = 0;
        if (sp == 4) {
            String x = opt.substring("delegtask".length());
            String r = x.startsWith("-") ? x.substring(1) : x;
            if (!x.isEmpty() && (r.isEmpty() || r.length() > 2 || !x.startsWith("-"))) {
                throw bad("bad split " + opt);
            }
            if (r.length() >= 1) {
                if (r.charAt(0) == 'c') {
                    throw bad("bad split " + opt);
                }
                kind = pick(r.charAt(0), opt);
            }
            if (r.length() == 2) {
                if (r.charAt(1) == 's') {
                    throw bad("bad split " + opt);
                }
                cont = pick(r.charAt(1), opt);
            }
        }
        this.bKind = kind;
        this.bCont = cont;
        this.sizeName = (delegation ? "2" : "") + (gated ? "g" : "") + variant + (opt == null ? "" : "-" + opt);
    }

    private static int pick(char c, String opt) {
        return switch (c) {
            case 's', 'c' -> 1;
            case 'w' -> 2;
            default -> throw bad("bad split " + opt);
        };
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
        if (column != Column.Old) {
            if (sub2) {
                return List.of("server", "exec", "authority", "sub", "sub6", "client");
            }
            return auth.on() ? List.of("server", "exec", "authority", "sub", "client")
                    : List.of("server", "exec", "sub", "client");
        }
        return delegation
                ? List.of("serverA", "execA", "client", "serverB", "execB")
                : List.of("server", "exec", "client");
    }

    @Override
    public List<String> visibleRoles() {
        if (column != Column.Old) {
            return sub2 ? List.of("client", "server", "sub", "sub6") : List.of("client", "server", "sub");
        }
        return delegation ? List.of("client", "serverA", "serverB") : List.of("client", "server");
    }

    /**
     * Creates the three processes first, so each can name the others, then starts them and waits
     * for all three (the Rust twin's server thread spawns the other two; spawn order is not observed).
     */
    @Override
    public void run() {
        if (delegation) {
            launch2();
            return;
        }
        if (column != Column.Old) {
            launch4();
            return;
        }
        MpProcess.Pending server = MpProcess.create("server");
        MpProcess.Pending exec = MpProcess.create("exec");
        MpProcess.Pending client = MpProcess.create("client");
        Tid s = server.tid();
        Tid e = exec.tid();
        Tid c = client.tid();
        MpProcess.Handle hs = server.start(() -> new Server(c, null, e, false).run());
        MpProcess.Handle he = exec.start(() -> exec(s, Fixed.NONE));
        MpProcess.Handle hc = client.start(() -> client(s));
        hs.await();
        he.await();
        hc.await();
    }

    // ---------------------------------------------------------------- delegation wiring

    /**
     * The delegation scenario. The Rust twin's spawn tree is: main spawns {@code serverA}; serverA
     * spawns {@code execA}, then {@code client}; execA spawns {@code serverB}; serverB spawns
     * {@code execB}. JMC's export requires main to create every process, so main creates all five
     * here, then starts them and waits for them. In the tree, each spawn comes before the spawning
     * process's first message event, so the tree orders no two message events. The exported words
     * and their causal order are therefore the same. serverA runs the server for (client, execA),
     * execA the delegating executor, serverB the same server for (execA, execB), and execB the
     * single-server executor. Shutdown chain: client, serverA, execA, serverB, execB.
     */
    private void launch2() {
        MpProcess.Pending serverA = MpProcess.create("serverA");
        MpProcess.Pending execA = MpProcess.create("execA");
        MpProcess.Pending client = MpProcess.create("client");
        MpProcess.Pending serverB = MpProcess.create("serverB");
        MpProcess.Pending execB = MpProcess.create("execB");
        Tid a = serverA.tid();
        Tid ea = execA.tid();
        Tid c = client.tid();
        Tid b = serverB.tid();
        Tid eb = execB.tid();
        List<MpProcess.Handle> hs = List.of(
                serverA.start(() -> new Server(c, null, ea, false).run()),
                execA.start(() -> execA(a, b)),
                client.start(() -> client(a)),
                serverB.start(() -> new Server(ea, null, eb, false).run()),
                execB.start(() -> exec(b, bFixed())));
        for (MpProcess.Handle h : hs) {
            h.await();
        }
    }

    /**
     * The delegating executor of server A. Towards B it is a client with requests 1 (streaming send)
     * and 2 (cancel). On {@code Exec}: with {@code n}, first a choice (fixed by the part): answer
     * locally ({@link #callLlm} towards A; every {@code CancelCb} from A is then answered by one
     * {@code Canceled} to A, and B is never asked), or delegate. Delegating: in variant a (and
     * {@code n}) {@code Submit} to A; {@code Working} to A; {@code SendStream{1}} to B. From B's
     * stream: a final {@code Status} remembers its state; a {@code MessageItem} is remembered (B
     * answered without a task); a {@code TaskItem}, a non-final {@code Status} or an {@code Err} does
     * nothing (not relayed); {@code StreamClose{1}}: if the remembered state is {@code Completed} or B
     * answered a Message, {@code Completed} to A (once). {@code CancelCb} from A (at most one):
     * {@code Cancel{2,t1}} to B; when gated, only once B's {@code Status{1,t1,Working,false}} has
     * arrived: a callback received earlier is remembered and the cancel goes out when that status
     * arrives; if B's stream closes first (before or after the callback), no downstream cancel is
     * sent and the callback counts as answered. Any message for request 2 is B's answer. After every message: once a callback
     * arrived, B answered and B's stream closed, exactly one {@code Canceled} to A. {@code Shutdown}
     * from A: {@code Shutdown} to B, and it ends.
     */
    private void execA(Tid a, Tid b) {
        State bFinal = null;
        boolean bClosed = false;
        boolean bWorking = false;
        boolean cancelDue = false;
        boolean bMessage = false;
        boolean local = false;
        boolean cb = false;
        boolean answered = false;
        boolean completedSent = false;
        boolean canceledSent = false;
        while (true) {
            MpMessage m = Channel.recv(M);
            if (m instanceof Exec x && llm && (split == 1 || (split == 0 && Nondet.chooseBoolean()))) {
                // The agent answers by itself, without delegating; B is never asked.
                local = true;
                callLlm(a, x.task(), Fixed.NONE);
            } else if (m instanceof Exec x) {
                if (submitFirst) {
                    Channel.send(M, a, new Submit(x.task()));
                }
                Channel.send(M, a, new Working(x.task()));
                Channel.send(M, b, new SendStream(1));
            } else if (m instanceof CancelCb x && local) {
                Channel.send(M, a, new Canceled(x.task()));
            } else if (m instanceof CancelCb) {
                if (cb) {
                    throw new AssertionError("execA: one cancel callback");
                }
                cb = true;
                if (!gated || bWorking) {
                    Channel.send(M, b, new Cancel(2, T1));
                } else if (bClosed) {
                    // Gated, and B's stream already closed without a working status: nothing is left
                    // to cancel downstream; the callback is settled without a downstream cancel.
                    answered = true;
                } else {
                    cancelDue = true;
                }
            } else if (m instanceof Shutdown) {
                Channel.send(M, b, new Shutdown());
                return;
            } else if (m instanceof Status st && st.req() == 1 && st.fin()) {
                bFinal = st.state();
            } else if (m instanceof Status st && st.req() == 1 && st.state() == State.Working && !st.fin()) {
                bWorking = true;
                if (cancelDue) {
                    cancelDue = false;
                    Channel.send(M, b, new Cancel(2, T1));
                }
            } else if (m instanceof TaskItem ti && ti.req() == 1
                    || m instanceof Status st && st.req() == 1
                    || m instanceof Err er && er.req() == 1) {
                // nothing: B's other stream items are not relayed
            } else if (m instanceof MessageItem mi && mi.req() == 1) {
                bMessage = true;
            } else if (m instanceof StreamClose sc && sc.req() == 1) {
                bClosed = true;
                if (cancelDue) {
                    // Gated: B's stream closed before any working status (B answered with a Message,
                    // or finished without publishing one); nothing is left to cancel downstream, so
                    // the callback is settled without a downstream cancel.
                    cancelDue = false;
                    answered = true;
                }
                if ((bFinal == State.Completed || bMessage) && !completedSent) {
                    completedSent = true;
                    Channel.send(M, a, new Completed(T1));
                }
            } else if (reqOf(m) == 2) {
                answered = true;
            } else {
                throw new IllegalStateException("execA: unexpected " + m);
            }
            if (cb && answered && bClosed && !canceledSent) {
                canceledSent = true;
                Channel.send(M, a, new Canceled(T1));
            }
        }
    }

    // ---------------------------------------------------------------- experiment 4 wiring

    /**
     * Columns A-D. The Rust twin's server thread spawns {@code exec}, then {@code sub}, then {@code client}; here main
     * creates the four processes in that order, then starts them and waits for them (JMC's export requires main to
     * create every process; spawn order is not observed). The server is passed {@code sub}'s id.
     */
    private void launch4() {
        MpProcess.Pending server = MpProcess.create("server");
        MpProcess.Pending exec = MpProcess.create("exec");
        MpProcess.Pending sub = MpProcess.create("sub");
        MpProcess.Pending client = MpProcess.create("client");
        Tid s = server.tid();
        Tid e = exec.tid();
        Tid b = sub.tid();
        Tid c = client.tid();
        Column col = column;
        boolean trigger = cancelAuth;
        if (!auth.on()) {
            List<MpProcess.Handle> hs = List.of(
                    server.start(() -> new Server(c, b, e, false).run()),
                    exec.start(() -> exec(s, fixedOf())),
                    sub.start(() -> sub(s, col)),
                    client.start(() -> client4(s, b, col, false)));
            for (MpProcess.Handle h : hs) {
                h.await();
            }
            return;
        }
        // Experiment 5: exec spawns the authority as its first action in the Rust twin, passing its own id; here main
        // creates it (as every process) and passes each the other's id. The server never addresses it.
        MpProcess.Pending authority = MpProcess.create("authority");
        Tid au = authority.tid();
        Auth k = auth.fixed();
        if (sub2) {
            // Experiment 6: the second subscriber and the gated client (cancel-between).
            MpProcess.Pending sub6 = MpProcess.create("sub6");
            Tid b6 = sub6.tid();
            List<MpProcess.Handle> hs6 = List.of(
                    server.start(() -> new Server(c, b, b6, e, true, true).run()),
                    exec.start(() -> execAuth(s, au, fixedOf())),
                    authority.start(() -> authority(e, k)),
                    sub.start(() -> sub(s, col)),
                    sub6.start(() -> sub6(s, col)),
                    client.start(() -> clientBetween(s, b, b6)));
            for (MpProcess.Handle h : hs6) {
                h.await();
            }
            return;
        }
        List<MpProcess.Handle> hs = List.of(
                server.start(() -> new Server(c, b, e, true).run()),
                exec.start(() -> execAuth(s, au, fixedOf())),
                authority.start(() -> authority(e, k)),
                sub.start(() -> sub(s, col)),
                client.start(() -> client4(s, b, col, trigger)));
        for (MpProcess.Handle h : hs) {
            h.await();
        }
    }

    /** The executor's choices fixed by {@code part} and {@code done}. */
    private Fixed fixedOf() {
        int message = switch (part) {
            case All -> 0;
            case Msg -> 1;
            case TaskS, TaskW -> 2;
        };
        int submit = switch (part) {
            case All, Msg -> 0;
            case TaskS -> 1;
            case TaskW -> 2;
        };
        int complete = switch (done) {
            case Any -> 0;
            case Yes -> 1;
            case No -> 2;
        };
        return new Fixed(message, submit, complete, auth.fixed(), rep1 || rep0);
    }

    /**
     * The client of columns A-D (no {@code recancel}). {@code !SendStream{1}}; its first response (read by the same
     * loop body as every later one) decides the message to {@code sub}: {@code TaskItem{1}} or {@code Status{1}}:
     * {@code !Go{t1}}; anything else ({@code MessageItem{1}}, {@code Err{1}}, {@code StreamClose{1}}): {@code !NoGo};
     * exactly one of the two, sent before the response is handled (so a first {@code Status{1,t1,Working,false}} sends
     * {@code Go} and then the cancel). Column D: neither. Columns A, C, D: then the loop of {@link #client} (one
     * {@code Cancel{2}} on the first {@code Status{1,t1,Working,false}} while the stream is open; it ends once the
     * stream closed and a sent cancel was answered). Column B: {@code !Disconnect{1}} right after {@code Go}/{@code
     * NoGo}; no cancel, no loop. Then {@code !Get{3}}, wait for any answer with request 3, discarding everything else
     * read meanwhile, and {@code !Shutdown}.
     */
    private static void client4(Tid server, Tid sub, Column column, boolean cancelAuth) {
        Channel.send(M, server, new SendStream(1));
        boolean canc = false;
        boolean answered = false;
        boolean closed = false;
        boolean first = column != Column.D;
        while (!(closed && (!canc || answered))) {
            MpMessage m = Channel.recv(M);
            if (first) {
                first = false;
                if (m instanceof TaskItem ti && ti.req() == 1 || m instanceof Status st && st.req() == 1) {
                    Channel.send(M, sub, new Go(T1));
                } else {
                    Channel.send(M, sub, new NoGo());
                }
            }
            if (column == Column.B) {
                Channel.send(M, server, new Disconnect(1));
                break;
            }
            // Experiment 5, cancel-auth: the cancel fires on the AuthRequired status instead of the Working one.
            State trigger = cancelAuth ? State.AuthRequired : State.Working;
            if (m instanceof Status st && st.req() == 1 && st.state() == trigger && !st.fin()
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

    /** Columns A, B, C: reads until {@code Go{task}} (that task) or {@code NoGo} ({@code t1}); column D: {@code t1}. */
    private static String subTask(Column column) {
        if (column == Column.D) {
            return T1;
        }
        while (true) {
            MpMessage m = Channel.recv(M);
            if (m instanceof Go g) {
                return g.task();
            } else if (m instanceof NoGo) {
                return T1;
            }
        }
    }

    /**
     * The subscriber of columns A-D. Columns A, B, C: read until {@code Go{task}} or {@code NoGo} (on {@code NoGo}
     * the task is {@code t1}: it subscribes anyway). Column D: no wait, the task is {@code t1}.
     * {@code !Subscribe{5,task}}; columns A, B, D: read until {@code StreamClose{5}} or {@code SubErr{5}} (an
     * {@code Err{5}} is an item: read on); {@code !End}. Column C: a first response {@code SubErr{5}}: {@code !End};
     * any other first response: {@code !Disconnect{5}}, at once {@code !Subscribe{6,task}}, read until
     * {@code StreamClose{6}} or {@code SubErr{6}}, discarding stream-5 leftovers; {@code !End}.
     */
    private static void sub(Tid server, Column column) {
        String task = subTask(column);
        Channel.send(M, server, new Subscribe(5, task));
        int req = 5;
        if (column == Column.C) {
            MpMessage m = Channel.recv(M);
            if (m instanceof SubErr se && se.req() == 5) {
                Channel.send(M, server, new End());
                return;
            }
            Channel.send(M, server, new Disconnect(5));
            Channel.send(M, server, new Subscribe(6, task));
            req = 6;
        }
        while (true) {
            MpMessage m = Channel.recv(M);
            if (m instanceof StreamClose sc && sc.req() == req || m instanceof SubErr se && se.req() == req) {
                break;
            }
        }
        Channel.send(M, server, new End());
    }

    /**
     * Experiment 6 ({@code sub-2}): the second subscriber, {@link #sub}'s column A/D script on stream 6: reads until
     * {@code Go} or {@code NoGo} (column A), {@code !Subscribe{6,task}}, reads until {@code StreamClose{6}} or
     * {@code SubErr{6}}, then {@code !SubEnd{6}} (the Rust twin's {@code sub6}).
     */
    private static void sub6(Tid server, Column column) {
        String task = subTask(column);
        Channel.send(M, server, new Subscribe(6, task));
        while (true) {
            MpMessage m = Channel.recv(M);
            if (m instanceof StreamClose sc && sc.req() == 6 || m instanceof SubErr se && se.req() == 6) {
                break;
            }
        }
        Channel.send(M, server, new SubEnd(6));
    }

    // ---------------------------------------------------------------- client

    /**
     * Experiment 6 ({@code cancel-between}): the client of the cancel-between cell, as the Rust twin's
     * {@code client_cb}. {@code !SendStream{1}}; the first latch (the server took {@code ExecDone}) is taken by a
     * hidden selective receive, which passes the messages queued before it; then {@code !Go{t1}} to {@code sub} and to
     * {@code sub6}; the second latch (both subscribes taken, no {@code Tap} outstanding) likewise, then the single
     * {@code !Cancel{2,t1}}. Before each of the three gated sends the client reads a nondeterministic number k of the
     * messages the server had sent before the governing latch (0 ≤ k ≤ those not yet read; the latch's {@code n} gives
     * their number, so these receives never block), so each gated send is placed on its own among the visible receives
     * of the messages queued before its latch, in fifo order. Every other receive is visible and never takes a latch.
     * Then it reads until stream 1 has closed and request 2 is answered, {@code !Get{3}}, waits for request 3's answer,
     * and {@code !Shutdown}.
     */
    private static void clientBetween(Tid server, Tid sub5, Tid sub6) {
        Channel.send(M, server, new SendStream(1));
        int[] got = {0};
        boolean[] closedAnswered = {false, false};
        int n = Channel.recv(M, Visibility.INVISIBLE, Latch.class, x -> true).n();
        someOf(n, got, closedAnswered);
        Channel.send(M, sub5, new Go(T1));
        someOf(n, got, closedAnswered);
        Channel.send(M, sub6, new Go(T1));
        n = Channel.recv(M, Visibility.INVISIBLE, Latch.class, x -> true).n();
        someOf(n, got, closedAnswered);
        Channel.send(M, server, new Cancel(2, T1));
        while (!(closedAnswered[0] && closedAnswered[1])) {
            take(got, closedAnswered);
        }
        Channel.send(M, server, new Get(3, T1));
        while (reqOf(Channel.recv(M, m -> !(m instanceof Latch))) != 3) {
            // other requests' messages are consumed
        }
        Channel.send(M, server, new Shutdown());
    }

    /** Experiment 6: one visible receive (never a latch); notes stream 1's close and request 2's answer. */
    private static void take(int[] got, boolean[] closedAnswered) {
        MpMessage m = Channel.recv(M, x -> !(x instanceof Latch));
        got[0]++;
        if (m instanceof StreamClose sc && sc.req() == 1) {
            closedAnswered[0] = true;
        } else if (reqOf(m) == 2) {
            closedAnswered[1] = true;
        }
    }

    /** Experiment 6: before a gated send, k of the {@code n - got} messages queued before the latch (no choice at 0). */
    private static void someOf(int n, int[] got, boolean[] closedAnswered) {
        int left = n - got[0];
        int k = left == 0 ? 0 : Nondet.chooseIndex(left + 1);
        for (int i = 0; i < k; i++) {
            take(got, closedAnswered);
        }
    }

    /** The request a client-bound message answers or belongs to (executor messages: 0). */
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
        } else if (m instanceof SubErr x) {
            return x.req();
        } else if (m instanceof Exec || m instanceof CancelCb || m instanceof Shutdown
                || m instanceof Go || m instanceof NoGo) {
            return 0;
        }
        throw new IllegalStateException("unexpected " + m);
    }

    /**
     * The client: a streaming send, read until the stream closes; on the first
     * {@code Status{1,t1,Working,false}} while the stream is open it cancels (request 2) and then also
     * waits for the cancel's answer (any message for request 2). Then a read ({@code Get}, request 3).
     * A stream that carried a Message (no task) is followed by the read only; otherwise, with
     * {@code recancel}, a second cancel (request 4). Then {@code Shutdown} to the server.
     */
    private void client(Tid server) {
        Channel.send(M, server, new SendStream(1));
        boolean canc = false;
        boolean answered = false;
        boolean closed = false;
        boolean message = false;
        while (!(closed && (!canc || answered))) {
            MpMessage m = Channel.recv(M);
            if (m instanceof Status st && st.req() == 1 && st.state() == State.Working && !st.fin()
                    && !canc && !closed) {
                Channel.send(M, server, new Cancel(2, T1));
                canc = true;
            } else if (m instanceof MessageItem mi && mi.req() == 1) {
                message = true;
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
        if (recancel && !message) {
            Channel.send(M, server, new Cancel(4, T1));
            while (reqOf(Channel.recv(M)) != 4) {
                // other requests' messages are consumed
            }
        }
        Channel.send(M, server, new Shutdown());
    }

    // ---------------------------------------------------------------- exec

    /**
     * Choices of {@link #callLlm} fixed in advance, used only to split an exploration into parts:
     * {@code message} a Message (1) or a task (2); {@code submit} the first report {@code Submit} (1)
     * or {@code Working} (2); {@code complete} {@code Completed} at once (1) or {@code Working} first
     * (2); 0 leaves the choice free. Experiment 5: {@code auth} the outcome of branch (c), null when open
     * ({@code auth-all}) or not an auth scenario; {@code rep1} the reduced cells' single {@code Working} before
     * branch (c).
     */
    private record Fixed(int message, int submit, int complete, Auth auth, boolean rep1) {
        static final Fixed NONE = new Fixed(0, 0, 0);

        /**
         * The legacy choices, with no auth choice.
         *
         * @param message the Message choice
         * @param submit the first-report choice
         * @param complete the Completed-at-once choice
         */
        Fixed(int message, int submit, int complete) {
            this(message, submit, complete, null, false);
        }
    }

    /** B's fixed choices for the delegation part (the Rust twin's launcher). */
    private Fixed bFixed() {
        int message = split == 3 ? 1 : split == 4 ? 2 : 0;
        return new Fixed(message, bKind, bCont);
    }

    private static boolean choose(int fixed) {
        return fixed == 0 ? Nondet.chooseBoolean() : fixed == 1;
    }

    /**
     * The agent's answer to {@code Exec}, as a nondeterministic procedure ({@code call_llm}): a plain
     * Message ({@code Reply}), or a task: first report {@code Submit} (the Task object first) or
     * {@code Working} (a status first); then {@code Completed} at once, or {@code Working} and then
     * {@code Completed} or nothing more (it keeps working).
     */
    private static void callLlm(Tid server, String task, Fixed fx) {
        if (choose(fx.message())) {
            Channel.send(M, server, new Reply(task));
            return;
        }
        if (choose(fx.submit())) {
            Channel.send(M, server, new Submit(task));
        } else {
            Channel.send(M, server, new Working(task));
        }
        if (choose(fx.complete())) {
            Channel.send(M, server, new Completed(task));
        } else {
            Channel.send(M, server, new Working(task));
            if (Nondet.chooseBoolean()) {
                Channel.send(M, server, new Completed(task));
            }
        }
    }

    /**
     * The executor. With {@code n}, on {@code Exec} it runs {@link #callLlm}. Otherwise (the former
     * fixed scripts): in variant a a snapshot first, then {@code Working}, then either
     * {@code Completed} at once, or nothing more (an {@code execute()} that has not returned). On
     * every {@code CancelCb}: exactly one {@code Canceled}, whatever it sent before (its
     * {@code cancel} runs on a fresh emitter, DRH 754, so the executing emitter's terminal flag does
     * not stop it). On {@code Shutdown}: it ends.
     */
    private void exec(Tid server, Fixed fx) {
        while (true) {
            MpMessage m = Channel.recv(M);
            if (m instanceof Exec x && llm) {
                callLlm(server, x.task(), fx);
            } else if (m instanceof Exec x) {
                if (submitFirst) {
                    Channel.send(M, server, new Submit(x.task()));
                }
                Channel.send(M, server, new Working(x.task()));
                if (Nondet.chooseBoolean()) {
                    Channel.send(M, server, new Completed(x.task()));
                }
            } else if (m instanceof CancelCb cb) {
                Channel.send(M, server, new Canceled(cb.task()));
            } else if (m instanceof Shutdown) {
                return;
            } else {
                throw new IllegalStateException("exec: unexpected " + m);
            }
        }
    }

    // ---------------------------------------------------------------- experiment 5: exec branch (c) and the authority

    /**
     * {@link #callLlm} in an auth scenario: the same choices, except that the one choice "{@code Completed} or nothing
     * more" after a {@code Working} report (the Rust twin's env.rs :184) is replaced by branch (c): {@code AuthRequired}
     * to the server and {@code NeedCred} to the authority. The earlier {@code Completed}-at-once choice is untouched.
     *
     * @return true if branch (c) was taken (the executor now waits for the authority's answer)
     */
    private static boolean callLlmAuth(Tid server, Tid authority, String task, Fixed fx) {
        if (choose(fx.message())) {
            Channel.send(M, server, new Reply(task));
            return false;
        }
        if (choose(fx.submit())) {
            Channel.send(M, server, new Submit(task));
        } else {
            Channel.send(M, server, new Working(task));
        }
        if (choose(fx.complete())) {
            Channel.send(M, server, new Completed(task));
            return false;
        }
        // rep-1 (reduced cells): suppresses the additional Working before the interruption.
        if (!fx.rep1()) {
            Channel.send(M, server, new Working(task));
        }
        Channel.send(M, server, new AuthRequired(task));
        Channel.send(M, authority, new NeedCred(task));
        return true;
    }

    /**
     * The executor in an auth scenario. On {@code Exec}: {@link #callLlmAuth} (variant n) or the scripted reports
     * (variants a, b: a snapshot first in a, then {@code Working}, then branch (c) in place of the Rust twin's
     * env.rs :209 choice). Without branch (c) its spontaneous reports end there and it sends {@code ExecDone}. In
     * branch (c) it waits in its mailbox: on {@code Cred}, if no cancel has been answered, it reports {@code Completed}
     * (c1) or {@code Working} then {@code Completed} (c2), as one handler's output, then {@code ExecDone}; after a
     * cancel the credential is consumed without a report, then {@code ExecDone}; on {@code NoCred} (c0) only
     * {@code ExecDone}. Every {@code CancelCb} is answered at once by one {@code Canceled}, also after {@code ExecDone}.
     * On {@code Shutdown}: it shuts the authority down and ends; a {@code Shutdown} received while an answer is pending
     * is remembered and acted on after the answer (cannot happen under the protocol: the server sends it only after
     * {@code ExecDone}).
     */
    private void execAuth(Tid server, Tid authority, Fixed fx) {
        boolean waiting = false;
        boolean cancelAnswered = false;
        boolean shutdownSeen = false;
        String task = null;
        while (true) {
            MpMessage m = Channel.recv(M);
            if (m instanceof Exec x) {
                if (waiting) {
                    throw new IllegalStateException("exec: a second Exec while a credential is awaited");
                }
                task = x.task();
                if (llm) {
                    waiting = callLlmAuth(server, authority, task, fx);
                } else {
                    if (submitFirst) {
                        Channel.send(M, server, new Submit(task));
                    }
                    Channel.send(M, server, new Working(task));
                    Channel.send(M, server, new AuthRequired(task));
                    Channel.send(M, authority, new NeedCred(task));
                    waiting = true;
                }
                if (!waiting) {
                    Channel.send(M, server, new ExecDone(task));
                }
            } else if (m instanceof CancelCb cb) {
                Channel.send(M, server, new Canceled(cb.task()));
                cancelAnswered = true;
            } else if (m instanceof Cred c) {
                if (!waiting) {
                    throw new IllegalStateException("exec: a credential nobody asked for");
                }
                if (!cancelAnswered) {
                    if (fx.auth() == Auth.C0) {
                        throw new IllegalStateException("exec: a credential under auth-c0");
                    }
                    boolean c2 = fx.auth() == null ? Nondet.chooseBoolean() : fx.auth() == Auth.C2;
                    if (c2) {
                        Channel.send(M, server, new Working(c.task()));
                    }
                    Channel.send(M, server, new Completed(c.task()));
                }
                Channel.send(M, server, new ExecDone(c.task()));
                waiting = false;
            } else if (m instanceof NoCred c) {
                if (!waiting) {
                    throw new IllegalStateException("exec: an answer nobody asked for");
                }
                Channel.send(M, server, new ExecDone(c.task()));
                waiting = false;
            } else if (m instanceof Shutdown) {
                shutdownSeen = true;
            } else {
                throw new IllegalStateException("exec: unexpected " + m);
            }
            if (shutdownSeen && !waiting) {
                Channel.send(M, authority, new Shutdown());
                return;
            }
        }
    }

    /**
     * The authority (hidden, auth scenarios only): on {@code NeedCred} it answers exactly one {@code Cred} (c1, c2)
     * or {@code NoCred} (c0), per the {@code auth-} argument ({@code auth-all}: either); it ends on {@code Shutdown}
     * from exec.
     *
     * @param exec the executor
     * @param auth the fixed outcome, or null when open ({@code auth-all})
     */
    private static void authority(Tid exec, Auth auth) {
        while (true) {
            MpMessage m = Channel.recv(M);
            if (m instanceof NeedCred n) {
                boolean cred = auth == null ? Nondet.chooseBoolean() : auth != Auth.C0;
                Channel.send(M, exec, cred ? new Cred(n.task()) : new NoCred(n.task()));
            } else if (m instanceof Shutdown) {
                return;
            } else {
                throw new IllegalStateException("authority: unexpected " + m);
            }
        }
    }

    // ---------------------------------------------------------------- server

    /** {@code TaskState.isFinal} (a2a-java {@code TaskState.java} 43-67) for the states used here. */
    private static boolean isFinal(State state) {
        return state == State.Completed || state == State.Canceled;
    }

    /**
     * An event distributed to the children: a task snapshot, a status update, an agent Message, or
     * the {@code InternalError} that replaces an event the store rejected.
     */
    private record Event(boolean task, State state, boolean error, boolean message) {
        static Event snapshot(State state) {
            return new Event(true, state, false, false);
        }

        static Event status(State state) {
            return new Event(false, state, false, false);
        }

        static Event internalError() {
            return new Event(false, null, true, false);
        }

        /** AE 533-536, 560-569: the executor's Message, enqueued (EQ 721: the queue does not check its task id). */
        static Event agentMessage() {
            return new Event(false, null, false, true);
        }
    }

    /**
     * A child queue tapped on the task's main queue (EQ 567-578, 934-1165) and the consumer that reads
     * it: the stream's {@code EventConsumer} (EC 94-305) or the cancel's blocking
     * {@code consumeAndBreakOnInterrupt} (RA 72-266).
     */
    private static final class Child {
        final boolean stream;
        final int req;
        /** The child queue was closed and left its main queue (EC 262-264; EQ 1157-1161, 766-801). */
        boolean closed;
        /** The consumer stopped reading (an error, EC 224-228, or after a close). */
        boolean consumerDone;
        /** Cancel only: events queued in the child before consumption starts (DRH 743 before 785). */
        final List<Event> queued = new ArrayList<>();
        /** Cancel only: the executor's {@code cancel} has returned, so consumption has started. */
        boolean consuming;
        /** Cancel only: the waiter has been woken and the cancel answered. */
        boolean answered;
        /** Outputs of the current step for this subscriber, in its own order. */
        final List<MpMessage> out = new ArrayList<>();
        /**
         * Fix, DRH' 1065-1070: stream only, the state of the Task the stream begins with if the first event is a
         * status update ({@code initialTask}); null for a cancel's child.
         */
        State initialTask;
        /** Fix, DRH' 1254, 1263-1264: stream only, the first event has passed the prepending operator. */
        boolean firstEventSeen;
        /**
         * The client closed this stream's connection: nothing more is written to it (SRW 84-88 @369ee867). The child
         * itself stays: a send stream's consumer stops at its next poll without closing it (EC 107-112 @369ee867); a
         * subscribe stream's consumer keeps reading and closes it at a final event (EC 278-280 @369ee867).
         */
        boolean disconnected;

        Child(boolean stream, int req) {
            this.stream = stream;
            this.req = req;
        }
    }

    private final class Server {
        private final Tid client;
        /** The subscriber (columns A-D), or null: requests 5 and 6 are its, every other request the client's. */
        private final Tid sub;
        /** Experiment 6 ({@code sub-2}): the second subscriber, request 6's receiver; null otherwise. */
        private final Tid sub6;
        /** Experiment 6 ({@code cancel-between}): send the hidden latches ({@code Latch{n}}) to the client. */
        private final boolean between;
        /** Experiment 6: the subscribers' {@code Tap}s consumed so far. */
        private int tapsSeen;
        private final Tid exec;

        /** This server, the receiver of its own {@code Tap}s (set at the start of {@link #run}). */
        private Tid self;

        /**
         * Columns A-D: the streams of requests 1, 5 and 6 by request, each child from its creation: the send
         * stream's from {@code ?SendStream}, a subscribe stream's from its accepting {@code ?Subscribe}, where (with
         * the fix) it is also attached to {@link #children}.
         */
        private final java.util.Map<Integer, Child> streams = new java.util.HashMap<>();

        /** Subscribe streams whose {@code Tap} was sent and not yet received (attached already; the discharge is due). */
        private final java.util.Set<Integer> pending = new java.util.HashSet<>();

        /**
         * The task's original main queue has closed and left the queue map: its last child closed while the task
         * was final (EQ 767-801, IQM 190-211 @369ee867). The executor keeps submitting to that queue (EQ 678), so
         * a child tapped after this hangs on a fresh queue nobody writes to (IQM 82-83, DRH 1372 @369ee867).
         */
        private boolean mainClosed;

        /** {@code End} from the subscriber has been received (harness protocol). */
        private boolean end;
        /** Experiment 6 ({@code sub-2}): {@code sub6}'s {@code SubEnd{6}} received. */
        private boolean end6;
        /** Experiment 6 ({@code cancel-between}): the messages sent to the client so far (the latches' {@code n}). */
        private int sentToClient;
        /** Experiment 6 ({@code cancel-between}): a latch is due at the end of this step, after its outputs. */
        private boolean latchAfterFlush;

        /** {@code InMemoryTaskStore}: the stored state of {@code t1}, or null when absent. */
        private State stored;

        /** The children of the task's main queue, in tap order (EQ 513). */
        private final List<Child> children = new ArrayList<>();

        /** The client's {@code Shutdown} has been received (harness protocol). */
        private boolean shutdown;

        /** Cancel callbacks sent and not yet answered by a {@code Canceled}. */
        private int callbacksOutstanding;

        /** Experiment 5: an auth scenario; the end condition then also waits for {@code ExecDone} (the harness protocol). */
        private final boolean auth;

        /** Experiment 5: {@code ExecDone} from the executor has been received (auth scenarios). */
        private boolean execDone;

        Server(Tid client, Tid sub, Tid exec, boolean auth) {
            this(client, sub, null, exec, auth, false);
        }

        Server(Tid client, Tid sub, Tid sub6, Tid exec, boolean auth, boolean between) {
            this.client = client;
            this.sub = sub;
            this.sub6 = sub6;
            this.between = between;
            this.exec = exec;
            this.auth = auth;
        }

        void run() {
            if (sub != null) {
                self = MpProcess.self();
            }
            while (!(shutdown && callbacksOutstanding == 0 && (sub == null || (end && (sub6 == null || end6))) && pending.isEmpty()
                    && (!auth || execDone))) {
                MpMessage m = Channel.recv(M);
                if (m instanceof Shutdown) {
                    shutdown = true;
                } else if (m instanceof SendStream r) {
                    onMessageSendStream(r);
                } else if (m instanceof Cancel r) {
                    onCancelTask(r);
                } else if (m instanceof Get r) {
                    onGetTask(r);
                } else if (m instanceof Submit) {
                    processEvent(Event.snapshot(State.Submitted));
                } else if (m instanceof Working) {
                    processEvent(Event.status(State.Working));
                } else if (m instanceof Completed) {
                    processEvent(Event.status(State.Completed));
                } else if (m instanceof Reply) {
                    processEvent(Event.agentMessage());
                } else if (m instanceof Canceled) {
                    processEvent(Event.status(State.Canceled));
                    cancelCallbackReturned();
                    callbacksOutstanding--;
                } else if (m instanceof Subscribe r) {
                    onSubscribeToTask(r);
                } else if (m instanceof Tap r) {
                    onTap(r);
                } else if (m instanceof Disconnect r) {
                    onDisconnect(r);
                } else if (m instanceof End) {
                    end = true;
                } else if (m instanceof SubEnd se) {
                    if (se.req() != 6 || sub6 == null || end6) {
                        throw new IllegalStateException("server: one SubEnd{6} from sub6, got " + se);
                    }
                    end6 = true;
                } else if (m instanceof AuthRequired) {
                    // a2a-java 3f321f1c: requiresAuth() emits a status update whose final flag is the state's
                    // isFinal(), false for AUTH_REQUIRED (AE 450-462, 128); the bus commits it under the same guard
                    // as Working (MEBP 284-290, TM 285-296) and distributes it to every child. A stream's consumer
                    // forwards it and stays open (EC 249, 256, 337-340): consumeAtStream closes only at a final
                    // state, and the timed close of an interrupted stream (EC 193, 210-213) is removed with every
                    // timeout (C8). The subscribe check (DRH 1364-1370) and the cancel path (DRH 726-797) read the
                    // stored state through isFinal, which AuthRequired passes, so they need no arm of their own.
                    processEvent(Event.status(State.AuthRequired));
                } else if (m instanceof ExecDone) {
                    execDone = true;
                    if (between) {
                        // The turn has ended: the hidden latch lets the client send its Go's.
                        latchAfterFlush = true;
                    }
                }
                flush();
            }
            Channel.send(M, exec, new Shutdown());
        }

        /**
         * Sends this step's outputs. Each subscriber's outputs keep their order; different subscribers'
         * outputs interleave in any way, as their consumer threads do (EC 101; RA 90).
         */
        private void flush() {
            List<List<MpMessage>> lanes = new ArrayList<>();
            for (Child ch : children) {
                if (!ch.out.isEmpty() && !ch.disconnected) {
                    lanes.add(new ArrayList<>(ch.out));
                }
                ch.out.clear();
            }
            for (Child ch : retired) {
                if (!ch.out.isEmpty() && !ch.disconnected) {
                    lanes.add(new ArrayList<>(ch.out));
                }
                ch.out.clear();
            }
            retired.clear();
            while (!lanes.isEmpty()) {
                int i = lanes.size() == 1 ? 0 : Nondet.chooseIndex(lanes.size());
                List<MpMessage> lane = lanes.get(i);
                MpMessage out = lane.remove(0);
                Tid dst = to(reqOf(out));
                if (dst.equals(client)) {
                    sentToClient++;
                }
                Channel.send(M, dst, out);
                if (lane.isEmpty()) {
                    lanes.remove(i);
                }
            }
            if (latchAfterFlush) {
                // As the Rust twin's Gate::after: the latch goes last in its step, hidden, with the count of the
                // messages sent to the client before it.
                latchAfterFlush = false;
                Channel.send(M, Visibility.INVISIBLE, client, new Latch(sentToClient));
            }
        }

        /** Closed children whose last outputs are still to be sent in this step. */
        private final List<Child> retired = new ArrayList<>();

        /** The harness's routing: requests 5 and 6 to the subscriber, every other request to the client. */
        private Tid to(int req) {
            if (req == 6 && sub6 != null) {
                return sub6;
            }
            return (req == 5 || req == 6) && sub != null ? sub : client;
        }

        /**
         * DRH 1342-1387 @369ee867, up to the tap. The route's check (RT 559 calling DRH 1705-1724) reads the store:
         * absent, {@code TaskNotFoundError} (1715-1717); final, {@code UnsupportedOperationError} (1719-1723); both
         * answered as a plain error response with no stream and no tap. The later reads (JH 419, DRH 1346-1360) see
         * the same state in this step. Otherwise the snapshot is the stored state (DRH 1346), the first item of the
         * stream (DRH 1383-1386, AU 124-129), here sent in this step; the child is attached in this step too (the
         * fix: read and tap under the bus lock, DRH'' readAndTap, MEBP'' withEventProcessingPaused), so events
         * committed from the next step on reach it (U2); then the server's {@code Tap} to itself. The source emits
         * the snapshot after the tap, when the SSE writer subscribes (RT 571, 393; SRW 76), before every item of the
         * child (AU 124-129), so the subscriber reads the same items.
         */
        private void onSubscribeToTask(Subscribe r) {
            if (stored == null) {
                // a2a-java: TaskNotFoundError; also on the Message-only path, which stores no task (TM 162-171)
                Channel.send(M, to(r.req()), new SubErr(r.req(), SubCode.TaskNotFound));
                return;
            }
            if (isFinal(stored)) {
                // a2a-java: UnsupportedOperationError
                Channel.send(M, to(r.req()), new SubErr(r.req(), SubCode.UnsupportedOperation));
                return;
            }
            Child ch = new Child(true, r.req());
            // A subscribe stream does not pass the fix's prepending operator (onMessageSendStream only).
            ch.firstEventSeen = true;
            streams.put(r.req(), ch);
            pending.add(r.req());
            // Subscribe-window fix: the store read and the tap run under the bus's persist-and-distribute lock
            // (DRH'' readAndTap through MEBP'' withEventProcessingPaused), so the child is attached in this step,
            // before any later event is committed and distributed. With no queue in the map, createOrTap (DRH 1372).
            if (!mainClosed) {
                children.add(ch);
            }
            Channel.send(M, to(r.req()), new TaskItem(r.req(), T1, stored));
            Channel.send(M, self, new Tap(r.req()));
        }

        /**
         * The server's own {@code Tap}: with the fix the tap (DRH 1365-1373, IQM 82-83, EQ 568-570) ran at {@code
         * ?Subscribe}, so this step only discharges the self-message; nothing is sent and nothing changes otherwise.
         * No SDK counterpart (the Rust twin's early branch).
         */
        private void onTap(Tap r) {
            // Subscribe-window fix: the child was attached at ?Subscribe; the self-message is only discharged
            // (as the Rust twin's early branch). No SDK counterpart.
            pending.remove(r.req());
            if (between && ++tapsSeen == 2) {
                // Both subscriptions are attached: the hidden latch lets the client cancel.
                latchAfterFlush = true;
            }
        }

        /**
         * SRW 84-88 @369ee867, the connection's close: the consumer-cancel callback, then {@code subscription.cancel()},
         * which stops at the transport's tube (JH 784-825). The send stream's callback stops its consumer at its next
         * poll without closing the child (DRH 1119, EC 107-112); the subscribe stream sets no callback (SCC 170-173),
         * so its consumer keeps reading and closes the child at a final event (EC 278-280). Either way nothing more is
         * written to that stream; the main queue, the other streams, the executor and the task are untouched. With the
         * fix a subscribe stream is attached at its {@code ?Subscribe}, so a {@code Tap} still pending changes nothing
         * here. On a closed stream, nothing.
         */
        private void onDisconnect(Disconnect r) {
            Child ch = streams.get(r.req());
            if (ch == null || ch.closed || ch.consumerDone) {
                // no stream, or its StreamClose already went out (or its consumer stopped): nothing changes
                return;
            }
            ch.disconnected = true;
            if (r.req() == 1) {
                ch.consumerDone = true;
            }
        }

        /**
         * DRH 1022-1185: no task is stored; TM creates it from the executor's first event (TM 70-85
         * for a snapshot, 241-256 for a status update). The stream's child is tapped (DRH 1045) before
         * the executor starts (DRH 1072, 1360-1429). Nothing is sent to the client here; the stream
         * carries what the executor emits, behind the fix's prepending operator (see consumeAtStream).
         */
        private void onMessageSendStream(SendStream r) {
            Child ch = new Child(true, r.req());
            streams.put(r.req(), ch);
            // Fix, DRH' 1065-1070: initialTask = mss.task() if the request names a stored task, else a new
            // Task{SUBMITTED, history=[message]}. SendStream carries no task id, so mss.task() is null and the
            // baseline is SUBMITTED (the store holds the state only: no history, no timestamp).
            ch.initialTask = State.Submitted;
            // Fix, DRH' 1079 (registerInitialTask) with MEBP' 105, 166-168, 283-288, 396-399: the store saves
            // that same Task before TM applies a first status update. In the state-only store this equals what
            // TM's ensureTask creates (commit, unchanged), so nothing is registered here.
            children.add(ch);
            Channel.send(M, exec, new Exec(T1));
        }

        /**
         * DRH 702-797. The store is read (723); absent: task not found (724-726); final: not cancelable
         * (729-732), before any tap. Otherwise the cancel's child is tapped (743) and the executor's
         * {@code cancel} is called (761): the external wait. Consumption starts when it returns (785).
         */
        private void onCancelTask(Cancel r) {
            // No task stored, also while a Message-only stream is open: not found at once, without
            // calling the executor's cancel (DRH 723-726).
            if (stored == null) {
                // a2a-java: TaskNotFoundError
                Channel.send(M, client, new Err(r.req(), ANY_ERROR));
                return;
            }
            if (isFinal(stored)) {
                Channel.send(M, client, new CancelErr(r.req(), Code.TaskNotCancelable));
                return;
            }
            children.add(new Child(false, r.req()));
            Channel.send(M, exec, new CancelCb(T1));
            callbacksOutstanding++;
            // DRH 778-779: the stream's running-agent entry was removed when the stream was set up
            // (DRH 1174), so there is nothing to cancel there.
        }

        /**
         * The executor's {@code cancel} returned (it emitted its one {@code Canceled}): the cancel
         * whose callback was outstanding starts consuming its child (DRH 785), oldest event first.
         */
        private void cancelCallbackReturned() {
            for (Child ch : List.copyOf(children)) {
                if (!ch.stream && !ch.consuming) {
                    ch.consuming = true;
                    List<Event> backlog = new ArrayList<>(ch.queued);
                    ch.queued.clear();
                    for (Event ev : backlog) {
                        consumeAtCancel(ch, ev);
                    }
                    retireIfClosed(ch);
                    return;
                }
            }
        }

        /** DRH 561-573. */
        private void onGetTask(Get r) {
            // After a Message-only stream nothing was stored (TM 154-207): not found (DRH 565-568).
            if (stored == null) {
                // a2a-java: TaskNotFoundError
                Channel.send(M, client, new Err(r.req(), ANY_ERROR));
            } else {
                Channel.send(M, client, new GetOk(r.req(), T1, stored));
            }
        }

        /**
         * MEBP 217-312: commit first (234, through TM.process), then distribute to the children in
         * tap order (277; EQ 807-829: a closed child is skipped). A commit the transition guard
         * rejects distributes an {@code InternalError} instead of the event (MEBP 251-259, 364-368).
         */
        private void processEvent(Event ev) {
            Event toDistribute = commit(ev) ? ev : Event.internalError();
            for (Child child : List.copyOf(children)) {
                if (child.closed) {
                    continue;
                }
                if (child.stream) {
                    consumeAtStream(child, toDistribute);
                } else if (child.consuming) {
                    consumeAtCancel(child, toDistribute);
                } else {
                    child.queued.add(toDistribute);
                }
                retireIfClosed(child);
            }
        }

        private void retireIfClosed(Child child) {
            if (child.closed && children.remove(child)) {
                retired.add(child);
                // EQ 767-801 @369ee867: the last child closing while the task is final closes the main queue,
                // whose close callback removes it from the map (IQM 190-211).
                if (children.isEmpty() && stored != null && isFinal(stored)) {
                    mainClosed = true;
                }
            }
        }

        /**
         * TM.process (TM 152-208): a snapshot is saved as given (70-85), a status update is applied to
         * the stored task or to a new submitted one (91-125, ensureTask 241-256). Both pass the
         * transition guard first (275-286): from a final state only the same state is accepted.
         *
         * @return false if the guard rejected the event; nothing was stored then
         */
        private boolean commit(Event ev) {
            if (ev.message()) {
                // TM 154-207 has no branch for a Message: nothing is created or stored, and the
                // event is distributed as it is (MEBP 237, 277).
                return true;
            }
            State current = stored;
            // Fix, MEBP' 394-399: a first status update of a new task now saves the registered initialTask
            // (SUBMITTED) and TM's ensureTask finds it. In the state-only store that is the SUBMITTED created
            // here before the patch, so this code is unchanged.
            if (!ev.task() && current == null) {
                current = State.Submitted;
                stored = current;
            }
            if (current != null && isFinal(current) && current != ev.state()) {
                return false;
            }
            stored = ev.state();
            return true;
        }

        /**
         * EC 101-302 for the stream, with the transport's conversion. An error fails the core publisher
         * and the consumer stops without closing its child (EC 224-228, 293-297); the transport sends it
         * as one error item and completes (JH 780-818). A final status or a final task is forwarded,
         * then the child closes and the stream completes (EC 232-297). Anything else is forwarded.
         * Fix (DRH' 1142, 1251-1283): every forwarded event passes {@code prependTaskBeforeFirstUpdate}; before a
         * first status update it emits the stream's {@code initialTask}. An error goes through
         * {@code onError} (DRH' 1273-1275) and is not an event of that operator.
         */
        private void consumeAtStream(Child child, Event ev) {
            if (child.consumerDone) {
                return;
            }
            if (ev.error()) {
                // a2a-java: InternalError
                child.out.add(new Err(child.req, ANY_ERROR));
                child.out.add(new StreamClose(child.req));
                child.consumerDone = true;
                return;
            }
            // Fix, DRH' 1262-1268: the first event that reaches onNext is preceded by initialTask if it is a
            // TaskStatusUpdateEvent or TaskArtifactUpdateEvent (no artifacts here); a first Task (Submit) or
            // Message (Reply) passes unchanged. Every event, the first included, is then sent (DRH' 1269).
            if (!child.firstEventSeen) {
                child.firstEventSeen = true;
                if (!ev.task() && !ev.message()) {
                    child.out.add(new TaskItem(child.req, T1, child.initialTask));
                }
            }
            if (ev.message()) {
                // EC 235-238: a Message is the complete response; it is sent, then the child closes
                // (EC 258-264) and the stream completes (EC 296). Nothing is sent before it.
                child.out.add(new MessageItem(child.req));
                child.out.add(new StreamClose(child.req));
                child.closed = true;
                child.consumerDone = true;
                return;
            }
            if (ev.task()) {
                child.out.add(new TaskItem(child.req, T1, ev.state()));
            } else {
                child.out.add(new Status(child.req, T1, ev.state(), isFinal(ev.state())));
            }
            if (isFinal(ev.state())) {
                child.out.add(new StreamClose(child.req));
                child.closed = true;
                child.consumerDone = true;
            }
        }

        /**
         * RA 72-266 and DRH 785-797 for the cancel. The first event of any kind wakes the waiter
         * (RA 129-171). An error is thrown as the answer (EC 224-228, RA 197-202, 223-240). Otherwise the
         * result is the captured task snapshot if the event was one (RA 116-124, 245-251), else the
         * stored task (RA 252-257, 268-272); it is the answer if canceled, else the cancel is refused
         * (DRH 792-795). The consumer keeps reading in the background (RA 184-191), without output,
         * until an error stops it (EC 224-228) or a final event closes its child (EC 262-264).
         */
        private void consumeAtCancel(Child child, Event ev) {
            if (child.consumerDone) {
                return;
            }
            if (ev.message()) {
                // A cancel's child exists only once a task is stored (DRH 723-726), and the scripted
                // executor answers a Message only as its first and only event.
                throw new IllegalStateException("a Message reached a cancel's consumer: outside the scenario");
            }
            if (!child.answered) {
                child.answered = true;
                if (ev.error()) {
                    // a2a-java: InternalError
                    child.out.add(new Err(child.req, ANY_ERROR));
                } else {
                    State state = ev.task() ? ev.state() : stored;
                    if (state == State.Canceled) {
                        child.out.add(new CancelOk(child.req, T1, state));
                    } else {
                        child.out.add(new CancelErr(child.req, Code.TaskNotCancelable));
                    }
                }
            }
            if (ev.error()) {
                child.consumerDone = true;
            } else if (isFinal(ev.state())) {
                child.closed = true;
                child.consumerDone = true;
            }
        }
    }
}
