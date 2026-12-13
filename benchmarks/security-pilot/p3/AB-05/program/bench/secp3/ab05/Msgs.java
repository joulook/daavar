package bench.secp3.ab05;

import org.mpi_sws.jmc.mp.events.MpMessage;
import org.mpi_sws.jmc.mp.summary.Tag;

/**
 * The vocabulary of P3 row AB-05 (artifact chunk integrity; A2ABreak #5). Adapted from P3 AT-09's Msgs.java
 * (benchmarks/security-pilot/p3/AT-09/program/bench/secp3/at09/Msgs.java): the event payload is now a chunk of one
 * artifact, the Task snapshot carries that artifact's parts, the {@code final} ending is gone (every task event is
 * a non-final artifact update), and the hidden port messages are AT-09's.
 *
 * <p>One task {@code t1}, already stored and non-terminal, whose execution is running (its main queue is in the
 * queue manager). The executor publishes chunks {@code c1..cn} of one artifact {@code a1} as
 * TaskArtifactUpdateEvents: {@code c1} with {@code append = false} (it creates {@code a1} with part 1), {@code ci}
 * for i >= 2 with {@code append = true} (part i appended to {@code a1}). This is the streaming-text pattern the
 * a2a-java client documents (client/base/.../TaskUpdateEvent.java:83 at 3f321f1c, "Incremental: New parts appended
 * to existing artifact").
 *
 * <p>Parts codes: the parts of {@code a1} in order, as decimal digits (parts 1..8), e.g. {@code 12} = [1, 2],
 * {@code 122} = [1, 2, 2]; {@code 0} = the Task has no artifact {@code a1}. Every artifact {@code a1} has at least one
 * part, so 0 is unambiguous.
 *
 * <p>Visible messages (in the words of {@code observer}, and in verdict mode {@code monitor}): {@link Subscribe},
 * {@link TaskItem}, {@link SubErr}, {@link Item}, {@link End}, {@link Bye}, {@link Verdict}. Every other message is
 * exchanged between hidden roles only.
 */
public final class Msgs {

    private Msgs() {}

    /** The task. */
    public static final String TASK = "t1";

    /** Parts code: {@code code} with part {@code p} appended. */
    public static long append(long code, int p) {
        return code * 10 + p;
    }

    /**
     * a2a-java's {@code Utils.appendArtifactToTask} (spec/src/main/java/org/a2aproject/sdk/spec/util/Utils.java:116-182
     * at 3f321f1c) restricted to the one artifact id {@code a1}, on a parts code: {@code append = false} replaces the
     * artifact or adds it (:136-146: the artifact becomes [ev]); {@code append = true} appends the chunk's part to the
     * existing artifact (:148-170), or, with no artifact a1, ignores the chunk (:171-177, a warning only). The server
     * applies it when it saves an event (TaskManager.saveTaskEvent, TM:141-155, :150) and the client when it receives
     * one on a stream (ClientTaskManager.saveTaskEvent, CTM:89-106, :104); the same function in both.
     */
    public static long appendArtifact(long code, int ev, boolean append) {
        if (!append) {
            return ev;
        }
        return code == 0 ? 0 : append(code, ev);
    }

    /** The parts code of [1..n]. */
    public static long whole(int n) {
        long c = 0;
        for (int p = 1; p <= n; p++) {
            c = append(c, p);
        }
        return c;
    }

    // ---- environment and visible protocol -------------------------------------------------------------------------

    /** agent (the executor's enqueue of chunk {@code ev} on the task's main queue) to the bus / spec server. */
    @Tag("Event")
    public record Event(int ev, boolean append) implements MpMessage {}

    /** observer to the request handler / spec server: SubscribeToTask (A2A 3.1.6), request {@code req}. */
    @Tag("Subscribe")
    public record Subscribe(int req, String task) implements MpMessage {}

    /**
     * The stream's first item: the Task as stored at the subscription (A2A 1.0.0 3.1.6), with the parts of artifact
     * {@code a1} it holds ({@code parts}, a parts code) and whether its state is terminal (never, in AB-05).
     */
    @Tag("TaskItem")
    public record TaskItem(int req, String task, long parts, boolean fin) implements MpMessage {}

    /** The refusal of a subscribe to a terminal task (UnsupportedOperationError); unreachable in AB-05. */
    @Tag("SubErr")
    public record SubErr(int req) implements MpMessage {}

    /** A stream item of request {@code req}: the TaskArtifactUpdateEvent of chunk {@code ev} with its append flag. */
    @Tag("Item")
    public record Item(int req, int ev, boolean append) implements MpMessage {}

    /** Harness: the stream of {@code req} is still open at quiescence; the observer stops reading it. */
    @Tag("End")
    public record End(int req) implements MpMessage {}

    /** observer: no more requests (the harness's end of the client session). */
    @Tag("Bye")
    public record Bye() implements MpMessage {}

    /** Verdict mode: the monitor's verdict, sent to itself (visible). */
    @Tag("Verdict")
    public record Verdict(boolean ok) implements MpMessage {}

    // ---- hidden: the port's processes (AT-09's, payloads changed) -------------------------------------------------

    /** handler to tstore: taskStore.get(id) (DRH:1356; InMemoryTaskStore:127-129). */
    @Tag("Get")
    public record Get(String task) implements MpMessage {}

    /** tstore to handler: the stored Task: the parts of a1 it holds, and whether its state is terminal. */
    @Tag("Stored")
    public record Stored(long parts, boolean fin) implements MpMessage {}

    /** bus to tstore: updateTaskStore's save of the Task with chunk {@code ev} applied (MEBP:284 -> TM:141-155). */
    @Tag("Save")
    public record Save(int ev, boolean append) implements MpMessage {}

    /** tstore to bus: the save returned. */
    @Tag("Saved")
    public record Saved() implements MpMessage {}

    /** handler to mainq: queueManager.tap(id) (DRH:1375; IMQ:81-84 -> EQ:575-585, children.add :577). */
    @Tag("Tap")
    public record Tap(int req) implements MpMessage {}

    /** mainq to handler: tap returned the ChildQueue. */
    @Tag("Tapped")
    public record Tapped() implements MpMessage {}

    /** bus to mainq: mainQueue.distributeToChildren(item) (MEBP:336; EQ:815-842). */
    @Tag("Distribute")
    public record Distribute(int ev, boolean append) implements MpMessage {}

    /** mainq to bus: the distribution returned. */
    @Tag("Distributed")
    public record Distributed() implements MpMessage {}

    /** Fixed form: take the task's lock stripe (a2aproject/a2a-java#1371); {@code bus}: the requester. */
    @Tag("Acquire")
    public record Acquire(boolean bus) implements MpMessage {}

    /** Fixed form: the lock is held by the requester. */
    @Tag("Granted")
    public record Granted() implements MpMessage {}

    /** Fixed form: release the lock. */
    @Tag("Unlock")
    public record Unlock() implements MpMessage {}

    /** bus to mainq, tstore (and lock): every event processed (harness end). */
    @Tag("BusDone")
    public record BusDone() implements MpMessage {}

    /** handler to mainq, tstore (and lock): no more subscribes (harness end, after the observer's Bye). */
    @Tag("HandlerDone")
    public record HandlerDone() implements MpMessage {}
}
