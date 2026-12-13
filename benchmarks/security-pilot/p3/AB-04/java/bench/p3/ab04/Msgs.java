// Copied from p3/AT-02 (benchmarks/security-pilot/p3/AT-02/, itself from p3/AT-09); AB-04 adds the records after
// HandlerDone (authorization provider, revoker) and changes the package.
package bench.p3.ab04;

import org.mpi_sws.jmc.mp.events.MpMessage;
import org.mpi_sws.jmc.mp.summary.Tag;

/**
 * The vocabulary of P3 row AT-09 (audit completeness on the subscribe path; the shape of a2aproject/a2a-java#1370). One task {@code t1}, already
 * stored and non-terminal, whose execution is running (its main queue is in the queue manager). The agent publishes
 * task events {@code 1..n}; each is a TaskArtifactUpdateEvent with its own artifact (so the stored Task reflects it),
 * except that with the {@code final} option the last one is a final TaskStatusUpdateEvent (Completed).
 *
 * <p>Event sets are bit masks: bit {@code ev - 1} is event {@code ev}.
 *
 * <p>Visible messages (in the words of {@code observer}, and in verdict mode {@code monitor}): {@link Subscribe},
 * {@link TaskItem}, {@link SubErr}, {@link Item}, {@link End}, {@link Bye}, {@link Verdict}. Every other message
 * is exchanged between hidden roles only.
 */
public final class Msgs {

    private Msgs() {}

    /** The task. */
    public static final String TASK = "t1";

    /** The bit of event {@code ev}. */
    public static int bit(int ev) {
        return 1 << (ev - 1);
    }

    // ---- environment and visible protocol -------------------------------------------------------------------------

    /** agent (the executor's enqueue on the task's main queue, EQ MainQueue -> MainEventBus.submit) to the bus. */
    @Tag("Event")
    public record Event(int ev, boolean fin) implements MpMessage {}

    /** observer to the request handler / spec server: SubscribeToTask (A2A 3.1.6), request {@code req}. */
    @Tag("Subscribe")
    public record Subscribe(int req, String task) implements MpMessage {}

    /**
     * The stream's first item: the Task as stored at the subscription (A2A 3.1.6 :288), with the events it reflects
     * ({@code events}, a mask) and whether its state is terminal.
     */
    @Tag("TaskItem")
    public record TaskItem(int req, String task, int events, boolean fin) implements MpMessage {}

    /** The refusal of a subscribe to a terminal task (UnsupportedOperationError, DRH:1364-1370); no stream follows. */
    @Tag("SubErr")
    public record SubErr(int req) implements MpMessage {}

    /** A stream item of request {@code req}: event {@code ev}; {@code fin}: a final event (the stream ends after it). */
    @Tag("Item")
    public record Item(int req, int ev, boolean fin) implements MpMessage {}

    /**
     * Harness: the stream of {@code req} is still open at quiescence (every event processed, every subscribe
     * answered); the observer stops reading it. A stream that received a final item gets no End.
     */
    @Tag("End")
    public record End(int req) implements MpMessage {}

    /** observer: no more requests (the harness's end of the client session). */
    @Tag("Bye")
    public record Bye() implements MpMessage {}

    /** Verdict mode: the monitor's verdict, sent to itself (visible). */
    @Tag("Verdict")
    public record Verdict(boolean ok) implements MpMessage {}

    // ---- hidden: the port's processes ---------------------------------------------------------------------------

    /** handler to tstore: taskStore.get(id) (DRH:1356; InMemoryTaskStore:127-129). */
    @Tag("Get")
    public record Get(String task) implements MpMessage {}

    /** tstore to handler: the stored Task: the events it reflects, and whether its state is terminal. */
    @Tag("Stored")
    public record Stored(int events, boolean fin) implements MpMessage {}

    /** bus to tstore: updateTaskStore's save of the Task with event {@code ev} applied (MEBP:284, :391-412; InMemoryTaskStore:121-124). */
    @Tag("Save")
    public record Save(int ev, boolean fin) implements MpMessage {}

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
    public record Distribute(int ev, boolean fin) implements MpMessage {}

    /** mainq to bus: the distribution returned. */
    @Tag("Distributed")
    public record Distributed() implements MpMessage {}

    /** Fixed form: take the task's lock stripe (a2aproject/a2a-java#1371, MEBP' persistAndDistributeLocks); {@code bus}: the requester. */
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

    // ---- AB-04: the authorization provider and the revocation (hidden) -------------------------------------------

    /** handler to acl: enforceRead(context, t1, SUBSCRIBE_TO_TASK) (DRH:1355 -> :602-612 -> provider.checkRead). */
    @Tag("AclCheck")
    public record AclCheck(int req) implements MpMessage {}

    /** acl to handler: the provider's answer. */
    @Tag("AclAns")
    public record AclAns(int req, boolean ok) implements MpMessage {}

    /** revoker to acl (spec: server): the application revokes the observer's read access to t1. */
    @Tag("Revoke")
    public record Revoke() implements MpMessage {}

    /** acl (spec: server) to revoker: the revocation is committed. */
    @Tag("RevokeOk")
    public record RevokeOk() implements MpMessage {}

    /** handler to a stream's writer (harness end): its stream never opened. */
    @Tag("Unused")
    public record Unused() implements MpMessage {}

    /** observer to revoker (schedule seq): every opened stream has been read to its end. */
    @Tag("Go")
    public record Go() implements MpMessage {}
}
