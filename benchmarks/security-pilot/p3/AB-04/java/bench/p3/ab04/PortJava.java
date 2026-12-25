// Copied from p3/AT-02 (benchmarks/security-pilot/p3/AT-02/port-java/, itself AT-09's port). AB-04 changes, each
// marked "AB-04": the handler's enforceRead goes to the new acl process; the acl process; per-stream writer processes
// (the Task and the enqueued items go to the stream's writer, which writes them); the notes (Write in the writer's
// write step, Revoke in acl's step; handler, mainq and tstore note nothing). The lock (portfix) is unused here.
package bench.p3.ab04;

import bench.p3.ab04.Msgs.AclAns;
import bench.p3.ab04.Msgs.AclCheck;
import bench.p3.ab04.Msgs.Revoke;
import bench.p3.ab04.Msgs.RevokeOk;
import bench.p3.ab04.Msgs.Acquire;
import bench.p3.ab04.Msgs.Bye;
import bench.p3.ab04.Msgs.BusDone;
import bench.p3.ab04.Msgs.Distribute;
import bench.p3.ab04.Msgs.Distributed;
import bench.p3.ab04.Msgs.End;
import bench.p3.ab04.Msgs.Event;
import bench.p3.ab04.Msgs.Get;
import bench.p3.ab04.Msgs.Granted;
import bench.p3.ab04.Msgs.HandlerDone;
import bench.p3.ab04.Msgs.Item;
import bench.p3.ab04.Msgs.Save;
import bench.p3.ab04.Msgs.Saved;
import bench.p3.ab04.Msgs.Stored;
import bench.p3.ab04.Msgs.SubErr;
import bench.p3.ab04.Msgs.Subscribe;
import bench.p3.ab04.Msgs.Tap;
import bench.p3.ab04.Msgs.Tapped;
import bench.p3.ab04.Msgs.TaskItem;
import bench.p3.ab04.Msgs.Unused;
import bench.p3.ab04.Msgs.Unlock;
import org.mpi_sws.jmc.api.mp.Channel;
import org.mpi_sws.jmc.mp.events.CommunicationModel;
import org.mpi_sws.jmc.mp.events.MpMessage;
import org.mpi_sws.jmc.mp.events.Tid;

import java.util.ArrayList;
import java.util.List;

/**
 * The mp port of the a2a-java subscribe path against concurrent event processing (a2aproject/a2a-java 3f321f1c).
 * Paths: {@code S} = server-common/src/main/java/org/a2aproject/sdk/server; DRH =
 * S/requesthandlers/DefaultRequestHandler.java, MEBP = S/events/MainEventBusProcessor.java, EQ =
 * S/events/EventQueue.java, IMQ = S/events/InMemoryQueueManager.java, EC = S/events/EventConsumer.java, IMTS =
 * S/tasks/InMemoryTaskStore.java, TM = S/tasks/TaskManager.java, AU = S/util/async/AsyncUtils.java. Line numbers are
 * at 3f321f1c (EQ and DRH differ from 369ee867; the lines cited here are read at 3f321f1c).
 *
 * <p>Threads and shared objects to processes (concurrency abstracted, semantics kept):
 * <ul>
 *   <li>{@code bus}: the MainEventBusProcessor thread (MEBP:241-262), one event at a time in submission order. For
 *       each event, processEvent (MEBP:264-370): Step 1 updateTaskStore (MEBP:284 -> :391-412: TaskManager.process
 *       reads the task, applies the event and saves it, TM:141-155, :251-265, :308-315; the bus is the task's only
 *       writer, so the save, IMTS:121-124, is the one step another thread can observe: {@code Save}); Step 2 the push notification (MEBP:326-328; no push configuration in the scenario, so
 *       sendPushNotification sends nothing, not modelled); Step 3 mainQueue.distributeToChildren (MEBP:336), a
 *       synchronous call ({@code Distribute}, answered {@code Distributed}).</li>
 *   <li>{@code tstore}: the TaskStore (InMemoryTaskStore, a ConcurrentHashMap: get IMTS:127-129 and save IMTS:121-124
 *       linearizable, one atomic step each; the D3 harness's LinearizedStore abstraction, as pilot row 1).</li>
 *   <li>{@code mainq}: the task's MainQueue's children list (EQ:518, a CopyOnWriteArrayList) with the children's
 *       queues and consumers. tap (EQ:575-585, add :577) appends a child; distributeToChildren (EQ:815-842) iterates a snapshot
 *       of the list and enqueues the item into each child (one atomic step here: a child tapped after the snapshot
 *       misses the item either way). AB-04: mainq hands each enqueued item to the stream's writer (EQ:836); the
 *       child's consumer (EC, consumeAll on eventConsumerExecutor) and the SSE writer are the {@code writer<r>}
 *       process below, which writes the items in FIFO order (P2P keeps the order; EC:274 tube.send). A final event is
 *       detected at EC:248-250; the consumer sends it (EC:274), closes its queue (EC:278-280), leaves the loop
 *       (EC:297), and the stream completes (EC:309-312).</li>
 *   <li>{@code handler}: the request thread of DRH.onSubscribeToTask (DRH:1352-1398), one request at a time.
 *       validateRequiredId (:1353) passes; AB-04: enforceRead (:1355) asks {@code acl} and may refuse; then
 *       taskStore.get (:1356, {@code Get}); the task exists (:1357-1359); terminal: UnsupportedOperationError
 *       (:1364-1370, {@code SubErr}, no tap); otherwise queueManager.tap (:1375, {@code Tap}); the queue is present
 *       (scenario), so createOrTap (:1378-1383) is not taken; then the consumer (:1390-1391) and the publisher with the
 *       Task read at :1356 prepended as the first item (:1393-1396; AU:119-137 sends it before requesting source
 *       items: {@code TaskItem}). AB-04: the handler hands the Task to the stream's {@code writer<r>}, which emits it
 *       (the publisher, after the method returned), not the request thread.</li>
 *   <li>{@code lock} (fixed form only): the task's lock stripe of a2aproject/a2a-java#1371 (a2a-java 32e658d4, MEBP'
 *       persistAndDistributeLocks / withEventProcessingPaused): the bus holds it from before Step 1 until Step 3
 *       returned; the subscribe holds it around the get and the tap.</li>
 * </ul>
 *
 * <p>Scenario restrictions (stated, not modelled as branches): t1 is stored and its main queue is in the queue
 * manager's map (its execution is running); no push configuration; no replication hook (MEBP:296-302 inert), no
 * TaskStreamLifecycleHook (EQ:578-584, MEBP:340-348 inert); persistence succeeds (no InternalError distribution,
 * MEBP:309-318); the consumer does not time out (EC:160-220: the executor has not completed while events remain);
 * every child's queue has capacity for all events (DEFAULT_QUEUE_SIZE 1000, EQ:43, :91; at most 8 events here), so no
 * enqueue overflows or closes the child (EQ:955-960, :989-991); consumption succeeds, and no stream is cancelled,
 * interrupted or closed from outside (AB-04: except by the revocation, which closes nothing). Under these, an
 * enqueued item is eventually written; AB-04 notes the write at the writer, not at the enqueue.
 *
 * <p>AB-04: {@code acl} = the application's TaskAuthorizationProvider state for (Observer, t1)
 * (server-common/.../server/auth/TaskAuthorizationProvider.java; its checkRead is called only at request entry:
 * DRH:1355 for SubscribeToTask, DRH:602-612). A revocation is a change of that state by the application (the SDK has
 * no revocation operation: no "revok" in any non-test source at 3f321f1c, 369ee867 or upstream main bc7f9d74). Nothing
 * on the stream path consults the provider again: the consumer forwards every item (EC:274), the subscribe's
 * publisher only converts and prepends the Task (DRH:1390-1396), and the send-stream wrapper only forwards
 * (DRH:1188-1195 onNext); a stream ends at a final item, a client cancel or an error.
 *
 * <p>AB-04: {@code writer<r>} = stream r's emission: the subscribe's publisher (the Task prepended, emitted
 * before any source item is requested, AsyncUtils:119-132), the child queue's consumer (EC:274 tube.send) and the SSE
 * writer (reference/common/.../quarkus/SseResponseWriter.java:116). AT-09's restrictions made the child enqueue stand
 * for delivery (an enqueued item is delivered eventually); for AB-04's temporal property the enqueue is not the write:
 * the handler hands the Task and mainq hands each enqueued item to the stream's writer, which writes them in that order
 * (Task first, then the child queue's FIFO order) at steps of its own. A revoke can therefore fall between an enqueue
 * and its write. One writer per stream, independent of the other streams.
 *
 * <p>Notes (AB-04, ordered with acknowledgements, Notes.java): Revoke in acl's step that changes the state; Write in
 * the writer's step that writes the item to the observer, before the write (ev 0 = the Task). Not items of P (not
 * noted): a refusal ({@code SubErr}, no stream), the harness's {@code End} (Msgs.java: the stream is still open at
 * quiescence; not an SDK write). Error items are outside the scenario (no failure, as AT-09).
 */
final class PortJava {

    private PortJava() {}

    private static final CommunicationModel M = CommunicationModel.P2P;

    /** InMemoryTaskStore for t1 as a process. Ends after the bus's and the handler's harness ends. */
    static void tstore(Tid bus, Tid handler, Notes.Notifier nt) {
        int events = 0;          // the artifacts (events) the stored Task reflects
        boolean fin = false;     // the stored Task's state is terminal
        boolean busDone = false;
        boolean handlerDone = false;
        while (!busDone || !handlerDone) {
            MpMessage msg = Channel.recv(M);
            if (msg instanceof Get) {                                            // DRH:1356 -> IMTS:127-129
                Channel.send(M, handler, new Stored(events, fin));
            } else if (msg instanceof Save s) {                                  // MEBP:284 -> TM -> IMTS:121-124
                events |= Msgs.bit(s.ev());
                fin |= s.fin();                                                  // AB-04: no note
                Channel.send(M, bus, new Saved());
            } else if (msg instanceof BusDone) {
                busDone = true;
            } else if (msg instanceof HandlerDone) {
                handlerDone = true;
            } else {
                throw new IllegalStateException("tstore: unexpected " + msg);
            }
        }
        nt.fin();
    }

    /** The MainQueue's children and their consumers. Ends after the bus's and the handler's harness ends. */
    static void mainq(Tid bus, Tid handler, Tid[] writer) {
        mainq(bus, handler, writer, 0, new Notes.Notifier(-1, null));
    }

    /**
     * Split and second client (README): {@code held} (0 = none) is the request id of the second client's stream, tapped
     * before the scenario starts; {@code nt} notes the enqueue of an event into the observer's open streams (one note
     * per distribution, which is one atomic step here), before the enqueue.
     */
    static void mainq(Tid bus, Tid handler, Tid[] writer, int held, Notes.Notifier nt) {
        List<Integer> children = new ArrayList<>();   // request ids of tapped children, in tap order (EQ:577)
        List<Integer> closed = new ArrayList<>();     // children whose consumer completed at a final event
        if (held != 0) {
            children.add(held);
        }
        boolean busDone = false;
        boolean handlerDone = false;
        while (!busDone || !handlerDone) {
            MpMessage msg = Channel.recv(M);
            if (msg instanceof Tap t) {                                          // IMQ:81-84 -> EQ:575-585
                children.add(t.req());
                Channel.send(M, handler, new Tapped());
            } else if (msg instanceof Distribute d) {                            // EQ:815-842 (snapshot :821)
                int reqs = 0;                                                    // the observer's open streams
                for (int r : children) {
                    reqs |= r == held || closed.contains(r) ? 0 : Msgs.bit(r);
                }
                if (reqs != 0) {
                    nt.enq(d.ev(), reqs);
                }
                for (int r : children) {
                    if (closed.contains(r)) {
                        continue;                                                // EQ:829-833 (closed child skipped)
                    }
                    Channel.send(M, writer[r], new Item(r, d.ev(), d.fin()));    // EQ:836 enqueue (AB-04: to the writer)
                    if (d.fin()) {
                        closed.add(r);                                           // EC:248-250, :278-297, :309-312
                    }
                }
                Channel.send(M, bus, new Distributed());
            } else if (msg instanceof BusDone) {
                busDone = true;
            } else if (msg instanceof HandlerDone) {
                handlerDone = true;
            } else {
                throw new IllegalStateException("mainq: unexpected " + msg);
            }
        }
        for (int r : children) {                                                 // harness: still open at quiescence
            if (!closed.contains(r)) {
                Channel.send(M, writer[r], new End(r));                          // AB-04: via the writer
            }
        }
    }

    /** The MainEventBusProcessor thread: {@code events} events of t1, in order. */
    static void bus(int events, Tid tstore, Tid mainq, Tid lock) {
        for (int i = 0; i < events; i++) {
            Event e = Channel.recv(M, Event.class);                              // MEBP:246 eventBus.take()
            if (lock != null) {                                                  // fixed: MEBP' synchronized(lockFor)
                Channel.send(M, lock, new Acquire(true));
                Channel.recv(M, Granted.class);
            }
            Channel.send(M, tstore, new Save(e.ev(), e.fin()));                  // Step 1, MEBP:284
            Channel.recv(M, Saved.class);
            Channel.send(M, mainq, new Distribute(e.ev(), e.fin()));             // Step 3, MEBP:336
            Channel.recv(M, Distributed.class);
            if (lock != null) {
                Channel.send(M, lock, new Unlock());
            }
        }
        Channel.send(M, tstore, new BusDone());
        Channel.send(M, mainq, new BusDone());
        if (lock != null) {
            Channel.send(M, lock, new BusDone());
        }
    }

    /** DRH.onSubscribeToTask's request thread, one request at a time. Ends at the observer's Bye. */
    static void handler(Tid observer, Tid tstore, Tid mainq, Tid lock, Tid acl, Tid[] writer) {
        List<Integer> opened = new ArrayList<>();
        while (true) {
            MpMessage msg = Channel.recv(M);
            if (msg instanceof Subscribe s) {
                Channel.send(M, acl, new AclCheck(s.req()));                     // AB-04: :1355 enforceRead
                AclAns ans = Channel.recv(M, AclAns.class);
                if (!ans.ok()) {                                                 // :602-612 TaskNotFoundError
                    Channel.send(M, observer, new SubErr(s.req()));
                    continue;
                }
                if (lock != null) {                                              // fixed: withEventProcessingPaused
                    Channel.send(M, lock, new Acquire(false));
                    Channel.recv(M, Granted.class);
                }
                Channel.send(M, tstore, new Get(s.task()));                      // :1356
                Stored st = Channel.recv(M, Stored.class);
                if (st.fin()) {                                                  // :1364-1370
                    if (lock != null) {
                        Channel.send(M, lock, new Unlock());
                    }
                    Channel.send(M, observer, new SubErr(s.req()));
                    continue;
                }
                Channel.send(M, mainq, new Tap(s.req()));                        // :1375
                Channel.recv(M, Tapped.class);
                if (lock != null) {
                    Channel.send(M, lock, new Unlock());
                }
                opened.add(s.req());                                             // AB-04: :1393-1396, the first item,
                Channel.send(M, writer[s.req()], new TaskItem(s.req(), s.task(), st.events(), false)); // to the writer
            } else if (msg instanceof Bye) {
                Channel.send(M, acl, new HandlerDone());                         // AB-04
                Channel.send(M, tstore, new HandlerDone());
                Channel.send(M, mainq, new HandlerDone());
                if (lock != null) {
                    Channel.send(M, lock, new HandlerDone());
                }
                for (int r = 1; r < writer.length; r++) {                        // AB-04: harness, unused writers
                    if (!opened.contains(r)) {
                        Channel.send(M, writer[r], new Unused());
                    }
                }
                return;
            } else {
                throw new IllegalStateException("handler: unexpected " + msg);
            }
        }
    }

    /**
     * AB-04: stream {@code req}'s emission (publisher, consumer, SSE writer). First the Task (AsyncUtils:119-132),
     * then the child queue's items in FIFO order (EC:274, SseResponseWriter.java:116); ends after a final item
     * (EC:248-250) or the harness's End, or at once if its stream never opened ({@code Unused}).
     */
    static void writer(int req, Tid observer, Notes.Notifier nt) {
        MpMessage first = Channel.recv(M, x -> x instanceof TaskItem || x instanceof Unused);
        if (first instanceof TaskItem ti) {
            nt.write(req, 0);
            Channel.send(M, observer, ti);
            items(req, observer, nt);
        }
        nt.fin();
    }

    /** The second client's stream (README): open, its Task already written, before the scenario starts. No notes. */
    static void heldWriter(int req, Tid client) {
        items(req, client, new Notes.Notifier(-1, null));
    }

    /** The child queue's items in FIFO order, to the final item or the harness's End. */
    private static void items(int req, Tid client, Notes.Notifier nt) {
        while (true) {
            MpMessage m = Channel.recv(M, x -> x instanceof Item || x instanceof End);
            if (m instanceof Item i) {
                nt.write(req, i.ev());
                Channel.send(M, client, i);
                if (i.fin()) {
                    break;
                }
            } else {
                Channel.send(M, client, m);
                break;
            }
        }
    }

    /**
     * AB-04: the authorization provider's grant of read access on t1 to the observer, changed once by the application
     * (revoke). One step per call: checkRead reads the grant; the revocation writes it (a provider's map, as the
     * TaskAuthorizationProvider Javadoc example's ConcurrentMap, :33). Ends after the revocation and the handler's
     * harness end.
     */
    static void acl(Tid handler, Tid revoker, Notes.Notifier nt) {
        boolean granted = true;
        boolean handlerDone = false;
        while (granted || !handlerDone) {
            MpMessage msg = Channel.recv(M);
            if (msg instanceof AclCheck c) {
                Channel.send(M, handler, new AclAns(c.req(), granted));
            } else if (msg instanceof Revoke) {
                granted = false;
                nt.revoke();
                Channel.send(M, revoker, new RevokeOk());
            } else if (msg instanceof HandlerDone) {
                handlerDone = true;
            } else {
                throw new IllegalStateException("acl: unexpected " + msg);
            }
        }
        nt.fin();
    }

    /** Fixed form: the task's lock stripe. Ends after the bus's and the handler's harness ends. */
    static void lock(Tid bus, Tid handler) {
        boolean held = false;
        boolean busDone = false;
        boolean handlerDone = false;
        while (!busDone || !handlerDone) {
            final boolean h = held;
            MpMessage msg = Channel.recv(M, x -> !(h && x instanceof Acquire));
            if (msg instanceof Acquire a) {
                held = true;
                Channel.send(M, a.bus() ? bus : handler, new Granted());
            } else if (msg instanceof Unlock) {
                held = false;
            } else if (msg instanceof BusDone) {
                busDone = true;
            } else if (msg instanceof HandlerDone) {
                handlerDone = true;
            } else {
                throw new IllegalStateException("lock: unexpected " + msg);
            }
        }
    }
}
