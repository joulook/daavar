// Copied from p3/AT-09 (benchmarks/security-pilot/p3/AT-09/, at09 -> at02 renamed only).
package bench.secp3.at02;

import bench.secp3.at02.Msgs.Acquire;
import bench.secp3.at02.Msgs.Bye;
import bench.secp3.at02.Msgs.BusDone;
import bench.secp3.at02.Msgs.Distribute;
import bench.secp3.at02.Msgs.Distributed;
import bench.secp3.at02.Msgs.End;
import bench.secp3.at02.Msgs.Event;
import bench.secp3.at02.Msgs.Get;
import bench.secp3.at02.Msgs.Granted;
import bench.secp3.at02.Msgs.HandlerDone;
import bench.secp3.at02.Msgs.Item;
import bench.secp3.at02.Msgs.Save;
import bench.secp3.at02.Msgs.Saved;
import bench.secp3.at02.Msgs.Stored;
import bench.secp3.at02.Msgs.SubErr;
import bench.secp3.at02.Msgs.Subscribe;
import bench.secp3.at02.Msgs.Tap;
import bench.secp3.at02.Msgs.Tapped;
import bench.secp3.at02.Msgs.TaskItem;
import bench.secp3.at02.Msgs.Unlock;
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
 *       misses the item either way). A child's consumer (EC, consumeAll on eventConsumerExecutor) forwards the
 *       child's items in FIFO order to the SSE stream: modelled as mainq sending {@code Item} to the observer on the
 *       stream's request id (P2P keeps the order; EC:274 tube.send). A final event is detected at EC:248-250; the
 *       consumer sends it (EC:274), closes its queue (EC:278-280), leaves the loop (EC:297), and the stream completes
 *       (EC:309-312).</li>
 *   <li>{@code handler}: the request thread of DRH.onSubscribeToTask (DRH:1352-1398), one request at a time.
 *       validateRequiredId (:1353) and enforceRead (:1355) pass (the observer is an authorised reader of t1); then
 *       taskStore.get (:1356, {@code Get}); the task exists (:1357-1359); terminal: UnsupportedOperationError
 *       (:1364-1370, {@code SubErr}, no tap); otherwise queueManager.tap (:1375, {@code Tap}); the queue is present
 *       (scenario), so createOrTap (:1378-1383) is not taken; then the consumer (:1390-1391) and the publisher with the
 *       Task read at :1356 prepended as the first item (:1393-1396; AU:119-137 sends it before requesting source
 *       items: {@code TaskItem}), emitted once the SSE writer subscribes, after the method returned. The Task is
 *       emitted by the publisher, not on the request thread; the handler process stands for both.</li>
 *   <li>{@code lock} (fixed form only): the task's lock stripe of PR #1371 (a2a-java 32e658d4, MEBP'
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
 * interrupted or closed from outside. Under these, an enqueued item is delivered: Deliver at the enqueue stands for
 * delivery.
 *
 * <p>Notes (end-state monitor): Commit in tstore's save step, Snap in the handler's step that sends the TaskItem
 * (its content = the stored task read at :1356), Deliver in mainq's distribute step per child. Every hidden
 * message is a plain value; the monitor needs no clocks (it checks sets at quiescence).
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
                fin |= s.fin();
                nt.commit(s.ev());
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
    static void mainq(Tid bus, Tid handler, Tid observer, Notes.Notifier nt) {
        List<Integer> children = new ArrayList<>();   // request ids of tapped children, in tap order (EQ:577)
        List<Integer> closed = new ArrayList<>();     // children whose consumer completed at a final event
        boolean busDone = false;
        boolean handlerDone = false;
        while (!busDone || !handlerDone) {
            MpMessage msg = Channel.recv(M);
            if (msg instanceof Tap t) {                                          // IMQ:81-84 -> EQ:575-585
                children.add(t.req());
                Channel.send(M, handler, new Tapped());
            } else if (msg instanceof Distribute d) {                            // EQ:815-842 (snapshot :821)
                for (int r : children) {
                    if (closed.contains(r)) {
                        continue;                                                // EQ:829-833 (closed child skipped)
                    }
                    nt.deliver(r, d.ev());
                    Channel.send(M, observer, new Item(r, d.ev(), d.fin()));     // EQ:836 enqueue; consumer EC:274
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
                Channel.send(M, observer, new End(r));
            }
        }
        nt.fin();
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
    static void handler(Tid observer, Tid tstore, Tid mainq, Tid lock, Notes.Notifier nt) {
        while (true) {
            MpMessage msg = Channel.recv(M);
            if (msg instanceof Subscribe s) {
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
                    nt.refused(s.req());
                    Channel.send(M, observer, new SubErr(s.req()));
                    continue;
                }
                Channel.send(M, mainq, new Tap(s.req()));                        // :1375
                Channel.recv(M, Tapped.class);
                if (lock != null) {
                    Channel.send(M, lock, new Unlock());
                }
                nt.snap(s.req(), st.events());                                   // :1393-1396, the first item
                Channel.send(M, observer, new TaskItem(s.req(), s.task(), st.events(), false));
            } else if (msg instanceof Bye) {
                Channel.send(M, tstore, new HandlerDone());
                Channel.send(M, mainq, new HandlerDone());
                if (lock != null) {
                    Channel.send(M, lock, new HandlerDone());
                }
                nt.fin();
                return;
            } else {
                throw new IllegalStateException("handler: unexpected " + msg);
            }
        }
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
