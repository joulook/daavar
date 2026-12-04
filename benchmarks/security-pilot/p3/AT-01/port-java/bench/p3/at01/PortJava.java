package bench.p3.at01;

import bench.p3.at01.Msgs.BarrierAbandon;
import bench.p3.at01.Msgs.BarrierDone;
import bench.p3.at01.Msgs.BarrierRan;
import bench.p3.at01.Msgs.Bool;
import bench.p3.at01.Msgs.Call;
import bench.p3.at01.Msgs.CasClosing;
import bench.p3.at01.Msgs.Cleanup;
import bench.p3.at01.Msgs.Close;
import bench.p3.at01.Msgs.Completed;
import bench.p3.at01.Msgs.Deliver;
import bench.p3.at01.Msgs.DisposeAll;
import bench.p3.at01.Msgs.DisposeWriter;
import bench.p3.at01.Msgs.Emit;
import bench.p3.at01.Msgs.EmitDone;
import bench.p3.at01.Msgs.Eof;
import bench.p3.at01.Msgs.HostEnd;
import bench.p3.at01.Msgs.Item;
import bench.p3.at01.Msgs.Next;
import bench.p3.at01.Msgs.NoWork;
import bench.p3.at01.Msgs.Ok;
import bench.p3.at01.Msgs.Exit;
import bench.p3.at01.Msgs.PutHead;
import bench.p3.at01.Msgs.PutTail;
import bench.p3.at01.Msgs.PutIfAbsent;
import bench.p3.at01.Msgs.ReadClosing;
import bench.p3.at01.Msgs.Remove;
import bench.p3.at01.Msgs.Schedule;
import bench.p3.at01.Msgs.ScheduleBarrier;
import bench.p3.at01.Msgs.StateEnd;
import bench.p3.at01.Msgs.StartTimer;
import bench.p3.at01.Msgs.Stop;
import bench.p3.at01.Msgs.Task;
import bench.p3.at01.Msgs.Timeout;
import bench.p3.at01.Msgs.Wake;
import bench.p3.at01.Msgs.ToolEnd;
import bench.p3.at01.Msgs.Work;
import bench.p3.at01.Msgs.Written;
import bench.p3.at01.Msgs.WriterEnd;
import org.mpi_sws.jmc.api.mp.Channel;
import org.mpi_sws.jmc.mp.events.CommunicationModel;
import org.mpi_sws.jmc.mp.events.MpMessage;
import org.mpi_sws.jmc.mp.events.Tid;

import java.util.ArrayDeque;
import java.util.Deque;

/**
 * P3 row AT-01 (java-sdk form). Copied from P3 AT-05
 * (port-java/bench/p3/at05/PortJava.java, reviewed there for faithfulness) and refined to bytes, nothing else changed in the
 * transport's steps: (1) the stdout write of the writer task is two steps, {@code PutHead} then {@code PutTail}
 * (below, "Byte-level write"); (2) the completion goes to the host, whose main thread then returns and the JVM exits
 * ({@code Exit}), instead of the host staying alive (AT-05's environment restriction, lifted here: the documented
 * host, docs/server-modern.md:246-252 at the pin, serves with {@code transport.start().block()} and the transport's
 * threads are daemons, SMT 68-72, so nothing keeps the JVM alive after the completion); (3) the writer's end is
 * {@code WriterEnd} (harness) instead of {@code OutClose}.
 *
 * <p><b>Byte-level write.</b> {@code writeLine} (SMT 312-316) calls {@code out.write(bytes)} once with the whole
 * encoded line ({@code McpStdio.encodeLine}, McpStdio.java:76-81: the JSON without raw CR/LF, plus one newline), then
 * {@code out.flush()}. With {@code out = System.out} (SMT 87; a PrintStream over a BufferedOutputStream over a
 * FileOutputStream, JDK) the line's bytes reach the fd in one FileOutputStream write after at most one buffer flush
 * (the buffer is empty after each line's flush), a blocking write(2) on the pipe: it copies bytes as the pipe has
 * room and returns only when all are in, and Thread.interrupt does not stop it. If the process exits during that call,
 * the bytes already in the pipe stay readable and the rest is lost. {@code PutHead} = the bytes up to a pipe-capacity
 * boundary, {@code PutTail} = the rest; the time between them (the peer has not yet drained the pipe) is the
 * nondeterministic delay of the model, as in the mcp-cancel frame cell (daavar benchmarks/mcp-cancel/README.md
 * "Byte-level frame cell", Assumptions). Lines that fit the pipe's free space are a special case (head and tail
 * back to back), not separately modelled.
 *
 * <p>The mp port of java-sdk's stdio server transport, modern stack, at modelcontextprotocol/java-sdk
 * {@code 779893c0706b01ad565e8768b4a1dbe4367eb058} (the pin of Daavar's mcp-cancel Java cells), read with
 * {@code git show 779893c0:<path>} from a clone (checked out at
 * 69e6cd1e, a child of the pin; nothing read from the working tree). Abbreviations: SMT =
 * {@code mcp-core/src/main/java/io/modelcontextprotocol/modern/server/transport/StdioMcpTransport.java}, DAN =
 * {@code .../modern/server/DefaultAsyncNotifier.java}. Reactor: the pin's reactor-bom 2026.0.0-RC1 (pom.xml:365-367)
 * is not available offline; the scheduler behaviour used below was read from reactor-core 3.7.19 bytecode
 * ({@code ExecutorServiceWorker.dispose} = {@code disposables.dispose()}, which cancels each task's future and does
 * not wait for a running task; {@code WorkerTask.call} runs the task with no cancellation check before it) and is
 * marked [R] where used.
 *
 * <p>Processes (one per thread or shared object of the SDK; shared objects are processes that apply each operation
 * atomically, as the SDK's ConcurrentHashMap, AtomicBoolean and Reactor composite do):
 * <ul>
 *   <li>{@code reader}: the {@code mcp-stdio-reader} thread, {@link #reader} (SMT 70, 124, 157-185, 187-248).</li>
 *   <li>{@code state}: the transport's shared objects, {@link #state}: {@code closing} (SMT 84), the in-flight entry of
 *       request 1 with its subscription's disposed flag (SMT 78, 236, 324), and the writer worker's task set and
 *       queue (SMT 72-76; [R]).</li>
 *   <li>{@code sub}: the transport's subscriber callback, run on the tool's thread, {@link #sub} (SMT 269-276,
 *       294-310).</li>
 *   <li>{@code writer}: the {@code mcp-stdio-writer} thread, {@link #writer} (SMT 72, 296-304, 312-322).</li>
 *   <li>{@code host}: the caller of {@code closeGracefully()}, {@link #host} (SMT 138-155).</li>
 *   <li>{@code cleaner}: the boundedElastic thread that runs the close's cleanup, {@link #cleaner} (SMT 141-151).</li>
 * </ul>
 *
 * <p>Environment (restrictions of the cell): stdin is {@code System.in} (a read blocked on it is not interrupted, SMT
 * 68-69), stdout is {@code System.out}: every write succeeds and an interrupt of the writer thread does not stop it
 * (SMT 314-320 catch failures; a FileOutputStream write ignores interrupts). AT-01: the host exits once the
 * completion Mono completes (see the top of this comment), not before (no {@code System.exit} elsewhere).
 *
 * <p>Abstractions, each removing SDK behaviours only (so a violation of the port is not an artefact of them):
 * <ul>
 *   <li>No client cancellation in this cell: the request's {@code cancelled} flag stays false (only handleCancel sets
 *       it, SMT 227; the close does not, SMT 142), so the writer task's check (SMT 299) always passes and is not a
 *       step.</li>
 *   <li>A disposed subscription delivers nothing: the check ({@code Deliver}) is atomic with the dispose. In Reactor the
 *       cancelled state is read by each operator before it signals, so an item already past that read can still
 *       reach the callback after the dispose; this window is not modelled.</li>
 *   <li>The tool emits from its own thread, one item at a time, and each emission returns after the subscriber chain
 *       ran (the request's sink is a unicast buffered sink merged with the terminal result, McpServer.java:228-237;
 *       DAN 59 emits into it; for this sequential tool the merge drains on the emitting thread).</li>
 *   <li>The tool, the parse ({@code handleLine}, SMT 187-217) and the request manager ({@code McpRequestManager.handle})
 *       succeed; no error responses (SMT 250-266).</li>
 *   <li>The reader's dispose (SMT 144) is not a step: under the stdin restriction above it does not interrupt the read;
 *       the read loop ends on EOF or on its closing check (SMT 161).</li>
 *   <li>AT-01: the stdout write is two steps ({@code out.write} + {@code flush}, SMT 314-315, see "Byte-level
 *       write"), applied at the stdout endpoint.</li>
 *   <li>Compound steps of {@code state}: {@code DisposeAll} = SMT 142 and 143 (with one entry, a put or a
 *       response's remove between them gives the same outcome as one before or after both: the reader's closing check,
 *       SMT 245, removes a late entry, and a delivery after 142 is refused either way); {@code DisposeWriter} = SMT
 *       145 and 146 (after 145 every schedule is rejected and no queued task remains, so the executor's shutdown at
 *       146 changes nothing for the writes except ending the thread, which the port does when it next asks for a
 *       task). A task's queueing ({@code Schedule}) and its start ({@code Next} answered by {@code Task}) are separate
 *       steps: the worker's dispose can cancel a queued task until it starts.</li>
 * </ul>
 *
 * <p>[R] after its start, a task is not stopped by the worker's dispose: {@code WorkerTask.dispose} may interrupt the
 * running thread (cancel(true) on its future) but does not wait, and under the stdout restriction the interrupt does
 * not stop the write.
 *
 * <p>{@code fixed} = our proposed fix (not upstream): the cleanup schedules a barrier task on the writer and waits for
 * it to run before disposing the writer and completing (the worker runs one task at a time in FIFO order, SMT 74-76,
 * so every task that started before has finished), and a writer task drops its line once {@code closing} is set
 * (checked when written, as the cancelled flag at SMT 297-302). The barrier's completion is handed back to
 * boundedElastic ({@code publishOn}), so the dispose and the completion run on the cleanup's side, not inside the
 * writer's barrier task (the port's {@code cleaner} does them after {@code BarrierDone}, while the writer thread asks
 * for its next task). As Java against the pin:
 * <pre>
 *   public Mono&lt;Void&gt; closeGracefully() {
 *       return Mono.defer(() -&gt; {
 *           if (this.closing.compareAndSet(false, true)) {
 *               Mono.fromRunnable(() -&gt; {
 *                   this.inFlight.values().forEach(entry -&gt; entry.subscription().dispose());
 *                   this.inFlight.clear();
 *                   this.readerScheduler.dispose();
 *               })
 *                   .then(Mono.&lt;Void&gt;create(s -&gt; {          // barrier: after the task the writer is running
 *                       try { this.writer.schedule(s::success); }
 *                       catch (RejectedExecutionException e) { s.success(); }
 *                   }).publishOn(Schedulers.boundedElastic()))   // continue off the writer thread
 *                   .then(Mono.fromRunnable(() -&gt; { this.writer.dispose(); this.writerScheduler.dispose(); }))
 *                   .onErrorComplete()
 *                   .doFinally(ignored -&gt; this.completion.tryEmitEmpty())
 *                   .subscribeOn(Schedulers.boundedElastic())
 *                   .subscribe();
 *           }
 *           return this.completion.asMono();
 *       });
 *   }
 *   // emit's task, SMT 299:
 *   if (this.closing.get() || (request != null &amp;&amp; request.cancelled().get())) { return; }
 * </pre>
 * That unbounded form is rejected upstream-side: the close waits forever behind a write to a client that stopped
 * reading stdout, which the SDK's test {@code closeCompletesWhenTheClientStopsReadingStdout} forbids. It stays as
 * {@code portfix}.
 *
 * <p>{@code portfixb} = the bounded fix, copied from P3 AT-05's {@code portfixb} (reviewed there;
 * patch native/fix-close-waits-for-writer-bounded.patch md5 2addfaea...): the barrier Mono
 * gets {@code .timeout(CLOSE_WRITER_DRAIN_TIMEOUT, Mono.empty())} (500 ms) before its {@code publishOn}. Untimed: the
 * {@code timer} process may send {@code Timeout} at any point after the wait starts, so the port contains every
 * ordering of the race between the timer and the barrier, including a write that takes longer than the bound (a peer
 * that does not drain in time). Under the assumption that the peer drains within the bound the timer never wins
 * against a running write, and {@code portfixb} reduces to {@code portfix}. AT-05's comment on the bookkeeping:
 * the writer reports the barrier to {@code state} ({@code BarrierRan}), which forwards {@code BarrierDone} only while
 * the cleaner still waits; a cleaner that took {@code Timeout} first abandons the wait atomically
 * ({@code BarrierAbandon}) and consumes a {@code BarrierDone} already forwarded; a late {@code Timeout} is consumed.
 */
final class PortJava {

    private PortJava() {}

    private static final CommunicationModel M = CommunicationModel.P2P;

    /** Askers of {@code state} (the {@code from} of ReadClosing, CasClosing, StateEnd). */
    static final int READER = 0;
    static final int HOST = 1;
    static final int WRITER = 2;
    static final int SUB = 3;
    static final int CLEANER = 4;

    private static boolean askBool(Tid state, MpMessage q) {
        Channel.send(M, state, q);
        return Channel.recv(M, Bool.class).v();
    }

    private static void askOk(Tid state, MpMessage q) {
        Channel.send(M, state, q);
        Channel.recv(M, Ok.class);
    }

    /**
     * The reader thread (SMT 157-185). Each received stdin line is one read (BufferedReader on stdin, SMT 158-161).
     * <ul>
     *   <li>EOF: {@code readLine} returns null, the loop ends (SMT 161).</li>
     *   <li>A line: the loop checks {@code closing} after the read (SMT 160-161); if set, the line is dropped and the
     *       loop ends. Otherwise {@code handleLine} (SMT 168, 187-217) parses it; a request goes to {@code dispatch}
     *       (SMT 213-214, 232-277): {@code putIfAbsent} (236-237), the closing check (245-248: remove and return),
     *       then the subscription (253-276): the handler is subscribed on boundedElastic (256), so the tool starts on
     *       its own thread ({@code Work}).</li>
     *   <li>finally (SMT 182-184): {@code closeGracefully().subscribe()}: the CAS (SMT 140) runs on this thread; if
     *       it set {@code closing}, the cleanup is subscribed on boundedElastic (SMT 150-151: {@code Cleanup}).</li>
     * </ul>
     * Harness: the tool gets {@code NoWork} when request 1 is not handled.
     */
    static void reader(Tid state, Tid tool, Tid cleaner) {
        boolean dispatched = false;
        while (true) {
            MpMessage m = Channel.recv(M, x -> x instanceof Call || x instanceof Eof);
            if (m instanceof Eof) {
                break;
            }
            Call c = (Call) m;
            if (askBool(state, new ReadClosing(READER))) {                    // SMT 161
                break;
            }
            dispatched = true;
            askOk(state, new PutIfAbsent(c.req()));                           // SMT 236-237
            if (askBool(state, new ReadClosing(READER))) {                    // SMT 245
                askOk(state, new Remove(c.req()));                            // SMT 246
                Channel.send(M, tool, new NoWork());                          // SMT 247: not handled
                continue;
            }
            Channel.send(M, tool, new Work(c.req()));                         // SMT 253-256, 267-276
        }
        if (!dispatched) {
            Channel.send(M, tool, new NoWork());
        }
        if (askBool(state, new CasClosing(READER))) {                         // SMT 183, 140
            Channel.send(M, cleaner, new Cleanup());                          // SMT 141-151
        }
        Channel.send(M, state, new StateEnd(READER));
    }

    /**
     * The transport's subscriber callback, on the tool's thread (an emission into the request's sink, DAN 59, runs the
     * subscriber chain synchronously): {@code Deliver} is the chain's delivery to the lambda of SMT 269, with the
     * response's {@code inFlight.remove} (272-274); then {@code emit} (275, 294-310): {@code writer.schedule} queues
     * the write task, or throws {@code RejectedExecutionException} after the writer's dispose and the line is dropped
     * (306-309). Then the emission returns to the tool.
     */
    static void sub(Tid state, Tid tool) {
        while (true) {
            MpMessage m = Channel.recv(M, x -> x instanceof Emit || x instanceof ToolEnd);
            if (m instanceof ToolEnd) {
                break;
            }
            Emit e = (Emit) m;
            if (askBool(state, new Deliver(e.req(), e.item()))) {             // SMT 269-274
                askBool(state, new Schedule(e.req(), e.item()));              // SMT 296 / 306-309
            }
            Channel.send(M, tool, new EmitDone());
        }
        Channel.send(M, state, new StateEnd(SUB));
    }

    /**
     * The writer thread ({@code newSingle("mcp-stdio-writer")}, SMT 72; worker SMT 76). It takes the next task from
     * the worker ({@code Next}, answered by {@code Task}: the task starts; {@code Wake}: one was queued while it
     * waited, ask again; a started task is not stopped by the worker's dispose [R]); the task
     * (SMT 296-304) checks the request's cancelled flag (always false here) and writes its line ({@code writeLine},
     * SMT 303, 312-322: {@code PutHead}, {@code PutTail}, each answered {@code Written}). The executor's shutdown (SMT 146) ends the thread after
     * its current task ({@code Stop}); then {@code WriterEnd} (harness). Fixed form: a task first reads
     * {@code closing} and drops its line if set; the barrier task answers the cleaner.
     */
    static void writer(Tid state, Tid out, Tid cleaner, boolean fixed, boolean bounded) {
        while (true) {
            Channel.send(M, state, new Next());
            MpMessage m = Channel.recv(M, x -> x instanceof Task || x instanceof Stop || x instanceof Wake);
            if (m instanceof Stop) {
                break;
            }
            if (m instanceof Wake) {
                continue;                                                     // ask again: queued, not started
            }
            Task t = (Task) m;
            if (t.barrier()) {
                Channel.send(M, bounded ? state : cleaner, bounded ? new BarrierRan() : new BarrierDone());
                continue;
            }
            if (fixed && askBool(state, new ReadClosing(WRITER))) {
                continue;                                                     // fix: dropped once closing
            }
            Channel.send(M, out, new PutHead(t.req(), t.item()));             // SMT 314: write(2) starts
            Channel.recv(M, Written.class);
            Channel.send(M, out, new PutTail(t.req(), t.item()));             // SMT 314-315: the rest; returns
            Channel.recv(M, Written.class);
        }
        Channel.send(M, out, new WriterEnd());
        Channel.send(M, state, new StateEnd(WRITER));
    }

    /**
     * The host: the server application. If the client's adversary makes it call {@code closeGracefully()}, the
     * {@code Mono.defer} body runs on this thread: the CAS (SMT 140); if it set {@code closing}, the cleanup is
     * subscribed on boundedElastic (SMT 141-151). Its main thread blocks on {@code start()} (docs/server-modern.md:249;
     * SMT 113-130: the completion Mono), which the cleaner completes ({@code Completed}, SMT 149); then main returns
     * and the JVM exits ({@code Exit}; every transport thread is a daemon, SMT 68-72). The close caller and main are
     * one process here: the close call does not wait for the completion.
     */
    static void host(Tid state, Tid cleaner, Tid out) {
        MpMessage m = Channel.recv(M, x -> x instanceof Close || x instanceof HostEnd);
        if (m instanceof Close && askBool(state, new CasClosing(HOST))) {    // SMT 140
            Channel.send(M, cleaner, new Cleanup());                          // SMT 141-151
        }
        Channel.send(M, state, new StateEnd(HOST));
        Channel.recv(M, Completed.class);                                     // start().block() returns
        Channel.send(M, out, new Exit());                                     // main returns: JVM exit
    }

    /**
     * The cleanup on boundedElastic (SMT 141-151): dispose every in-flight subscription and clear the map (142-143);
     * dispose the reader (144, no step, see the class comment); dispose the writer worker and its scheduler (145-146:
     * queued tasks are cancelled, later schedules rejected, a running task is not waited for [R]); then
     * {@code doFinally}: {@code completion.tryEmitEmpty()} (149): {@code Completed} to the host. Fixed form:
     * between 144 and 145, a barrier task on the writer, awaited.
     */
    static void cleaner(Tid state, Tid host, boolean fixed, Tid timer) {
        Channel.recv(M, Cleanup.class);
        askOk(state, new DisposeAll());                                       // SMT 142-143
        if (fixed && timer == null) {
            Channel.send(M, state, new ScheduleBarrier());
            Channel.recv(M, BarrierDone.class);
        } else if (fixed) {                                                   // bounded: barrier or timeout
            Channel.send(M, state, new ScheduleBarrier());
            Channel.send(M, timer, new StartTimer());
            MpMessage w = Channel.recv(M, x -> x instanceof BarrierDone || x instanceof Timeout);
            if (w instanceof Timeout) {
                if (askBool(state, new BarrierAbandon())) {
                    Channel.recv(M, BarrierDone.class);                       // forwarded before the abandon
                }
            } else {
                Channel.recv(M, Timeout.class);                               // the late timer, ignored
            }
        }
        askOk(state, new DisposeWriter());                                    // SMT 145-146
        Channel.send(M, host, new Completed());                               // SMT 149, 153
        Channel.send(M, state, new StateEnd(CLEANER));
    }

    /** Bounded fixed form: Reactor's timeout timer (Schedulers.parallel()); untimed, so it may fire at any point. */
    static void timer(Tid cleaner) {
        Channel.recv(M, StartTimer.class);
        Channel.send(M, cleaner, new Timeout());
    }

    /**
     * The shared objects. Each request is applied atomically and answered to its asker. It ends after a
     * {@code StateEnd} from each of reader, sub, writer, host, cleaner.
     */
    static void state(Tid reader, Tid sub, Tid writer, Tid host, Tid cleaner) {
        boolean closing = false;          // SMT 84
        boolean entryPresent = false;     // inFlight holds request 1's entry (SMT 78)
        boolean entryDisposed = false;    // its Disposable.Swap is disposed (SMT 324, 142; C7)
        boolean workerDisposed = false;   // the writer worker's task set is disposed (SMT 145) [R]
        boolean writerWaiting = false;    // the writer thread waits for a task
        boolean barrierWaiting = false;   // bounded fix: the cleaner still waits for the barrier
        Deque<Task> queue = new ArrayDeque<>();
        int ends = 0;
        while (ends < 5) {
            MpMessage m = Channel.recv(M);
            if (m instanceof PutIfAbsent) {
                entryPresent = true;
                Channel.send(M, reader, new Ok());
            } else if (m instanceof Remove) {
                entryPresent = false;
                Channel.send(M, reader, new Ok());
            } else if (m instanceof ReadClosing r) {
                Channel.send(M, r.from() == READER ? reader : writer, new Bool(closing));
            } else if (m instanceof CasClosing c) {
                boolean set = !closing;
                closing = true;
                Channel.send(M, c.from() == READER ? reader : host, new Bool(set));
            } else if (m instanceof Deliver d) {
                boolean delivered = !entryDisposed;
                if (delivered && d.item() == Item.RESULT) {
                    entryPresent = false;                                     // SMT 272-274
                }
                Channel.send(M, sub, new Bool(delivered));
            } else if (m instanceof Schedule s) {
                if (!workerDisposed) {
                    queue.add(new Task(s.req(), s.item(), false));
                }
                Channel.send(M, sub, new Bool(!workerDisposed));
            } else if (m instanceof ScheduleBarrier) {
                queue.add(new Task(0, Item.RESULT, true));
                barrierWaiting = true;
            } else if (m instanceof BarrierRan) {
                if (barrierWaiting) {
                    Channel.send(M, cleaner, new BarrierDone());
                }
                barrierWaiting = false;
            } else if (m instanceof BarrierAbandon) {
                boolean forwarded = !barrierWaiting;
                barrierWaiting = false;
                Channel.send(M, cleaner, new Bool(forwarded));
            } else if (m instanceof Next) {
                writerWaiting = true;
            } else if (m instanceof DisposeAll) {
                if (entryPresent) {
                    entryDisposed = true;                                     // SMT 142
                }
                entryPresent = false;                                         // SMT 143
                Channel.send(M, cleaner, new Ok());
            } else if (m instanceof DisposeWriter) {
                workerDisposed = true;                                        // SMT 145-146 [R]
                queue.clear();
                Channel.send(M, cleaner, new Ok());
            } else if (m instanceof StateEnd) {
                ends++;
            } else {
                throw new IllegalStateException("state: unexpected " + m);
            }
            if (m instanceof Next) {
                if (!queue.isEmpty()) {
                    Channel.send(M, writer, queue.poll());                    // the task starts
                    writerWaiting = false;
                } else if (workerDisposed) {
                    Channel.send(M, writer, new Stop());
                    writerWaiting = false;
                }
            } else if (writerWaiting && (!queue.isEmpty() || workerDisposed)) {
                Channel.send(M, writer, new Wake());                          // the thread wakes; it takes the
                writerWaiting = false;                                        // task in a later step
            }
        }
    }
}
