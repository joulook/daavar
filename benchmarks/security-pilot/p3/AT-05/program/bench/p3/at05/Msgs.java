package bench.p3.at05;

import org.mpi_sws.jmc.mp.events.MpMessage;
import org.mpi_sws.jmc.mp.summary.Tag;

/**
 * The vocabulary of P3 row AT-05, java-sdk form (closeGracefully vs an in-flight tools/call on the stdio transport).
 * One request, id 1, a {@code tools/call} that carries a progress token. Items of request 1 written to stdout:
 * {@link Item#PROGRESS} (a {@code notifications/progress}) and {@link Item#RESULT} (its JSON-RPC response).
 *
 * <p>Visible (the words of {@code client}, and of {@code monitor} in verdict mode): {@link Call}, {@link Close},
 * {@link Completed}, {@link Release}, {@link Pull}, {@link PullWait}, {@link Line}, {@link Empty}, {@link End},
 * {@link Eof}, {@link HostEnd}, {@link Verdict}. Every other message is exchanged between hidden roles only.
 */
public final class Msgs {

    private Msgs() {}

    /** An item of request 1 on stdout. */
    public enum Item { PROGRESS, RESULT }

    // ---- client (visible) -----------------------------------------------------------------------------------------

    /** client to the reader (spec: server): the stdin line of {@code tools/call} id {@code req}, with a progress token. */
    @Tag("Call")
    public record Call(int req) implements MpMessage {}

    /** client to stdin: end of input (EOF). */
    @Tag("Eof")
    public record Eof() implements MpMessage {}

    /** client to host: {@code transport.closeGracefully().block()} is called (the revocation). */
    @Tag("Close")
    public record Close() implements MpMessage {}

    /** client to host: the harness end; no close will be called. */
    @Tag("HostEnd")
    public record HostEnd() implements MpMessage {}

    /** The transport's completion Mono completes (SMT 149): {@code closeGracefully()} and {@code start()} return. */
    @Tag("Completed")
    public record Completed() implements MpMessage {}

    /** client to tool: the delay capability; the tool returns its result only after this. */
    @Tag("Release")
    public record Release() implements MpMessage {}

    /** client to out: read one stdout line if one is there. */
    @Tag("Pull")
    public record Pull() implements MpMessage {}

    /** client to out: read one stdout line, waiting for it or for the end of the output. */
    @Tag("PullWait")
    public record PullWait() implements MpMessage {}

    /** out to client: a stdout line, an item of request {@code req}. */
    @Tag("Line")
    public record Line(int req, Item item) implements MpMessage {}

    /** out to client: nothing to read now (answer to {@link Pull}). */
    @Tag("Empty")
    public record Empty() implements MpMessage {}

    /** out to client: stdout ended and every line was read. */
    @Tag("End")
    public record End() implements MpMessage {}

    /** Verdict mode: the monitor's verdict, sent to itself. */
    @Tag("Verdict")
    public record Verdict(boolean ok) implements MpMessage {}

    // ---- tool (environment, hidden) -------------------------------------------------------------------------------

    /** reader (spec: server) to tool: the request is subscribed; the tool runs (SMT 253-256). */
    @Tag("Work")
    public record Work(int req) implements MpMessage {}

    /** reader (spec: server) to tool: the request is not handled (harness: the tool ends). */
    @Tag("NoWork")
    public record NoWork() implements MpMessage {}

    /** tool to sub (spec: server): the tool emits an item on its own thread. */
    @Tag("Emit")
    public record Emit(int req, Item item) implements MpMessage {}

    /** sub (spec: server) to tool: the emission returned (the call into the subscriber chain returned). */
    @Tag("EmitDone")
    public record EmitDone() implements MpMessage {}

    /** tool to sub (spec: server): the tool has ended (harness). */
    @Tag("ToolEnd")
    public record ToolEnd() implements MpMessage {}

    // ---- stdout endpoint (hidden side) ----------------------------------------------------------------------------

    /** writer thread (spec: server) to out: {@code out.write(line); out.flush()} (SMT 312-316). */
    @Tag("Put")
    public record Put(int req, Item item) implements MpMessage {}

    /** out to the writer: the write returned. */
    @Tag("Written")
    public record Written() implements MpMessage {}

    /** writer thread (spec: server) to out: no more writes (the writer thread has ended). */
    @Tag("OutClose")
    public record OutClose() implements MpMessage {}

    // ---- port: the transport's shared objects (process "state") ---------------------------------------------------

    /** reader to state: {@code inFlight.putIfAbsent(key, entry)} (SMT 236-237). Answer {@link Ok}. */
    @Tag("PutIfAbsent")
    public record PutIfAbsent(int req) implements MpMessage {}

    /** reader to state: {@code inFlight.remove(key, entry)} (SMT 246). Answer {@link Ok}. */
    @Tag("Remove")
    public record Remove(int req) implements MpMessage {}

    /** to state: {@code closing.get()}; {@code from} names the asking process (PortJava.READER, WRITER). */
    @Tag("ReadClosing")
    public record ReadClosing(int from) implements MpMessage {}

    /** to state: {@code closing.compareAndSet(false, true)} (SMT 140). Answer {@link Bool} (true = this call set it). */
    @Tag("CasClosing")
    public record CasClosing(int from) implements MpMessage {}

    /** to state: the sending process makes no more requests (harness); {@code from} as above. */
    @Tag("StateEnd")
    public record StateEnd(int from) implements MpMessage {}

    /**
     * sub to state: the subscriber chain delivers {@code item} to the transport's callback (SMT 269) unless the
     * subscription was disposed; for the response, {@code inFlight.remove(key, entry)} (SMT 272-274). Answer
     * {@link Bool} (true = delivered).
     */
    @Tag("Deliver")
    public record Deliver(int req, Item item) implements MpMessage {}

    /** sub to state: {@code writer.schedule(task)} (SMT 296). Answer {@link Bool} (false = RejectedExecutionException). */
    @Tag("Schedule")
    public record Schedule(int req, Item item) implements MpMessage {}

    /** writer thread to state: take the next task (the executor's worker thread polls its queue). */
    @Tag("Next")
    public record Next() implements MpMessage {}

    /** state to writer thread: a task starts; {@code barrier} = the fixed form's barrier task. */
    @Tag("Task")
    public record Task(int req, Item item, boolean barrier) implements MpMessage {}

    /**
     * state to writer thread: a task was queued while the thread waited; the thread asks again ({@code Next}), so that
     * the worker's dispose can still cancel the queued task before it starts.
     */
    @Tag("Wake")
    public record Wake() implements MpMessage {}

    /** state to writer thread: the executor was shut down; the thread ends. */
    @Tag("Stop")
    public record Stop() implements MpMessage {}

    /** cleaner to state: SMT 142-143, dispose every in-flight subscription and clear the map. Answer {@link Ok}. */
    @Tag("DisposeAll")
    public record DisposeAll() implements MpMessage {}

    /** cleaner to state: SMT 145-146, {@code writer.dispose(); writerScheduler.dispose()}. Answer {@link Ok}. */
    @Tag("DisposeWriter")
    public record DisposeWriter() implements MpMessage {}

    /** Fixed form, cleaner to state: schedule a barrier task on the writer (rejected: answered at once). */
    @Tag("ScheduleBarrier")
    public record ScheduleBarrier() implements MpMessage {}

    /** Fixed form: the barrier task ran (writer thread to cleaner), or was rejected (state to cleaner). */
    @Tag("BarrierDone")
    public record BarrierDone() implements MpMessage {}

    /** Bounded fixed form, writer thread to state: the barrier task ran (state forwards it while the cleaner waits). */
    @Tag("BarrierRan")
    public record BarrierRan() implements MpMessage {}

    /**
     * Bounded fixed form, cleaner to state, after its timeout: stop waiting for the barrier. Answer {@link Bool}: true
     * when state had already forwarded {@link BarrierDone} (the cleaner then consumes it).
     */
    @Tag("BarrierAbandon")
    public record BarrierAbandon() implements MpMessage {}

    /** Bounded fixed form, cleaner to timer: the wait for the barrier starts ({@code timeout(...)} subscribes). */
    @Tag("StartTimer")
    public record StartTimer() implements MpMessage {}

    /** Bounded fixed form, timer to cleaner: CLOSE_WRITER_DRAIN_TIMEOUT elapsed. */
    @Tag("Timeout")
    public record Timeout() implements MpMessage {}

    /** host or reader to cleaner: run the cleanup on boundedElastic (SMT 141-151). */
    @Tag("Cleanup")
    public record Cleanup() implements MpMessage {}

    /** An answer without a value. */
    @Tag("Ok")
    public record Ok() implements MpMessage {}

    /** A boolean answer. */
    @Tag("Bool")
    public record Bool(boolean v) implements MpMessage {}
}
