package bench.p3.at01;

import bench.p3.at01.Msgs.Emit;
import bench.p3.at01.Msgs.EmitDone;
import bench.p3.at01.Msgs.End;
import bench.p3.at01.Msgs.Exit;
import bench.p3.at01.Msgs.Head;
import bench.p3.at01.Msgs.Item;
import bench.p3.at01.Msgs.NoWork;
import bench.p3.at01.Msgs.PullWait;
import bench.p3.at01.Msgs.PutHead;
import bench.p3.at01.Msgs.PutLine;
import bench.p3.at01.Msgs.PutTail;
import bench.p3.at01.Msgs.Tail;
import bench.p3.at01.Msgs.Release;
import bench.p3.at01.Msgs.ToolEnd;
import bench.p3.at01.Msgs.Work;
import bench.p3.at01.Msgs.WriterEnd;
import bench.p3.at01.Msgs.Written;
import org.mpi_sws.jmc.api.mp.Channel;
import org.mpi_sws.jmc.mp.events.CommunicationModel;
import org.mpi_sws.jmc.mp.events.MpMessage;
import org.mpi_sws.jmc.mp.events.Tid;

import java.util.ArrayDeque;
import java.util.Deque;

/**
 * The environment processes shared by the specification program and the ports: the tool and the stdout endpoint.
 * The tool is Copied unchanged from P3 AT-05 (program/bench/p3/at05/Env.java); the stdout
 * endpoint is rewritten for chunks.
 */
final class Env {

    private Env() {}

    private static final CommunicationModel M = CommunicationModel.P2P;

    /**
     * The tool of request 1 (environment, hidden, identical in all programs). On {@code Work} it emits {@code prog}
     * progress notifications ({@code McpAsyncNotifier.progress}, DefaultAsyncNotifier.java:37-49: the item is pushed
     * into the request's sink on the tool's own thread, :59, so each emission returns only after the subscriber chain
     * has run: {@code Emit}, then {@code EmitDone}); then it works until the client's {@code Release} and returns its
     * result (the response, emitted the same way). {@code Release} may come first. On {@code NoWork} (the request is
     * not handled) it ends. It always ends with {@code ToolEnd} (harness).
     *
     * @param sink where emissions go (spec: server; port: sub, the subscriber callback on the tool's thread)
     * @param prog the number of progress notifications
     */
    static void tool(Tid sink, int prog) {
        boolean worked = false;
        boolean released = false;
        while (true) {
            MpMessage m = Channel.recv(M, x -> x instanceof Work || x instanceof NoWork || x instanceof Release);
            if (m instanceof Work w) {
                for (int i = 0; i < prog; i++) {
                    Channel.send(M, sink, new Emit(w.req(), Item.PROGRESS));
                    Channel.recv(M, EmitDone.class);
                }
                worked = true;
            } else if (m instanceof NoWork) {
                break;
            } else {
                released = true;
            }
            if (worked && released) {
                Channel.send(M, sink, new Emit(1, Item.RESULT));
                Channel.recv(M, EmitDone.class);
                break;
            }
        }
        Channel.send(M, sink, new ToolEnd());
    }

    /**
     * The stdout endpoint (environment, hidden, identical in all programs): the pipe the client reads, as chunks.
     * Shape of the mcp-cancel frame cell's stdout (daavar benchmarks/mcp-cancel/README.md "Byte-level frame cell":
     * a line is {@code Head} then {@code Tail}; the pipe's capacity is modelled as the nondeterministic delay between a
     * line's two chunks). Unbounded queue of chunks.
     * <ul>
     *   <li>{@code PutLine} (spec): both chunks are appended in this one step; {@code PutHead} / {@code PutTail}
     *       (port): one chunk each. Each append is noted ({@code NChunk}) in its step, before the writer gets
     *       {@code Written}.</li>
     *   <li>{@code Exit} (the server JVM exits): stdout is closed; the chunks already in the pipe stay readable, any
     *       later put is discarded (the writing thread no longer exists; the model's writer still gets
     *       {@code Written} so that it does not block); the end is noted ({@code NEnd}).</li>
     *   <li>{@code PullWait}: the next chunk, or {@code End} once stdout is closed and empty (waiting otherwise).</li>
     * </ul>
     * It ends once it has sent {@code End} and the writer has ended ({@code WriterEnd}, harness: a put after the exit
     * is still answered, so the model's writer never blocks).
     *
     * @param client the reader of stdout
     * @param writer the one process that writes (spec: server; port: the writer thread)
     * @param n the notifier (id {@link Notes#OUT})
     */
    static void out(Tid client, Tid writer, Notes.Notifier n) {
        Deque<MpMessage> buf = new ArrayDeque<>();
        boolean exited = false;
        boolean waiting = false;
        boolean ended = false;
        boolean writerEnded = false;
        while (!ended || !writerEnded) {
            if (waiting) {
                if (!buf.isEmpty()) {
                    Channel.send(M, client, buf.poll());
                    waiting = false;
                } else if (exited) {
                    Channel.send(M, client, new End());
                    ended = true;
                    waiting = false;
                    continue;
                }
            }
            MpMessage m = Channel.recv(M, x -> x instanceof PutLine || x instanceof PutHead || x instanceof PutTail
                    || x instanceof Exit || x instanceof PullWait || x instanceof WriterEnd);
            if (m instanceof PutLine p) {
                if (!exited) {
                    n.chunk(true, p.req(), p.item());
                    n.chunk(false, p.req(), p.item());
                    buf.add(new Head(p.req(), p.item()));
                    buf.add(new Tail(p.req(), p.item()));
                }
                Channel.send(M, writer, new Written());
            } else if (m instanceof PutHead p) {
                if (!exited) {
                    n.chunk(true, p.req(), p.item());
                    buf.add(new Head(p.req(), p.item()));
                }
                Channel.send(M, writer, new Written());
            } else if (m instanceof PutTail p) {
                if (!exited) {
                    n.chunk(false, p.req(), p.item());
                    buf.add(new Tail(p.req(), p.item()));
                }
                Channel.send(M, writer, new Written());
            } else if (m instanceof WriterEnd) {
                writerEnded = true;
            } else if (m instanceof Exit) {
                exited = true;
                n.end();
            } else {
                waiting = true;
            }
        }
        n.fin();
    }
}
