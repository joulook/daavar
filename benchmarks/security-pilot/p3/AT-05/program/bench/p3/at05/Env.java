package bench.p3.at05;

import bench.p3.at05.Msgs.Emit;
import bench.p3.at05.Msgs.EmitDone;
import bench.p3.at05.Msgs.Empty;
import bench.p3.at05.Msgs.End;
import bench.p3.at05.Msgs.Item;
import bench.p3.at05.Msgs.Line;
import bench.p3.at05.Msgs.NoWork;
import bench.p3.at05.Msgs.OutClose;
import bench.p3.at05.Msgs.Pull;
import bench.p3.at05.Msgs.PullWait;
import bench.p3.at05.Msgs.Put;
import bench.p3.at05.Msgs.Release;
import bench.p3.at05.Msgs.ToolEnd;
import bench.p3.at05.Msgs.Work;
import bench.p3.at05.Msgs.Written;
import org.mpi_sws.jmc.api.mp.Channel;
import org.mpi_sws.jmc.mp.events.CommunicationModel;
import org.mpi_sws.jmc.mp.events.MpMessage;
import org.mpi_sws.jmc.mp.events.Tid;

import java.util.ArrayDeque;
import java.util.Deque;

/** The environment processes shared by the specification program and the ports: the tool and the stdout endpoint. */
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
     * The stdout endpoint (environment, hidden, identical in all programs): the pipe the client reads. Shape of row 2's
     * {@code stream} (client.rs), unbounded. {@code Put}: the write is applied here: the line is in the pipe from
     * this step on; the note {@code NWrite} is made in this step (the adversary API's soundness rule), then the
     * writer gets {@code Written} (its {@code out.write; out.flush} returned). {@code OutClose}: no more writes;
     * the client gets {@code End} after the buffered lines. {@code Pull}: one line, {@code Empty}, or {@code End};
     * {@code PullWait}: one line or {@code End}, waiting. It ends once it has sent {@code End}.
     *
     * @param client the reader of stdout
     * @param writer the one process that writes (spec: server; port: the writer thread)
     * @param n the notifier (id {@link Notes#OUT})
     */
    static void out(Tid client, Tid writer, Notes.Notifier n) {
        Deque<Line> buf = new ArrayDeque<>();
        boolean closed = false;
        boolean waiting = false;
        while (true) {
            if (waiting) {
                if (!buf.isEmpty()) {
                    Channel.send(M, client, buf.poll());
                    waiting = false;
                } else if (closed) {
                    Channel.send(M, client, new End());
                    break;
                }
            }
            MpMessage m = Channel.recv(M, x -> x instanceof Put || x instanceof OutClose || x instanceof Pull
                    || x instanceof PullWait);
            if (m instanceof Put p) {
                n.write(p.req(), p.item());
                buf.add(new Line(p.req(), p.item()));
                Channel.send(M, writer, new Written());
            } else if (m instanceof OutClose) {
                closed = true;
            } else if (m instanceof Pull) {
                if (!buf.isEmpty()) {
                    Channel.send(M, client, buf.poll());
                } else if (closed) {
                    Channel.send(M, client, new End());
                    break;
                } else {
                    Channel.send(M, client, new Empty());
                }
            } else {
                waiting = true;
            }
        }
        n.fin();
    }
}
