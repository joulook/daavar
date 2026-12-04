package bench.p3.at01;

import bench.p3.at01.Msgs.Call;
import bench.p3.at01.Msgs.Close;
import bench.p3.at01.Msgs.Completed;
import bench.p3.at01.Msgs.Emit;
import bench.p3.at01.Msgs.EmitDone;
import bench.p3.at01.Msgs.Eof;
import bench.p3.at01.Msgs.HostEnd;
import bench.p3.at01.Msgs.NoWork;
import bench.p3.at01.Msgs.Exit;
import bench.p3.at01.Msgs.PutLine;
import bench.p3.at01.Msgs.ToolEnd;
import bench.p3.at01.Msgs.Work;
import bench.p3.at01.Msgs.Written;
import bench.p3.at01.Msgs.WriterEnd;
import org.mpi_sws.jmc.api.mp.Channel;
import org.mpi_sws.jmc.mp.events.CommunicationModel;
import org.mpi_sws.jmc.mp.events.MpMessage;
import org.mpi_sws.jmc.mp.events.Tid;

/**
 * The specification program of P3 row AT-01, java-sdk form: a stdio server from the MCP specification at
 * modelcontextprotocol/modelcontextprotocol d4b31723 (revision 2026-07-28), basic/transports/stdio.mdx:13 ("Messages
 * are delimited by newlines") and :18-19 ("The server MUST NOT write anything to its stdout that is not a valid MCP
 * message"). Copied from P3 AT-05 (spec/bench/p3/at05/SpecServer.java) and changed: a line
 * is written whole in one step ({@code PutLine}: both chunks), the completion goes to the host, which then exits
 * ({@code Exit}); the writer's end is {@code WriterEnd} (harness).
 *
 * <p>What the specification fixes is the framing only: every line on stdout is whole or absent. The timing of the
 * writes against the close is as in AT-05's spec (nothing after the close step); the client of this cell reads only
 * after its EOF and does not observe the completion, so that timing is not visible in the words (see Client).
 *
 * <p>The server is one process; each received message is handled in one atomic step:
 * <ul>
 *   <li>{@code Call{r}} (a stdin line): while open, start the tool ({@code Work}); otherwise {@code NoWork}.</li>
 *   <li>{@code Emit{r, item}}: while open, write the whole line ({@code PutLine}, then wait for {@code Written});
 *       otherwise drop it. Either way the emission returns ({@code EmitDone}).</li>
 *   <li>{@code Close} (relayed by the host) or {@code Eof} (stdin ended): if open, close and send {@code Completed}
 *       to the host (one step).</li>
 *   <li>The server ends once stdin ended and the tool ended ({@code WriterEnd} to stdout, harness).</li>
 * </ul>
 * The host relays a close call and, once {@code Completed}, exits ({@code Exit}).
 */
final class SpecServer {

    private SpecServer() {}

    private static final CommunicationModel M = CommunicationModel.P2P;

    static void run(Tid host, Tid tool, Tid out) {
        boolean open = true;
        boolean eof = false;
        boolean toolEnded = false;
        while (!eof || !toolEnded) {
            MpMessage m = Channel.recv(M, x -> x instanceof Call || x instanceof Emit || x instanceof ToolEnd
                    || x instanceof Close || x instanceof Eof);
            if (m instanceof Call c) {
                Channel.send(M, tool, open ? new Work(c.req()) : new NoWork());
            } else if (m instanceof Emit e) {
                if (open) {
                    Channel.send(M, out, new PutLine(e.req(), e.item()));
                    Channel.recv(M, Written.class);
                }
                Channel.send(M, tool, new EmitDone());
            } else if (m instanceof ToolEnd) {
                toolEnded = true;
            } else {
                if (m instanceof Eof) {
                    eof = true;
                }
                if (open) {
                    open = false;
                    Channel.send(M, host, new Completed());
                }
            }
        }
        Channel.send(M, out, new WriterEnd());
    }

    /**
     * The host of the spec: relays the application's close call to the server; then, once the transport completed,
     * the JVM exits ({@code Exit} to stdout).
     */
    static void host(Tid server, Tid out) {
        MpMessage m = Channel.recv(M, x -> x instanceof Close || x instanceof HostEnd);
        if (m instanceof Close c) {
            Channel.send(M, server, c);
        }
        Channel.recv(M, Completed.class);
        Channel.send(M, out, new Exit());
    }
}
