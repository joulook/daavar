package bench.p3.at05;

import bench.p3.at05.Msgs.Call;
import bench.p3.at05.Msgs.Close;
import bench.p3.at05.Msgs.Completed;
import bench.p3.at05.Msgs.Emit;
import bench.p3.at05.Msgs.EmitDone;
import bench.p3.at05.Msgs.Eof;
import bench.p3.at05.Msgs.HostEnd;
import bench.p3.at05.Msgs.NoWork;
import bench.p3.at05.Msgs.OutClose;
import bench.p3.at05.Msgs.Put;
import bench.p3.at05.Msgs.ToolEnd;
import bench.p3.at05.Msgs.Work;
import bench.p3.at05.Msgs.Written;
import org.mpi_sws.jmc.api.mp.Channel;
import org.mpi_sws.jmc.mp.events.CommunicationModel;
import org.mpi_sws.jmc.mp.events.MpMessage;
import org.mpi_sws.jmc.mp.events.Tid;

/**
 * The specification program of P3 row AT-05, java-sdk form: a stdio server, from the MCP specification at
 * modelcontextprotocol/modelcontextprotocol d4b31723 (revision 2026-07-28), as the catalogue row maps it, plus the
 * strengthening that is ours (shape of pilot row 2's {@code spec/spec.rs}).
 *
 * <p><b>Our strengthened contract, not a requirement of the pinned text.</b> The text has no clause on a server-side
 * close (catalogue AT-05: "no session-close revocation clause located"). The nearest clauses: stdio.mdx, Cancellation,
 * "MUST NOT send any further messages for it" (for a cancelled request; here no request is cancelled by the client);
 * cancellation.mdx, Behavior Requirements, SHOULD "Not send a response for the cancelled request". Our mapping
 * (catalogue AT-05, session-close form, applied to java-sdk's own contract): {@code closeGracefully} "Stop[s] reading and
 * cancel[s] all in-flight requests ... without sending their pending output" (its Javadoc, SMT 133-136 at java-sdk
 * 779893c0); once the close is acknowledged (the returned Mono completed), nothing more is written for those requests.
 *
 * <p>The server is one process; each received message is handled in one atomic step:
 * <ul>
 *   <li>{@code Call{r}} (a stdin line): while open, start the tool ({@code Work}); otherwise the line is dropped
 *       ({@code NoWork}, harness).</li>
 *   <li>{@code Emit{r, item}}: while open, write the item to stdout ({@code Put}, then wait for {@code Written});
 *       otherwise drop it. Either way the emission returns ({@code EmitDone}).</li>
 *   <li>{@code Close} (the host's closeGracefully) or {@code Eof} (stdin ended): if open, the close and its
 *       acknowledgement are one step: close, note Revoke, send {@code Completed}. Nothing is written after that
 *       step.</li>
 *   <li>The server ends once stdin ended and the tool ended: {@code OutClose} to stdout.</li>
 * </ul>
 */
final class SpecServer {

    private SpecServer() {}

    private static final CommunicationModel M = CommunicationModel.P2P;

    static void run(Tid client, Tid tool, Tid out, Notes.Notifier n) {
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
                    Channel.send(M, out, new Put(e.req(), e.item()));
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
                    n.revoke();
                    Channel.send(M, client, new Completed());
                }
            }
        }
        Channel.send(M, out, new OutClose());
        n.fin();
    }

    /** The host thread of the spec: relays the client's close call to the server. */
    static void host(Tid server) {
        MpMessage m = Channel.recv(M, x -> x instanceof Close || x instanceof HostEnd);
        if (m instanceof Close c) {
            Channel.send(M, server, c);
        }
    }
}
