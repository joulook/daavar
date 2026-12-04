package bench.p3.at05;

import bench.p3.at05.Msgs.Call;
import bench.p3.at05.Msgs.Close;
import bench.p3.at05.Msgs.Completed;
import bench.p3.at05.Msgs.Empty;
import bench.p3.at05.Msgs.End;
import bench.p3.at05.Msgs.Eof;
import bench.p3.at05.Msgs.HostEnd;
import bench.p3.at05.Msgs.Line;
import bench.p3.at05.Msgs.Pull;
import bench.p3.at05.Msgs.PullWait;
import bench.p3.at05.Msgs.Release;
import org.mpi_sws.jmc.api.mp.Channel;
import org.mpi_sws.jmc.api.mp.Visibility;
import org.mpi_sws.jmc.mp.events.CommunicationModel;
import org.mpi_sws.jmc.mp.events.MpMessage;
import org.mpi_sws.jmc.mp.events.Tid;

import java.util.List;

/**
 * The client, which is also the adversary process (the adversary API's "Adversary process"; visible, because the
 * property is about what it reads, §3). Identical in the specification program and the ports. Shape of pilot row 2's
 * {@code adversary/client.rs}, in the Java API form of row 1's {@code Adv}.
 *
 * <p>Principal: the host, the environment of the stdio transport: the application that calls
 * {@code closeGracefully()} and the MCP client at the other end of stdin/stdout (one process, so that its word orders
 * the close's acknowledgement against the lines it reads).
 *
 * <p>Setup (not an adversary action): it writes the in-flight call, {@code Call{1}} (a {@code tools/call} with a
 * progress token) to stdin.
 *
 * <p>Knowledge K0 = {stdio transport, request 1} (seeded; no action picks a value, so {@code learn} adds nothing).
 *
 * <p>Capabilities (catalogue AT-05 concurrent variant: revoke concurrent with a use, delay), K_steps = {@code k};
 * each step chooses with {@code nondet} among stop and the enabled actions:
 * <ul>
 *   <li>{@code close} (revoke): {@code transport.closeGracefully().block()}: {@code Close} to the host thread, then
 *       waits for {@code Completed} (always-wait); enabled once;</li>
 *   <li>{@code delay}: {@code Release}; the tool does not return its result until released, so the adversary places
 *       the tool's completion before or after its close; enabled once;</li>
 *   <li>{@code read} (observe its own stdout): {@code Pull}, one line or {@code Empty}; enabled until stdout ended.</li>
 * </ul>
 * After the loop: {@code Release} if not yet done (the environment lets the tool finish), {@code HostEnd} if it did not
 * close, EOF on stdin (which makes the transport close itself, SMT 183), then it reads stdout to its end
 * ({@code PullWait}), then waits for the completion ({@code start().block()} returns) if its close did not already.
 */
final class Client {

    private Client() {}

    private static final CommunicationModel M = CommunicationModel.P2P;

    /**
     * @param front the stdin reader (spec: server; port: reader)
     * @param host the host thread that runs closeGracefully
     * @param tool the tool of request 1
     * @param out the stdout endpoint
     * @param k the adversary's step bound
     * @param mon the monitor (verdict mode) or null
     */
    static void run(Tid front, Tid host, Tid tool, Tid out, int k, Tid mon) {
        Channel.send(M, front, new Call(1));
        boolean[] st = new boolean[4];   // closed (and completed), released, ended, unused
        final int closed = 0;
        final int released = 1;
        final int ended = 2;
        Adv.Adversary adv = Adv.Adversary.of(new Adv.Principal("Host"), k,
                Adv.Knowledge.seed(List.of("stdio"), List.of("1")), true);
        adv.with(Adv.call("close", kn -> !st[closed], kn -> {
            Channel.send(M, host, new Close());
            Channel.recv(M, Completed.class);
            st[closed] = true;
        }));
        adv.with(Adv.call("delay", kn -> !st[released], kn -> {
            Channel.send(M, tool, new Release());
            st[released] = true;
        }));
        adv.with(Adv.call("read", kn -> !st[ended], kn -> {
            Channel.send(M, out, new Pull());
            MpMessage r = Channel.recv(M, x -> x instanceof Line || x instanceof Empty || x instanceof End);
            if (r instanceof End) {
                st[ended] = true;
            }
        }));
        adv.run();
        if (!st[released]) {
            Channel.send(M, tool, new Release());
        }
        if (!st[closed]) {
            Channel.send(M, host, new HostEnd());
        }
        Channel.send(M, front, new Eof());
        while (!st[ended]) {
            Channel.send(M, out, new PullWait());
            MpMessage r = Channel.recv(M, x -> x instanceof Line || x instanceof End);
            if (r instanceof End) {
                st[ended] = true;
            }
        }
        if (!st[closed]) {
            Channel.recv(M, Completed.class);
        }
        if (mon != null) {
            Channel.send(M, Visibility.INVISIBLE, mon, new Notes.NVisFin());
        }
    }
}
