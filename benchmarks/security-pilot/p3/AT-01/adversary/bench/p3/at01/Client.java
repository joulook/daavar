package bench.p3.at01;

import bench.p3.at01.Msgs.Call;
import bench.p3.at01.Msgs.Close;
import bench.p3.at01.Msgs.End;
import bench.p3.at01.Msgs.Eof;
import bench.p3.at01.Msgs.Head;
import bench.p3.at01.Msgs.HostEnd;
import bench.p3.at01.Msgs.PullWait;
import bench.p3.at01.Msgs.Release;
import bench.p3.at01.Msgs.Tail;
import org.mpi_sws.jmc.api.mp.Channel;
import org.mpi_sws.jmc.api.mp.Visibility;
import org.mpi_sws.jmc.mp.events.CommunicationModel;
import org.mpi_sws.jmc.mp.events.MpMessage;
import org.mpi_sws.jmc.mp.events.Tid;

import java.util.List;

/**
 * The MCP client at the other end of the server's stdin/stdout, which is also the adversary process (the adversary
 * API's; visible, because the property is about what it reads). Identical in the specification program and the
 * ports. Copied from P3 AT-05 (adversary/bench/p3/at05/Client.java) and changed: no
 * {@code read} action and no {@code Completed} (the completion is inside the server process, it goes to the host);
 * stdout is read only after EOF, chunk by chunk with blocking reads, to its end (the shape of the mcp-cancel frame
 * cell's {@code frA} client, which "reads every chunk to Eof"), so a word records which chunks reached the client and
 * in which order, not when.
 *
 * <p>Principal: the environment of the server process: the MCP client that writes stdin and reads stdout, and the
 * server application's shutdown trigger ({@code close}: the application calls {@code closeGracefully()}, e.g. from a
 * signal handler; AgentThread's "a cancel arriving mid-write", catalogue AT-01, as the transport's close).
 *
 * <p>Setup (not an adversary action): {@code Call{1}} (a {@code tools/call} with a progress token) on stdin.
 *
 * <p>Knowledge K0 = {stdio transport, request 1} (seeded; no action picks a value).
 *
 * <p>Capabilities (catalogue AT-01: inject; delay/reorder), K_steps = {@code k}; each step chooses with
 * {@code nondet} among stop and the enabled actions:
 * <ul>
 *   <li>{@code close}: {@code Close} to the host (the application's {@code closeGracefully()}); enabled once; it does
 *       not wait;</li>
 *   <li>{@code delay}: {@code Release}; the tool returns its result only after this, so the adversary places the
 *       result's write before or after the close; enabled once.</li>
 * </ul>
 * After the loop: {@code Release} if not yet done, {@code HostEnd} if it did not close, EOF on stdin (the client's
 * shutdown, stdio.mdx:89-92; the transport closes itself, SMT 183), then it reads stdout to its end ({@code PullWait}
 * until {@code End}).
 */
final class Client {

    private Client() {}

    private static final CommunicationModel M = CommunicationModel.P2P;

    /**
     * @param front the stdin reader (spec: server; port: reader)
     * @param host the server application (close caller, main thread)
     * @param tool the tool of request 1
     * @param out the stdout endpoint
     * @param k the adversary's step bound
     * @param canClose the {@code close} capability is granted (ARGS option {@code nc} removes it)
     * @param canDelay the {@code delay} capability is granted (ARGS option {@code nd} removes it)
     * @param mon the monitor (verdict mode) or null
     */
    static void run(Tid front, Tid host, Tid tool, Tid out, int k, boolean canClose, boolean canDelay,
            Tid mon) {
        Channel.send(M, front, new Call(1));
        boolean[] st = new boolean[2];   // closed, released
        final int closed = 0;
        final int released = 1;
        Adv.Adversary adv = Adv.Adversary.of(new Adv.Principal("Env"), k,
                Adv.Knowledge.seed(List.of("stdio"), List.of("1")), true);
        adv.with(Adv.call("close", kn -> canClose && !st[closed], kn -> {
            Channel.send(M, host, new Close());
            st[closed] = true;
        }));
        adv.with(Adv.call("delay", kn -> canDelay && !st[released], kn -> {
            Channel.send(M, tool, new Release());
            st[released] = true;
        }));
        adv.run();
        if (!st[released]) {
            Channel.send(M, tool, new Release());
        }
        if (!st[closed]) {
            Channel.send(M, host, new HostEnd());
        }
        Channel.send(M, front, new Eof());
        while (true) {
            Channel.send(M, out, new PullWait());
            MpMessage r = Channel.recv(M, x -> x instanceof Head || x instanceof Tail || x instanceof End);
            if (r instanceof End) {
                break;
            }
        }
        if (mon != null) {
            Channel.send(M, Visibility.INVISIBLE, mon, new Notes.NVisFin());
        }
    }
}
