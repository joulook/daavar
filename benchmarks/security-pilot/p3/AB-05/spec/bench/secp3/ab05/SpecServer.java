package bench.secp3.ab05;

import bench.secp3.ab05.Msgs.Bye;
import bench.secp3.ab05.Msgs.End;
import bench.secp3.ab05.Msgs.Event;
import bench.secp3.ab05.Msgs.Item;
import bench.secp3.ab05.Msgs.Subscribe;
import bench.secp3.ab05.Msgs.TaskItem;
import org.mpi_sws.jmc.api.mp.Channel;
import org.mpi_sws.jmc.mp.events.CommunicationModel;
import org.mpi_sws.jmc.mp.events.MpMessage;
import org.mpi_sws.jmc.mp.events.Tid;

import java.util.ArrayList;
import java.util.List;

/**
 * The specification program's agent (A2A v1.0.0, a2aproject/A2A tag v1.0.0 = 17369575), one process {@code server},
 * from the text only. Adapted from P3 AT-09's SpecServer.java (no final event; the Task carries artifact a1's parts).
 * <ul>
 *   <li>docs/specification.md:313 (3.1.6 SubscribeToTask) "The operation MUST return a {@code Task} object as the
 *       first event in the stream, representing the current state of the task at the time of subscription. This
 *       prevents a potential loss of information between a call to {@code GetTask} and calling
 *       {@code SubscribeToTask}." Outputs (:300-301): the Task, then a stream of TaskStatusUpdateEvent and
 *       TaskArtifactUpdateEvent objects.</li>
 *   <li>:685 (3.5.2) "All implementations MUST deliver events in the order they were generated. Events MUST NOT be
 *       reordered during transmission"; :693-694 "Events MUST be broadcast to all active streams for that task";
 *       "Each stream MUST receive the same events in the same order".</li>
 *   <li>4.2.2 TaskArtifactUpdateEvent (specification/a2a.proto:315-316) "If true, the content of this artifact should
 *       be appended to a previously sent artifact with the same ID." The server's Task holds artifact a1 as the
 *       chunks applied so far ({@link Msgs#appendArtifact}; in this program no append ever lacks its artifact).</li>
 * </ul>
 * Each received message is one atomic step. A chunk is applied to the task and sent to every active stream in its
 * step; a subscribe reads the task, activates the stream and sends the Task in its step, so every chunk is either in
 * the Task or on the stream, not both. Strengthening (ours, not literal in the clause): the snapshot and the stream's
 * activation are one step ("at the time of subscription" read as one instant), as in AT-09.
 */
final class SpecServer {

    private SpecServer() {}

    static void run(int events, Tid observer) {
        CommunicationModel m = CommunicationModel.P2P;
        long parts = 0;
        List<Integer> active = new ArrayList<>();
        int seen = 0;
        boolean bye = false;
        while (seen < events || !bye) {
            MpMessage msg = Channel.recv(m);
            if (msg instanceof Event e) {
                seen++;
                parts = Msgs.appendArtifact(parts, e.ev(), e.append());
                for (int r : active) {
                    Channel.send(m, observer, new Item(r, e.ev(), e.append()));
                }
            } else if (msg instanceof Subscribe s) {
                active.add(s.req());
                Channel.send(m, observer, new TaskItem(s.req(), s.task(), parts, false));
            } else if (msg instanceof Bye) {
                bye = true;
            } else {
                throw new IllegalStateException("spec server: unexpected " + msg);
            }
        }
        for (int r : active) {                                       // harness: still open at quiescence
            Channel.send(m, observer, new End(r));
        }
    }
}
