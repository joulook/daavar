// Copied from p3/AT-09 (benchmarks/security-pilot/p3/AT-09/, at09 -> at02 renamed only).
package bench.secp3.at02;

import bench.secp3.at02.Msgs.Bye;
import bench.secp3.at02.Msgs.End;
import bench.secp3.at02.Msgs.Event;
import bench.secp3.at02.Msgs.Item;
import bench.secp3.at02.Msgs.SubErr;
import bench.secp3.at02.Msgs.Subscribe;
import bench.secp3.at02.Msgs.TaskItem;
import org.mpi_sws.jmc.api.mp.Channel;
import org.mpi_sws.jmc.mp.events.CommunicationModel;
import org.mpi_sws.jmc.mp.events.MpMessage;
import org.mpi_sws.jmc.mp.events.Tid;

import java.util.ArrayList;
import java.util.List;

/**
 * The specification program's agent (A2A 1.0.0, a2aproject/A2A 5f931b8a docs/specification.md), one process
 * {@code server}, from the text only:
 * <ul>
 *   <li>:288 (3.1.6 SubscribeToTask) "The operation MUST return a {@code Task} object as the first event in the
 *       stream, representing the current state of the task at the time of subscription. This prevents a potential loss
 *       of information between a call to {@code GetTask} and calling {@code SubscribeToTask}." Outputs (:274-276): the
 *       Task, then a stream of TaskStatusUpdateEvent and TaskArtifactUpdateEvent objects. Errors (:282): a task in a
 *       terminal state gives UnsupportedOperationError. :286: "The stream MUST terminate when the task reaches a
 *       terminal state".</li>
 *   <li>:660 (3.5.2) "All implementations MUST deliver events in the order they were generated"; :668-669 "Events
 *       MUST be broadcast to all active streams for that task"; "Each stream MUST receive the same events in the same
 *       order".</li>
 * </ul>
 * Each received message is one atomic step. An event is applied to the task and sent to every active stream in its
 * step; a subscribe reads the task, activates the stream and sends the Task in its step, so every event is either in
 * the Task or on the stream. Strengthening (ours, not literal in the clause): the snapshot and the stream's
 * activation are one step ("at the time of subscription" read as one instant).
 *
 * <p>Notes (notifier 0, the only one): Commit and Deliver in the event step, Snap (or Refused) in the subscribe step.
 */
final class SpecServer {

    private SpecServer() {}

    static void run(int events, Tid observer, Notes.Notifier nt) {
        CommunicationModel m = CommunicationModel.P2P;
        int committed = 0;
        boolean fin = false;
        List<Integer> active = new ArrayList<>();
        int seen = 0;
        boolean bye = false;
        while (seen < events || !bye) {
            MpMessage msg = Channel.recv(m);
            if (msg instanceof Event e) {
                seen++;
                committed |= Msgs.bit(e.ev());
                fin |= e.fin();
                nt.commit(e.ev());
                for (int r : active) {
                    nt.deliver(r, e.ev());
                    Channel.send(m, observer, new Item(r, e.ev(), e.fin()));
                }
                if (e.fin()) {
                    active.clear();                                  // :286, the streams terminate
                }
            } else if (msg instanceof Subscribe s) {
                if (fin) {
                    nt.refused(s.req());
                    Channel.send(m, observer, new SubErr(s.req()));  // :282
                } else {
                    active.add(s.req());
                    nt.snap(s.req(), committed);
                    Channel.send(m, observer, new TaskItem(s.req(), s.task(), committed, false));
                }
            } else if (msg instanceof Bye) {
                bye = true;
            } else {
                throw new IllegalStateException("spec server: unexpected " + msg);
            }
        }
        for (int r : active) {                                       // harness: still open at quiescence
            Channel.send(m, observer, new End(r));
        }
        nt.fin();
    }
}
