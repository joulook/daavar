// Copied from p3/AT-02 (spec/bench/secp3/at02/SpecServer.java). AB-04 changes, marked "AB-04": the revocation, the
// access check of a subscribe, the Write notes, and the variant `close` (ours, not the text).
package bench.p3.ab04;

import bench.p3.ab04.Msgs.Revoke;
import bench.p3.ab04.Msgs.RevokeOk;
import bench.p3.ab04.Msgs.Bye;
import bench.p3.ab04.Msgs.End;
import bench.p3.ab04.Msgs.Event;
import bench.p3.ab04.Msgs.Item;
import bench.p3.ab04.Msgs.SubErr;
import bench.p3.ab04.Msgs.Subscribe;
import bench.p3.ab04.Msgs.TaskItem;
import org.mpi_sws.jmc.api.mp.Channel;
import org.mpi_sws.jmc.mp.events.CommunicationModel;
import org.mpi_sws.jmc.mp.events.MpMessage;
import org.mpi_sws.jmc.mp.events.Tid;

import java.util.ArrayList;
import java.util.List;

/**
 * Our specification program (our reading of A2A 1.0.0, a2aproject/A2A 5f931b8a docs/specification.md, with the
 * strengthenings stated below), one process {@code server}:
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
 * <p>AB-04 (A2A v1.0.0, docs/specification.md at v1.0.0): §7.4 (l.1871) "MUST authenticate every incoming request";
 * §13.1 (l.3056, l.3070) "Servers MUST implement authorization checks on every [...] request", "Task-related
 * operations (Cancel, Subscribe, Push Notification Config): MUST verify the client has appropriate access rights".
 * A subscribe is checked against the current grant in its step. When a revocation takes effect on a stream that is
 * already open is unspecified; this program (ours) keeps writing to it, a modelling choice, not a permission derived
 * from the text. Variant {@code close} (ours, a close-on-revoke design, not in the text): the revocation step also
 * ends the observer's open streams ({@code End}). Strengthening (ours): the access check, the snapshot, the
 * activation and the Task's write are one step, so no revoke falls between them.
 * Not items of the property: a refusal ({@code SubErr}) and the harness's {@code End}.
 *
 * <p>Notes (notifier 0, the only one; AB-04): Revoke in the revocation step, Write before each item sent.
 */
final class SpecServer {

    private SpecServer() {}

    static void run(int events, Tid observer, Tid revoker, boolean close, Notes.Notifier nt) {
        run(events, observer, revoker, close, nt, 0, null, false);
    }

    /**
     * Second client (README): {@code held} (0 = none) is the request id of {@code keeper}'s stream, open before the
     * scenario starts (no Write notes: the property is the observer's). {@code closeAll} (ours, a control that must
     * fail the second client's check): the revocation step ends every stream of the task.
     */
    static void run(int events, Tid observer, Tid revoker, boolean close, Notes.Notifier nt, int held, Tid keeper,
            boolean closeAll) {
        CommunicationModel m = CommunicationModel.P2P;
        int committed = 0;
        boolean fin = false;
        List<Integer> active = new ArrayList<>();
        if (held != 0) {
            active.add(held);
        }
        int seen = 0;
        boolean bye = false;
        boolean granted = true;                                      // AB-04
        while (seen < events || !bye || granted) {
            MpMessage msg = Channel.recv(m);
            if (msg instanceof Event e) {
                seen++;
                committed |= Msgs.bit(e.ev());
                fin |= e.fin();
                for (int r : active) {
                    if (r == held) {
                        Channel.send(m, keeper, new Item(r, e.ev(), e.fin()));
                        continue;
                    }
                    nt.write(r, e.ev());                             // AB-04
                    Channel.send(m, observer, new Item(r, e.ev(), e.fin()));
                }
                if (e.fin()) {
                    active.clear();                                  // :286, the streams terminate
                }
            } else if (msg instanceof Subscribe s) {
                if (!granted) {                                      // AB-04: §7.4, §13.1
                    Channel.send(m, observer, new SubErr(s.req()));
                } else if (fin) {
                    Channel.send(m, observer, new SubErr(s.req()));  // :282
                } else {
                    active.add(s.req());
                    nt.write(s.req(), 0);                            // AB-04
                    Channel.send(m, observer, new TaskItem(s.req(), s.task(), committed, false));
                }
            } else if (msg instanceof Revoke) {                      // AB-04
                granted = false;
                nt.revoke();
                if (close) {                                         // variant close (ours)
                    for (int r : active) {
                        if (r != held) {
                            Channel.send(m, observer, new End(r));
                        } else if (closeAll) {
                            Channel.send(m, keeper, new End(r));
                        }
                    }
                    active.removeIf(r -> r != held || closeAll);
                }
                Channel.send(m, revoker, new RevokeOk());
            } else if (msg instanceof Bye) {
                bye = true;
            } else {
                throw new IllegalStateException("spec server: unexpected " + msg);
            }
        }
        for (int r : active) {                                       // harness: still open at quiescence
            Channel.send(m, r == held ? keeper : observer, new End(r));
        }
        nt.fin();
    }
}
