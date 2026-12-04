package bench.secpilot.row1;

import bench.secpilot.row1.Msgs.Bye;
import bench.secpilot.row1.Msgs.Close;
import bench.secpilot.row1.Msgs.DeleteOk;
import bench.secpilot.row1.Msgs.DeleteReq;
import bench.secpilot.row1.Msgs.Event;
import bench.secpilot.row1.Msgs.Post;
import bench.secpilot.row1.Msgs.PostResp;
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
 *   <li>:312 (3.1.7) "When task updates occur, the agent will send HTTP POST requests to the configured webhook URL";
 *       :821 (4.3.3) "When a task update occurs, the agent sends an HTTP POST request to the configured webhook URL";
 *       :861 "Agents MUST attempt delivery at least once for each configured webhook". Read here: on each task update
 *       the agent POSTs the update once to every configuration present at that update (no retries: no delivery
 *       fails in the scenario, :862 is a MAY).</li>
 *   <li>:379 (3.1.10) "The operation MUST permanently remove the specified push notification configuration. No
 *       further notifications will be sent to the configured webhook after deletion. This operation MUST be idempotent
 *       - multiple deletions of the same config have the same effect." Outputs: "Confirmation of deletion".</li>
 *   <li>:854 the webhook answers 2xx.</li>
 * </ul>
 * Each received message is one atomic step: an update's POSTs are all sent in its step, a deletion removes and
 * confirms in its step, so no POST to a configuration is sent after its deletion, under either reading of "after
 * deletion" (the removal or the confirmation: here the same step). The POSTs travel asynchronously (P2P links); the
 * text does not order a webhook's receipt against the deleting client's receipt of the confirmation.
 *
 * <p>Notes (notifier {@link Notes#STORE}, the only one): Revoke in the deletion step before {@code DeleteOk}; Effect
 * before each POST.
 */
final class SpecServer {

    private SpecServer() {}

    static void run(int events, Tid owner, Tid hook1, Tid hook2, Notes.Clock clock) {
        CommunicationModel m = CommunicationModel.P2P;
        List<String> configs = new ArrayList<>(List.of(Msgs.C1, Msgs.C2));
        int seen = 0;
        int outstanding = 0;
        boolean bye = false;
        boolean closed = false;
        while (!closed || !bye) {
            MpMessage msg = Channel.recv(m);
            if (msg instanceof Event e) {
                seen++;
                for (String c : configs) {
                    clock.effect(c, e.ev());
                    Channel.send(m, Msgs.C1.equals(c) ? hook1 : hook2, new Post(Msgs.TASK, e.ev()));
                    outstanding++;
                }
            } else if (msg instanceof DeleteReq d) {
                boolean present = configs.remove(d.config());
                if (present) {
                    clock.revoke(d.config());
                }
                Channel.send(m, owner, new DeleteOk(d.task(), d.config()));
            } else if (msg instanceof PostResp) {
                outstanding--;
            } else if (msg instanceof Bye) {
                bye = true;
            } else {
                throw new IllegalStateException("spec server: unexpected " + msg);
            }
            // Harness: the webhooks are closed once every update is pushed and answered, independently of the
            // owner's Bye, as the port's dispatchers close them after the pusher's last event.
            if (!closed && seen == events && outstanding == 0) {
                Channel.send(m, hook1, new Close());
                Channel.send(m, hook2, new Close());
                closed = true;
            }
        }
        clock.fin();
    }
}
