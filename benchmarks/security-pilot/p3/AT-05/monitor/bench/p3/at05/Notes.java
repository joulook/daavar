package bench.p3.at05;

import bench.p3.at05.Msgs.Item;
import bench.p3.at05.Msgs.Verdict;
import org.mpi_sws.jmc.api.mp.Channel;
import org.mpi_sws.jmc.api.mp.Visibility;
import org.mpi_sws.jmc.api.util.statements.JmcAssert;
import org.mpi_sws.jmc.mp.events.CommunicationModel;
import org.mpi_sws.jmc.mp.events.MpMessage;
import org.mpi_sws.jmc.mp.events.Tid;
import org.mpi_sws.jmc.mp.summary.Tag;

/**
 * Semantic notes and the security monitor of P3 row AT-05, java-sdk form (the adversary API's "Security
 * property", "Soundness rule for notes"; structure copied from pilot row 1, {@code bench.secpilot.row1.Notes},
 * with the vector clocks replaced by acknowledged notes).
 *
 * <p>Notes: {@link NRevoke} (the close is acknowledged: noted in the step that completes the transport's completion
 * Mono, SMT 149, before the {@code Completed} send; spec: in the close step, before {@code Completed}), {@link NWrite}
 * (a line of request 1 is written to stdout: noted by the stdout endpoint in the step that applies the write, before
 * its answer), {@link NFin}. Every note is sent {@link Visibility#INVISIBLE}.
 *
 * <p><b>Ordering and linearization points.</b> JMC {@code must} runs this program under P2P, which orders only one
 * sender's messages. Instead of row 1's user-space vector clocks, every note is <em>acknowledged</em>: the notifier
 * sends the note and receives the monitor's {@link NAck} before its next event. The monitor accepts every note at any
 * time, so the wait never blocks a notifier for good. The linearization point of each noted effect is the monitor's
 * receipt of its note:
 * <ul>
 *   <li>Write: the stdout endpoint receives {@code Put} (the write's cause), notes, and only after the {@code NAck}
 *       adds the line and answers {@code Written}; the line is observable by the client only through a later
 *       {@code Pull} served by the endpoint, after the {@code NAck}.</li>
 *   <li>Revoke: the cleaner (spec: server) has done the close's work (dispose, spec: close), notes, and only after the
 *       {@code NAck} sends {@code Completed}, the acknowledgement's only observable consequence.</li>
 * </ul>
 * Between the note's send and the {@code NAck} the notifier has no other event, so placing the effect at the
 * monitor's receipt is consistent with what every other process observes (its cause is before, its first observable
 * consequence after). The monitor's order of notes is therefore the order of the two effects in a linearization of
 * the execution that is consistent with every process's view; in particular it extends the causal order (an event
 * causally after a note is after its {@code NAck}, hence after the monitor's receipt), and two concurrent notes are
 * processed in either order (both are explored). A failed assertion means: some linearization of this execution puts
 * the write after the acknowledgement (row 1's reading of Verdict(false), its README "Reading").
 *
 * <p>Property (catalogue AT-05, java-sdk session-close form; our mapping): no line of request 1 is written to stdout after the
 * close is acknowledged: on {@code NWrite}, {@code !revokedAt(Host, transport)}. Modes as row 1: {@code assert}
 * (JmcAssert; {@code count --assertions-as-err}), {@code verdict} (visible {@code Verdict(ok)} after every
 * notifier's Fin and the client's {@link NVisFin}).
 */
public final class Notes {

    private Notes() {}

    /** Notifier: the revoker (spec: server; port: cleaner). */
    public static final int REVOKER = 0;
    /** Notifier: the stdout endpoint. */
    public static final int OUT = 1;

    /** A note. */
    public interface Note extends MpMessage {
        /** The notifier. */
        int src();
    }

    /** Revoke(Host, transport): the close is acknowledged. */
    @Tag("NRevoke")
    public record NRevoke(int src) implements Note {}

    /** Effect{op: Write, obj: stdout, req, item}. */
    @Tag("NWrite")
    public record NWrite(int req, Item item, int src) implements Note {}

    /** The notifier sends no more notes. */
    @Tag("NFin")
    public record NFin(int src) implements Note {}

    /** monitor to notifier: the note was processed. */
    @Tag("NAck")
    public record NAck() implements MpMessage {}

    /** Verdict mode: the visible client has ended. */
    @Tag("NVisFin")
    public record NVisFin() implements MpMessage {}

    /** The monitor's configuration. */
    public enum Mode {
        /** No monitor, no notes (exports). */
        PLAIN,
        /** Assertion monitor (count runs). */
        ASSERT,
        /** Visible verdict (exports). */
        VERDICT
    }

    /** A notifier's handle on the monitor; all methods are no-ops when notes are off. */
    public static final class Notifier {
        private final int self;
        private final Tid monitor;

        /**
         * @param self the notifier id
         * @param monitor the monitor, or null when notes are off
         */
        public Notifier(int self, Tid monitor) {
            this.self = self;
            this.monitor = monitor;
        }

        private void note(Note n) {
            if (monitor == null) {
                return;
            }
            CommunicationModel m = CommunicationModel.P2P;
            Channel.send(m, Visibility.INVISIBLE, monitor, n);
            Channel.recv(m, Visibility.INVISIBLE, NAck.class);
        }

        /** Note Revoke. */
        public void revoke() {
            note(new NRevoke(self));
        }

        /** Note Effect(Write of item of req). */
        public void write(int req, Item item) {
            note(new NWrite(req, item, self));
        }

        /** Note Fin. */
        public void fin() {
            note(new NFin(self));
        }
    }

    /**
     * The monitor process body.
     *
     * @param mode ASSERT or VERDICT
     * @param revoker the revoker notifier's process (its acks go there)
     * @param out the stdout endpoint's process
     * @param self the monitor (VERDICT: the verdict's destination)
     */
    public static void monitor(Mode mode, Tid revoker, Tid out, Tid self) {
        CommunicationModel m = CommunicationModel.P2P;
        boolean revoked = false;   // revokedAt(Host, transport)
        boolean ok = true;
        int fins = 0;
        while (fins < 2) {
            Note n = Channel.recv(m, Visibility.INVISIBLE, Note.class);
            if (n instanceof NRevoke) {
                revoked = true;
            } else if (n instanceof NWrite w) {
                boolean good = !revoked;
                if (mode == Mode.ASSERT) {
                    JmcAssert.check(good, "AT-05: " + w.item() + " of request " + w.req()
                            + " written to stdout after the close was acknowledged");
                }
                ok &= good;
            } else if (n instanceof NFin) {
                fins++;
            }
            Channel.send(m, Visibility.INVISIBLE, n.src() == REVOKER ? revoker : out, new NAck());
        }
        if (mode == Mode.VERDICT) {
            Channel.recv(m, Visibility.INVISIBLE, NVisFin.class);
            Channel.send(m, Visibility.VISIBLE, self, new Verdict(ok));
        }
    }
}
