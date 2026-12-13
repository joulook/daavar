package bench.p3.ab04;

import bench.p3.ab04.Msgs.Verdict;
import org.mpi_sws.jmc.api.mp.Channel;
import org.mpi_sws.jmc.api.mp.Visibility;
import org.mpi_sws.jmc.api.util.statements.JmcAssert;
import org.mpi_sws.jmc.mp.events.CommunicationModel;
import org.mpi_sws.jmc.mp.events.MpMessage;
import org.mpi_sws.jmc.mp.events.Tid;
import org.mpi_sws.jmc.mp.summary.Tag;

/**
 * Semantic notes and the monitor of P3 row AB-04, SSE form (D1 property P). Copied in shape from p3/AT-05
 * ({@code monitor/bench/p3/at05/Notes.java}: acknowledged notes instead of vector clocks); the notes are new.
 *
 * <p>Notes: {@link NRevoke} (revoke(Observer, t1) is committed: the authorization provider's state no longer grants the
 * observer read access to t1; noted in the step that changes it), {@link NWrite} (an item of t1 is written to the
 * observer's stream {@code req}: {@code ev = 0} the stream's first item, the Task; {@code ev >= 1} event ev; noted in
 * the step that sends the item, before the send), {@link NFin}. Every note is sent {@link Visibility#INVISIBLE}.
 *
 * <p>Ordering (AT-05's argument): every note is acknowledged; the notifier sends the note and receives the monitor's
 * {@link NAck} before its next event, and the monitor accepts every note at any time. The linearization point of a noted
 * effect is the monitor's receipt of its note: its cause is before the note, its first observable consequence after
 * the NAck. A failed assertion therefore means: some linearization of this execution puts the write after the revoke.
 * Concurrent notes are processed in both orders (both are explored), so counts are shares of model executions.
 *
 * <p>Property (catalogue AB-04, D1 property P; ours, see the README for the clause): no item of t1 is written to the
 * observer's stream after revoke(Observer, t1) is committed: on {@code NWrite}, {@code !revoked}. Modes: {@code assert}
 * (JmcAssert; {@code count --assertions-as-err}), {@code verdict} (visible {@code Verdict(ok)} after every notifier's
 * Fin and the observer's {@link NVisFin}).
 */
public final class Notes {

    private Notes() {}

    /** The maximal request id (the adversary's step bound K is at most this). */
    public static final int MAX_REQ = 4;

    /** A note: its notifier. */
    public interface Note extends MpMessage {
        /** The notifier. */
        int src();
    }

    /** revoke(Observer, t1) committed. */
    @Tag("NRevoke")
    public record NRevoke(int src) implements Note {}

    /** Effect: item ev (0 = the Task) written to stream req. */
    @Tag("NWrite")
    public record NWrite(int req, int ev, int src) implements Note {}

    /** The notifier sends no more notes. */
    @Tag("NFin")
    public record NFin(int src) implements Note {}

    /** monitor to notifier: the note was processed. */
    @Tag("NAck")
    public record NAck() implements MpMessage {}

    /** Verdict mode: the visible observer has ended. */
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
         * @param self the notifier id (index into the monitor's notifier array)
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

        /** Note Write(req, ev). */
        public void write(int req, int ev) {
            note(new NWrite(req, ev, self));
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
     * @param notifiers the notifiers' processes, indexed by notifier id (acks go there)
     * @param self the monitor (VERDICT: the verdict's destination)
     */
    public static void monitor(Mode mode, Tid[] notifiers, Tid self) {
        CommunicationModel m = CommunicationModel.P2P;
        boolean revoked = false;
        boolean ok = true;
        int fins = 0;
        while (fins < notifiers.length) {
            Note n = Channel.recv(m, Visibility.INVISIBLE, Note.class);
            if (n instanceof NRevoke) {
                revoked = true;
            } else if (n instanceof NWrite w) {
                boolean good = !revoked;
                if (mode == Mode.ASSERT) {
                    JmcAssert.check(good, "AB-04: item " + w.ev() + " written to stream " + w.req()
                            + " after revoke(Observer, t1)");
                }
                ok &= good;
            } else if (n instanceof NFin) {
                fins++;
            }
            Channel.send(m, Visibility.INVISIBLE, notifiers[n.src()], new NAck());
        }
        if (mode == Mode.VERDICT) {
            Channel.recv(m, Visibility.INVISIBLE, NVisFin.class);
            Channel.send(m, Visibility.VISIBLE, self, new Verdict(ok));
        }
    }
}
