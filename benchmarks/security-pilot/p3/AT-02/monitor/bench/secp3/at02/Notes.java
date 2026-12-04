package bench.secp3.at02;

import bench.secp3.at02.Msgs.Verdict;
import org.mpi_sws.jmc.api.mp.Channel;
import org.mpi_sws.jmc.api.mp.Visibility;
import org.mpi_sws.jmc.api.util.statements.JmcAssert;
import org.mpi_sws.jmc.mp.events.CommunicationModel;
import org.mpi_sws.jmc.mp.events.MpMessage;
import org.mpi_sws.jmc.mp.events.Tid;
import org.mpi_sws.jmc.mp.summary.Tag;

/**
 * Semantic notes and the end-state monitor of AT-09 (the adversary API's "Security property" and soundness rule
 * for notes; the shape of pilot row 1's monitor/Notes.java, without vector clocks: the property is about sets at
 * quiescence, not about an order of notes).
 *
 * <p>Notes: {@link NCommit} (event ev is in the stored task), {@link NSnap} (stream req began with a Task that reflects
 * the events of a mask), {@link NRefused} (subscribe req was refused: no stream), {@link NDeliver} (event ev was put on
 * stream req), {@link NFin}. Every note is sent {@link Visibility#INVISIBLE} from inside the step that performs the
 * change or the effect, before the first send that exposes it.
 *
 * <p>Copied from p3/AT-09 (monitor/bench/secp3/at09/Notes.java); for AT-02 only {@link #monitor}'s check
 * changed (the AT-09 check is kept below as a comment). Property (catalogue AT-02, our form; A2A v1.0.0 §3.1.6 "The
 * stream MUST terminate when the task reaches a terminal state"): at quiescence, if the final event f (the task's
 * terminal status update) is committed, every opened stream ended, i.e. f is in the stream's snapshot (then the
 * subscribe is refused and no stream opens) or was delivered on it (the consumer closes the stream after a final
 * item, EC:248-250, :278-297, :309-312): {@code f ∈ committed ⇒ f ∈ snap(req) ∪ delivered(req)} for every opened req.
 * With ending {@code open} there is no final event (f = 0) and the check holds trivially. The monitor reads the notifiers one after the other (all notes of
 * notifier 0 up to its Fin, then notifier 1, ...): each notifier's notes arrive in its send order (P2P), and the
 * verdict depends only on the sets, so the fixed reading order adds no executions. Modes: {@code assert} fails a
 * JmcAssert (run with {@code count --assertions-as-err}); {@code verdict} makes the monitor a visible role that sends
 * {@code Verdict(ok)} to itself after every notifier's Fin and the observer's {@link NVisFin}.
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

    /** Event ev is committed (in the stored task). */
    @Tag("NCommit")
    public record NCommit(int ev, int src) implements Note {}

    /** Stream req opened; its first item reflects the events of {@code events}. */
    @Tag("NSnap")
    public record NSnap(int req, int events, int src) implements Note {}

    /** Subscribe req refused. */
    @Tag("NRefused")
    public record NRefused(int req, int src) implements Note {}

    /** Event ev put on stream req. */
    @Tag("NDeliver")
    public record NDeliver(int req, int ev, int src) implements Note {}

    /** The notifier sends no more notes. */
    @Tag("NFin")
    public record NFin(int src) implements Note {}

    /** Verdict mode: a visible role has ended. */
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

    /** A notifier: one per process. */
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

        private void send(MpMessage m) {
            if (monitor != null) {
                Channel.send(CommunicationModel.P2P, Visibility.INVISIBLE, monitor, m);
            }
        }

        /** Note Commit(ev). */
        public void commit(int ev) {
            send(new NCommit(ev, self));
        }

        /** Note Snap(req, events). */
        public void snap(int req, int events) {
            send(new NSnap(req, events, self));
        }

        /** Note Refused(req). */
        public void refused(int req) {
            send(new NRefused(req, self));
        }

        /** Note Deliver(req, ev). */
        public void deliver(int req, int ev) {
            send(new NDeliver(req, ev, self));
        }

        /** Note Fin. */
        public void fin() {
            send(new NFin(self));
        }
    }

    /**
     * The monitor process body.
     *
     * @param mode ASSERT or VERDICT
     * @param notifiers the number of notifiers (1 in the spec, 3 in the port), read in id order
     * @param visibleFins the number of visible roles that send {@link NVisFin} (VERDICT only)
     * @param self the monitor's own id (VERDICT: the verdict's destination)
     * @param fin the final event's id (the last event with ending {@code final}), 0 when there is none
     */
    public static void monitor(Mode mode, int notifiers, int visibleFins, Tid self, int fin) {
        CommunicationModel m = CommunicationModel.P2P;
        int committed = 0;
        int[] snap = new int[MAX_REQ + 1];
        boolean[] open = new boolean[MAX_REQ + 1];
        int[] delivered = new int[MAX_REQ + 1];
        for (int src = 0; src < notifiers; src++) {
            final int s = src;
            while (true) {
                Note n = Channel.recv(m, Visibility.INVISIBLE, Note.class, x -> x.src() == s);
                if (n instanceof NCommit c) {
                    committed |= Msgs.bit(c.ev());
                } else if (n instanceof NSnap sn) {
                    open[sn.req()] = true;
                    snap[sn.req()] = sn.events();
                } else if (n instanceof NDeliver d) {
                    delivered[d.req()] |= Msgs.bit(d.ev());
                } else if (n instanceof NFin) {
                    break;
                }
                // NRefused: no stream, nothing to check.
            }
        }
        boolean ok = true;
        for (int r = 1; r <= MAX_REQ; r++) {
            if (open[r]) {
                // AT-09: boolean good = (committed & ~(snap[r] | delivered[r])) == 0;
                int f = fin == 0 ? 0 : Msgs.bit(fin);
                boolean good = (committed & f) == 0 || ((snap[r] | delivered[r]) & f) != 0;
                if (mode == Mode.ASSERT) {
                    JmcAssert.check(good, "stream " + r + " open after the task's terminal state");
                }
                ok &= good;
            }
        }
        if (mode == Mode.VERDICT) {
            for (int i = 0; i < visibleFins; i++) {
                Channel.recv(m, Visibility.INVISIBLE, NVisFin.class);
            }
            Channel.send(m, Visibility.VISIBLE, self, new Verdict(ok));
        }
    }
}
