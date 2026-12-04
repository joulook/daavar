package bench.secpilot.row1;

import bench.secpilot.row1.Msgs.VC;
import bench.secpilot.row1.Msgs.Verdict;
import org.mpi_sws.jmc.api.mp.Channel;
import org.mpi_sws.jmc.api.mp.Visibility;
import org.mpi_sws.jmc.api.util.statements.JmcAssert;
import org.mpi_sws.jmc.mp.events.CommunicationModel;
import org.mpi_sws.jmc.mp.events.MpMessage;
import org.mpi_sws.jmc.mp.events.Tid;
import org.mpi_sws.jmc.mp.summary.Tag;

import java.util.HashSet;
import java.util.Set;

/**
 * Semantic notes and the security monitor of row 1 (adversary API, "Security property", "Soundness rule
 * for notes", "Causal delivery").
 *
 * <p>Notes: {@link NRevoke} (Revoke(p, Push) of the webhook principal p of a configuration), {@link NEffect}
 * (Effect{op: Push, to: p}), {@link NFin}. Every note is sent {@link Visibility#INVISIBLE} from inside the step that
 * performs the change or the effect, before the first send that exposes it. JMC {@code must} has no causal delivery
 * (P2P only), so each notifier keeps the user-space vector clock {@link VC}: entry {@code src} is incremented when
 * {@code src} sends a note, the clock rides on every message between hidden roles, and the monitor delivers a note
 * from {@code src} with clock V only when V[src] = D[src] + 1 and V[k] &lt;= D[k] for k != src (D = delivered). The
 * guard reads only the message and captured locals (Channel.java:34-40).
 *
 * <p>Property (catalogue AB-04 / AT-05): no Effect(Push) to principal p after Revoke(p) has been noted;
 * authority predicate {@code revokedAt(p, Push)}. Modes: {@code assert} fails a JmcAssert in the monitor (run with
 * {@code count --assertions-as-err}); {@code verdict} makes the monitor a visible role that sends {@code Verdict(ok)}
 * to itself after every notifier's and every visible role's Fin (adversary API, "Option: visible verdict").
 */
public final class Notes {

    private Notes() {}

    /** Notifier ids (vector-clock entries): the store (port) or the server (spec). */
    public static final int STORE = 0;
    /** The request handler (port). */
    public static final int HANDLER = 1;
    /** The dispatcher of c1 (port). */
    public static final int DISP1 = 2;
    /** The dispatcher of c2 (port). */
    public static final int DISP2 = 3;

    /** A note: its notifier and the notifier's clock at the note. */
    public interface Note extends MpMessage {
        /** The notifier. */
        int src();

        /** The notifier's clock, entry {@code src} already incremented for this note. */
        VC vc();
    }

    /** Revoke(principalOf(config), Push). */
    @Tag("NRevoke")
    public record NRevoke(String config, int src, VC vc) implements Note {}

    /** Effect{op: Push, to: principalOf(config), ev}. */
    @Tag("NEffect")
    public record NEffect(String config, int ev, int src, VC vc) implements Note {}

    /** The notifier sends no more notes. */
    @Tag("NFin")
    public record NFin(int src, VC vc) implements Note {}

    /** Verdict mode: a visible role has ended (sent invisibly, so the verdict's counts include all its events). */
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

    /**
     * A notifier's clock: one per process, single-threaded.
     */
    public static final class Clock {
        private final int self;
        private final Tid monitor;
        private VC vc = VC.ZERO;

        /**
         * @param self the notifier id, or -1 for a process that never notes
         * @param monitor the monitor, or null when notes are off
         */
        public Clock(int self, Tid monitor) {
            this.self = self;
            this.monitor = monitor;
        }

        /** The clock to attach to an outgoing hidden message. */
        public VC now() {
            return vc;
        }

        /** Merge the clock of a received hidden message. */
        public void recv(VC other) {
            vc = vc.merge(other);
        }

        /** Note Revoke(principalOf(config)). */
        public void revoke(String config) {
            if (monitor == null) {
                return;
            }
            vc = vc.inc(self);
            Channel.send(CommunicationModel.P2P, Visibility.INVISIBLE, monitor, new NRevoke(config, self, vc));
        }

        /** Note Effect(Push to principalOf(config), ev). */
        public void effect(String config, int ev) {
            if (monitor == null) {
                return;
            }
            vc = vc.inc(self);
            Channel.send(CommunicationModel.P2P, Visibility.INVISIBLE, monitor, new NEffect(config, ev, self, vc));
        }

        /** Note Fin. */
        public void fin() {
            if (monitor == null) {
                return;
            }
            vc = vc.inc(self);
            Channel.send(CommunicationModel.P2P, Visibility.INVISIBLE, monitor, new NFin(self, vc));
        }
    }

    /** Causal deliverability of a note against the delivered vector (d0, d1, d2, d3). */
    static boolean deliverable(Note n, int d0, int d1, int d2, int d3) {
        int[] d = {d0, d1, d2, d3};
        VC v = n.vc();
        for (int k = 0; k < 4; k++) {
            int need = k == n.src() ? d[k] + 1 : d[k];
            if (k == n.src() ? v.get(k) != need : v.get(k) > need) {
                return false;
            }
        }
        return true;
    }

    /**
     * The monitor process body.
     *
     * @param mode ASSERT or VERDICT
     * @param notifiers the number of notifiers (1 in the spec, 4 in the port)
     * @param visibleFins the number of visible roles that send {@link NVisFin} (VERDICT only)
     * @param self the monitor's own id (VERDICT: the verdict's destination)
     */
    public static void monitor(Mode mode, int notifiers, int visibleFins, Tid self) {
        CommunicationModel m = CommunicationModel.P2P;
        int[] delivered = new int[4];
        Set<String> revoked = new HashSet<>();   // principals p with revokedAt(p, Push)
        boolean ok = true;
        int fins = 0;
        while (fins < notifiers) {
            final int d0 = delivered[0];
            final int d1 = delivered[1];
            final int d2 = delivered[2];
            final int d3 = delivered[3];
            Note n = Channel.recv(m, Visibility.INVISIBLE, Note.class, x -> deliverable(x, d0, d1, d2, d3));
            delivered[n.src()]++;
            if (n instanceof NRevoke r) {
                revoked.add(Msgs.principalOf(r.config()));
            } else if (n instanceof NEffect e) {
                boolean good = !revoked.contains(Msgs.principalOf(e.config()));
                if (mode == Mode.ASSERT) {
                    JmcAssert.check(good, "push to " + Msgs.principalOf(e.config()) + " after its revocation");
                }
                ok &= good;
            } else if (n instanceof NFin) {
                fins++;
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
