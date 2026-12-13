package bench.secp3.ab05;

import bench.secp3.ab05.Msgs.Verdict;
import org.mpi_sws.jmc.api.mp.Channel;
import org.mpi_sws.jmc.api.mp.Visibility;
import org.mpi_sws.jmc.api.util.statements.JmcAssert;
import org.mpi_sws.jmc.mp.events.CommunicationModel;
import org.mpi_sws.jmc.mp.events.MpMessage;
import org.mpi_sws.jmc.mp.events.Tid;
import org.mpi_sws.jmc.mp.summary.Tag;

/**
 * Semantic notes and the end-state monitor of AB-05 (the adversary API's "Security property": AB-05 = the received
 * sequence equals the sent sequence 1..n, each once, in order; ADVERSARY-API.md rev 3 §1). Shape of P3 AT-09's
 * monitor/bench/secp3/at09/Notes.java (notifiers read one after the other, no clocks), with AB-05's notes.
 *
 * <p>Notes: {@link NSent} (the executor emitted chunk ev; sent by {@code agent}, notifier 0, before the send of the
 * event), {@link NAssembled} (a subscriber's final artifact a1, as a parts code; sent by {@code observer}, notifier 1,
 * after it read its streams to their ends: one per opened stream in the {@code live} client, one per client in the
 * disconnect clients), {@link NFin}. Notes are sent {@link Visibility#INVISIBLE}, each before the first send that
 * exposes what it records (the agent's note precedes its event; the observer sends nothing visible after its notes).
 *
 * <p>Property (catalogue AB-05, end-state): at quiescence, every assembled artifact equals the executor's chunks
 * c1..cn, each exactly once, in order: {@code assembled == code(sent sequence)}. Modes: {@code assert} (this
 * property, {@code count --assertions-as-err}); {@code aloss} (weaker: every sent chunk occurs in the assembled
 * artifact; isolates losses); {@code adup} (weaker: no chunk occurs twice; isolates duplicates); {@code verdict} (the
 * monitor is visible and sends {@code Verdict(ok)} of the {@code assert} property after both notifiers' Fin);
 * {@code plain} (no monitor).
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

    /** The executor emitted chunk ev. */
    @Tag("NSent")
    public record NSent(int ev, int src) implements Note {}

    /** A subscriber's final artifact a1 (parts code); {@code id} = the stream (live) or 0 (one client). */
    @Tag("NAssembled")
    public record NAssembled(int id, long parts, int src) implements Note {}

    /** The notifier sends no more notes. */
    @Tag("NFin")
    public record NFin(int src) implements Note {}

    /** The monitor's configuration. */
    public enum Mode {
        /** No monitor, no notes (exports). */
        PLAIN,
        /** Assertion monitor, the AB-05 property (count runs). */
        ASSERT,
        /** Assertion monitor, losses only (count runs). */
        ALOSS,
        /** Assertion monitor, duplicates only (count runs). */
        ADUP,
        /** Visible verdict of the AB-05 property (exports). */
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

        /** Note Sent(ev). */
        public void sent(int ev) {
            send(new NSent(ev, self));
        }

        /** Note Assembled(id, parts). */
        public void assembled(int id, long parts) {
            send(new NAssembled(id, parts, self));
        }

        /** Note Fin. */
        public void fin() {
            send(new NFin(self));
        }
    }

    /** How often part p occurs in a parts code. */
    static int occurrences(long code, int p) {
        int n = 0;
        for (long c = code; c > 0; c /= 10) {
            if (c % 10 == p) {
                n++;
            }
        }
        return n;
    }

    /**
     * The monitor process body.
     *
     * @param mode ASSERT, ALOSS, ADUP or VERDICT
     * @param self the monitor's own id (VERDICT: the verdict's destination)
     */
    public static void monitor(Mode mode, Tid self) {
        CommunicationModel m = CommunicationModel.P2P;
        long expected = 0;
        int sent = 0;
        boolean ok = true;
        for (int src = 0; src < 2; src++) {
            final int s = src;
            while (true) {
                Note n = Channel.recv(m, Visibility.INVISIBLE, Note.class, x -> x.src() == s);
                if (n instanceof NSent ns) {
                    expected = Msgs.append(expected, ns.ev());
                    sent++;
                } else if (n instanceof NAssembled a) {
                    boolean eq = a.parts() == expected;
                    boolean noLoss = true;
                    boolean noDup = true;
                    for (int p = 1; p <= sent; p++) {
                        int o = occurrences(a.parts(), p);
                        noLoss &= o >= 1;
                        noDup &= o <= 1;
                    }
                    if (mode == Mode.ASSERT) {
                        JmcAssert.check(eq, "artifact of " + a.id() + " is " + a.parts() + ", not " + expected);
                    } else if (mode == Mode.ALOSS) {
                        JmcAssert.check(noLoss, "artifact of " + a.id() + " lost a chunk: " + a.parts());
                    } else if (mode == Mode.ADUP) {
                        JmcAssert.check(noDup, "artifact of " + a.id() + " duplicated a chunk: " + a.parts());
                    }
                    ok &= eq;
                } else if (n instanceof NFin) {
                    break;
                }
            }
        }
        if (mode == Mode.VERDICT) {
            Channel.send(m, Visibility.VISIBLE, self, new Verdict(ok));
        }
    }
}
