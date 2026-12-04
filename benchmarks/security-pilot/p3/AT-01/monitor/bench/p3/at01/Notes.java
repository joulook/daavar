package bench.p3.at01;

import bench.p3.at01.Msgs.Item;
import bench.p3.at01.Msgs.Verdict;
import org.mpi_sws.jmc.api.mp.Channel;
import org.mpi_sws.jmc.api.mp.Visibility;
import org.mpi_sws.jmc.api.util.statements.JmcAssert;
import org.mpi_sws.jmc.mp.events.CommunicationModel;
import org.mpi_sws.jmc.mp.events.MpMessage;
import org.mpi_sws.jmc.mp.events.Tid;
import org.mpi_sws.jmc.mp.summary.Tag;

/**
 * Semantic notes and the framing monitor of P3 row AT-01, java-sdk form (the adversary API's "Security
 * property", "Soundness rule for notes"). The acknowledged-note mechanism (notifier waits for {@link NAck}) is Copied
 * from P3 AT-05 (monitor/bench/p3/at05/Notes.java), which argues its linearization point;
 * here there is one notifier, the stdout endpoint, so the monitor's order of notes is the endpoint's order of appends.
 *
 * <p>Notes (all {@link Visibility#INVISIBLE}): {@link NChunk} (a chunk is appended to the pipe: noted in the step
 * that appends it, before the append and the writer's {@code Written}), {@link NEnd} (the server process exited:
 * stdout is closed, nothing more is appended), {@link NFin}.
 *
 * <p>Property (catalogue AT-01, our form; stdio.mdx:13 and :18-19 at the spec pin): every line on stdout is whole:
 * a head is followed by its own tail before any other chunk and before the end of the output. Checked at each chunk
 * (a head while a line is open, or a tail without its head, is a violation) and at {@code NEnd} (no line open).
 * Modes as AT-05: {@code assert} (JmcAssert; {@code count --assertions-as-err}), {@code verdict} (visible
 * {@code Verdict(ok)} after the notifier's Fin and the client's {@link NVisFin}).
 */
public final class Notes {

    private Notes() {}

    /** Notifier: the stdout endpoint. */
    public static final int OUT = 1;

    /** A note. */
    public interface Note extends MpMessage {}

    /** A chunk of a line of {@code req}'s {@code item} is appended to the pipe; {@code head} = its first chunk. */
    @Tag("NChunk")
    public record NChunk(boolean head, int req, Item item) implements Note {}

    /** The output ended (the process exited). */
    @Tag("NEnd")
    public record NEnd() implements Note {}

    /** The notifier sends no more notes. */
    @Tag("NFin")
    public record NFin() implements Note {}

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
        private final Tid monitor;

        /**
         * @param self the notifier id (only {@link #OUT})
         * @param monitor the monitor, or null when notes are off
         */
        public Notifier(int self, Tid monitor) {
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

        /** Note a chunk append. */
        public void chunk(boolean head, int req, Item item) {
            note(new NChunk(head, req, item));
        }

        /** Note the end of the output. */
        public void end() {
            note(new NEnd());
        }

        /** Note Fin. */
        public void fin() {
            note(new NFin());
        }
    }

    /**
     * The monitor process body.
     *
     * @param mode ASSERT or VERDICT
     * @param out the stdout endpoint's process (the notifier; its acks go there)
     * @param self the monitor (VERDICT: the verdict's destination)
     */
    public static void monitor(Mode mode, Tid out, Tid self) {
        CommunicationModel m = CommunicationModel.P2P;
        NChunk open = null;   // the head of the line being written, if any
        boolean ok = true;
        while (true) {
            Note n = Channel.recv(m, Visibility.INVISIBLE, Note.class);
            boolean good = true;
            String what = "";
            if (n instanceof NChunk c) {
                if (c.head()) {
                    good = open == null;
                    what = "a head of " + c.item() + " while a line is open";
                    open = c;
                } else {
                    good = open != null && open.req() == c.req() && open.item() == c.item();
                    what = "a tail of " + c.item() + " without its head";
                    open = null;
                }
            } else if (n instanceof NEnd) {
                good = open == null;
                what = "stdout ended inside a line of " + (open == null ? "-" : open.item().toString());
            }
            if (mode == Mode.ASSERT) {
                JmcAssert.check(good, "AT-01: " + what);
            }
            ok &= good;
            Channel.send(m, Visibility.INVISIBLE, out, new NAck());
            if (n instanceof NFin) {
                break;
            }
        }
        if (mode == Mode.VERDICT) {
            Channel.recv(m, Visibility.INVISIBLE, NVisFin.class);
            Channel.send(m, Visibility.VISIBLE, self, new Verdict(ok));
        }
    }
}
