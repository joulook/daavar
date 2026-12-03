package bench.assert_race;

import org.mpi_sws.jmc.api.mp.Channel;
import org.mpi_sws.jmc.api.mp.MpProcess;
import org.mpi_sws.jmc.api.util.statements.JmcAssert;
import org.mpi_sws.jmc.mp.cli.MpProgram;
import org.mpi_sws.jmc.mp.events.CommunicationModel;
import org.mpi_sws.jmc.mp.events.MpMessage;
import org.mpi_sws.jmc.mp.events.Tid;
import org.mpi_sws.jmc.mp.summary.Tag;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The twin fixture {@code assert-race} (Java side; the TraceForge side is not in this directory yet): a failed
 * assertion in a process other than main, summarised with status {@code err} under {@code --assertions-as-err}. Model
 * p2p. Meant for {@code export} / {@code count} / {@code online --out} with {@code --assertions-as-err}.
 *
 * <p>Arguments (one word, default none):
 * <ul>
 *   <li>none: roles {@code r}, {@code s1}, {@code s2}, all visible. {@code s1} sends {@code Msg(1)} to {@code r},
 *       {@code s2} sends {@code Msg(2)}; {@code r} receives two messages and checks, with the message {@code first
 *       message was not from s1}, that the first is {@code Msg(1)}; main spawns the three and awaits them. Two
 *       executions: receive order 1, 2 (all {@code done}) and 2, 1 ({@code r} = {@code err}, its word {@code ?Msg(2)
 *       ?Msg(1)}; {@code s1}, {@code s2} {@code done}). Assertion count 1.</li>
 *   <li>{@code invisible}: {@code r} is invisible and forwards the first message to the visible observer {@code o}
 *       (spawned first) before its check; visible roles {@code o}, {@code s1}, {@code s2}. No {@code err} in any
 *       summary; assertion count 1.</li>
 *   <li>{@code main}: {@code r} receives two messages and records the first; main checks it after awaiting
 *       {@code r}. The failure is in main, so the run keeps the rule without the option: it fails (exit 1),
 *       its export header says {@code aborted}, and no line has {@code err}. Main performs no
 *       message-passing event in JMC, so {@code r} hands the value over in memory where the Rust side sends it to
 *       main; the two sides' summaries of this variant are never compared.</li>
 * </ul>
 */
public final class AssertRace implements MpProgram {

    /** Rust {@code M::Msg(u32)}. */
    @Tag("Msg")
    public record Msg(long v) implements MpMessage {}

    /** The assertion's message, the same text as the Rust side's. */
    static final String MESSAGE = "first message was not from s1";

    private final String variant;

    /** Creates the plain variant (the launcher constructs a program named without arguments this way). */
    public AssertRace() {
        this(new String[0]);
    }

    /**
     * Creates the program.
     *
     * @param a the variant: none, {@code invisible} or {@code main}
     */
    public AssertRace(String... a) {
        if (a.length > 1) {
            throw new IllegalArgumentException(
                    "assert-race: expected at most one argument, got " + String.join(",", a));
        }
        variant = a.length == 0 ? "" : a[0];
        if (!List.of("", "invisible", "main").contains(variant)) {
            throw new IllegalArgumentException("assert-race: unknown variant " + variant);
        }
    }

    @Override
    public String programName() {
        return "assert-race";
    }

    @Override
    public String size() {
        return variant.isEmpty() ? "plain" : variant;
    }

    @Override
    public CommunicationModel model() {
        return CommunicationModel.P2P;
    }

    @Override
    public List<String> rolesInSpawnOrder() {
        List<String> r = new ArrayList<>();
        if (variant.equals("invisible")) {
            r.add("o");
        }
        r.addAll(List.of("r", "s1", "s2"));
        return r;
    }

    @Override
    public List<String> visibleRoles() {
        return variant.equals("invisible") ? List.of("o", "s1", "s2") : List.of("r", "s1", "s2");
    }

    @Override
    public void run() {
        CommunicationModel m = CommunicationModel.P2P;
        MpProcess.Handle observer = variant.equals("invisible")
                ? MpProcess.spawn("o", () -> Channel.recv(m, Msg.class)) : null;
        Tid oTid = observer == null ? null : observer.tid();
        AtomicLong firstSeen = new AtomicLong(-1);
        MpProcess.Handle r = MpProcess.spawn("r", () -> {
            Msg first = Channel.recv(m, Msg.class);
            Channel.recv(m, Msg.class);
            switch (variant) {
                case "invisible" -> {
                    Channel.send(m, oTid, first);
                    JmcAssert.check(first.v() == 1, MESSAGE);
                }
                case "main" -> firstSeen.set(first.v());
                default -> JmcAssert.check(first.v() == 1, MESSAGE);
            }
        });
        Tid rTid = r.tid();
        MpProcess.Handle s1 = MpProcess.spawn("s1", () -> Channel.send(m, rTid, new Msg(1)));
        MpProcess.Handle s2 = MpProcess.spawn("s2", () -> Channel.send(m, rTid, new Msg(2)));
        s1.await();
        s2.await();
        r.await();
        if (variant.equals("main")) {
            JmcAssert.check(firstSeen.get() == 1, MESSAGE);
        }
        if (observer != null) {
            observer.await();
        }
    }

    @Override
    public String toString() {
        return "AssertRace(" + variant + ")";
    }
}
