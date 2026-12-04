package bench.p3.at01;

import org.mpi_sws.jmc.api.mp.MpProcess;
import org.mpi_sws.jmc.mp.cli.MpProgram;
import org.mpi_sws.jmc.mp.events.CommunicationModel;
import org.mpi_sws.jmc.mp.events.Tid;

import java.util.ArrayList;
import java.util.List;

/**
 * P3 row AT-01, java-sdk form (catalogue AT-01, "every written frame parses as one message"; concurrent variant: a
 * close interleaved with a multi-chunk write tears a frame): java-sdk's stdio server transport (modern stack,
 * 779893c0), its writer thread against the transport's close and the host's exit, at the byte level (each stdout
 * line as two chunks). Model p2p. Copied from P3 AT-05's {@code At05} and rewired: the
 * completion goes to the host, the host exits, the monitor watches the chunks.
 *
 * <p>ARGS {@code <side>,<mode>[,k<K>][,p<P>][,nc][,nd]} ({@code nc}: no {@code close} capability, {@code nd}: no
 * {@code delay} capability; see Client):
 * <ul>
 *   <li>side: {@code spec} ({@link SpecServer}), {@code port} ({@link PortJava} at the pin), {@code portfix} (the
 *       port with the unbounded fix), {@code portfixb} (the bounded fix, with a {@code timer});</li>
 *   <li>mode: {@code plain} (no monitor; export), {@code assert} (assertion monitor; {@code count
 *       --assertions-as-err}), {@code verdict} (visible monitor, {@code Verdict(ok)}; export);</li>
 *   <li>K: the adversary's step bound (default 2); P: the tool's progress notifications before it waits for the
 *       release (default 1).</li>
 * </ul>
 *
 * <p>Roles: {@code client} (the adversary, visible), {@code host}, {@code tool}, {@code out}; the spec's
 * {@code server}, or the port's {@code reader}, {@code state}, {@code sub}, {@code writer}, {@code cleaner};
 * {@code monitor} (modes assert, verdict; visible in verdict).
 */
public final class At01 implements MpProgram {

    private static final CommunicationModel M = CommunicationModel.P2P;

    private final String side;
    private final Notes.Mode mode;
    private int k = 2;
    private int p = 1;
    private boolean canClose = true;
    private boolean canDelay = true;

    /** Default: the port, plain. */
    public At01() {
        this("port", "plain");
    }

    /**
     * @param a side, mode, then optional k&lt;K&gt;, p&lt;P&gt;
     */
    public At01(String... a) {
        if (a.length < 2) {
            throw new IllegalArgumentException(
                    "usage: <spec|port|portfix|portfixb>,<plain|assert|verdict>[,k<K>][,p<P>][,nc][,nd]");
        }
        side = a[0];
        if (!List.of("spec", "port", "portfix", "portfixb").contains(side)) {
            throw new IllegalArgumentException("side: " + side);
        }
        mode = Notes.Mode.valueOf(a[1].toUpperCase());
        for (int i = 2; i < a.length; i++) {
            if (a[i].startsWith("k")) {
                k = Integer.parseInt(a[i].substring(1));
            } else if (a[i].equals("nc")) {
                canClose = false;
            } else if (a[i].equals("nd")) {
                canDelay = false;
            } else if (a[i].startsWith("p")) {
                p = Integer.parseInt(a[i].substring(1));
            } else {
                throw new IllegalArgumentException("option: " + a[i]);
            }
        }
    }

    @Override
    public String programName() {
        return "p3-at01-javasdk";
    }

    @Override
    public String size() {
        return mode.name().toLowerCase() + ",k" + k + ",p" + p + (canClose ? "" : ",nc") + (canDelay ? "" : ",nd");
    }

    @Override
    public CommunicationModel model() {
        return M;
    }

    @Override
    public List<String> rolesInSpawnOrder() {
        List<String> r = new ArrayList<>(List.of("client", "host", "tool", "out"));
        r.addAll(side.equals("spec") ? List.of("server") : List.of("reader", "state", "sub", "writer", "cleaner"));
        if (side.equals("portfixb")) {
            r.add("timer");
        }
        if (mode != Notes.Mode.PLAIN) {
            r.add("monitor");
        }
        return r;
    }

    @Override
    public List<String> visibleRoles() {
        return mode == Notes.Mode.VERDICT ? List.of("client", "monitor") : List.of("client");
    }

    @Override
    public void run() {
        boolean spec = side.equals("spec");
        boolean fixed = side.startsWith("portfix");
        boolean bounded = side.equals("portfixb");
        boolean notes = mode != Notes.Mode.PLAIN;
        MpProcess.Pending monitor = notes ? MpProcess.create("monitor") : null;
        MpProcess.Pending client = MpProcess.create("client");
        MpProcess.Pending host = MpProcess.create("host");
        MpProcess.Pending tool = MpProcess.create("tool");
        MpProcess.Pending out = MpProcess.create("out");
        MpProcess.Pending server = spec ? MpProcess.create("server") : null;
        MpProcess.Pending reader = spec ? null : MpProcess.create("reader");
        MpProcess.Pending state = spec ? null : MpProcess.create("state");
        MpProcess.Pending sub = spec ? null : MpProcess.create("sub");
        MpProcess.Pending writer = spec ? null : MpProcess.create("writer");
        MpProcess.Pending cleaner = spec ? null : MpProcess.create("cleaner");
        MpProcess.Pending timer = bounded ? MpProcess.create("timer") : null;
        Tid mon = notes ? monitor.tid() : null;
        Tid cl = client.tid();
        Tid ho = host.tid();
        Tid to = tool.tid();
        Tid ou = out.tid();
        Tid front = spec ? server.tid() : reader.tid();
        Tid sink = spec ? server.tid() : sub.tid();
        Tid outWriter = spec ? server.tid() : writer.tid();
        List<MpProcess.Handle> all = new ArrayList<>();
        if (notes) {
            all.add(monitor.start(() -> Notes.monitor(mode, ou, mon)));
        }
        Tid visMon = mode == Notes.Mode.VERDICT ? mon : null;
        int kk = k;
        int pp = p;
        boolean cc = canClose;
        boolean cd = canDelay;
        all.add(client.start(() -> Client.run(front, ho, to, ou, kk, cc, cd, visMon)));
        all.add(tool.start(() -> Env.tool(sink, pp)));
        all.add(out.start(() -> Env.out(cl, outWriter, new Notes.Notifier(Notes.OUT, mon))));
        if (spec) {
            all.add(host.start(() -> SpecServer.host(front, ou)));
            all.add(server.start(() -> SpecServer.run(ho, to, ou)));
        } else {
            Tid rd = reader.tid();
            Tid st = state.tid();
            Tid sb = sub.tid();
            Tid wr = writer.tid();
            Tid cn = cleaner.tid();
            all.add(host.start(() -> PortJava.host(st, cn, ou)));
            all.add(reader.start(() -> PortJava.reader(st, to, cn)));
            all.add(state.start(() -> PortJava.state(rd, sb, wr, ho, cn)));
            all.add(sub.start(() -> PortJava.sub(st, to)));
            Tid tm = bounded ? timer.tid() : null;
            all.add(writer.start(() -> PortJava.writer(st, ou, cn, fixed, bounded)));
            all.add(cleaner.start(() -> PortJava.cleaner(st, ho, fixed, tm)));
            if (bounded) {
                all.add(timer.start(() -> PortJava.timer(cn)));
            }
        }
        for (MpProcess.Handle h : all) {
            h.await();
        }
    }

    @Override
    public String toString() {
        return "At01(" + side + "," + size() + ")";
    }
}
