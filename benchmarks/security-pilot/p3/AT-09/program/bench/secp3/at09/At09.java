package bench.secp3.at09;

import bench.secp3.at09.Msgs.Bye;
import bench.secp3.at09.Msgs.End;
import bench.secp3.at09.Msgs.Event;
import bench.secp3.at09.Msgs.Item;
import bench.secp3.at09.Msgs.SubErr;
import bench.secp3.at09.Msgs.Subscribe;
import bench.secp3.at09.Msgs.TaskItem;
import org.mpi_sws.jmc.api.mp.Channel;
import org.mpi_sws.jmc.api.mp.MpProcess;
import org.mpi_sws.jmc.api.mp.Visibility;
import org.mpi_sws.jmc.mp.cli.MpProgram;
import org.mpi_sws.jmc.mp.events.CommunicationModel;
import org.mpi_sws.jmc.mp.events.MpMessage;
import org.mpi_sws.jmc.mp.events.Tid;

import java.util.ArrayList;
import java.util.List;

/**
 * P3 row AT-09 (catalogue AT-09, Agent-L5 audit completeness; the shape of a2a-java issue #1370): an event committed between the subscribe's
 * snapshot read and its tap reaches neither the snapshot nor the stream. Model p2p.
 *
 * <p>ARGS {@code <side>,<mode>,<events>,<ending>,<k>}:
 * <ul>
 *   <li>side: {@code spec} ({@link SpecServer}), {@code port} (a2a-java 3f321f1c, {@link PortJava}), {@code portfix}
 *       (the port with PR #1371's per-task lock, a2a-java 32e658d4);</li>
 *   <li>mode: {@code plain} (no monitor; export), {@code assert} (assertion monitor; {@code count
 *       --assertions-as-err}), {@code verdict} (the monitor is visible and sends {@code Verdict(ok)}; export);</li>
 *   <li>events: the number of task events the agent publishes (1 or 2);</li>
 *   <li>ending: {@code open} (every event a non-final artifact update; the task stays non-terminal) or {@code final}
 *       (the last event is a final status update: the subscribe of a terminal task is refused and a stream ends after
 *       its final item; for AT-02's reuse);</li>
 *   <li>k: the adversary's step bound K (at most {@link Notes#MAX_REQ}).</li>
 * </ul>
 *
 * <p>Roles: {@code agent} (hidden; the executor publishing t1's events), {@code observer} (the adversary process:
 * principal Observer, an authorised reader of t1; one capability, a {@code call} action named "observe" =
 * SubscribeToTask of a task id in its knowledge (not the adversary API's {@code observe(C)} copy construct: no message
 * copies), K0 = {t1}, K steps, always waits for the stream's first item; then Bye, then reads each opened stream to
 * its end), the spec's {@code server}, or the port's {@code handler}, {@code tstore}, {@code bus}, {@code mainq} and,
 * in portfix, {@code lock} (hidden); {@code monitor} (modes assert, verdict). Visible: {@code observer}, and
 * {@code monitor} in verdict mode.
 */
public final class At09 implements MpProgram {

    private static final CommunicationModel M = CommunicationModel.P2P;

    private final String side;
    private final Notes.Mode mode;
    private final int events;
    private final boolean finalEnding;
    private final int k;

    /** Default: the port, plain, one event, open, K = 2. */
    public At09() {
        this("port", "plain", "1", "open", "2");
    }

    /**
     * @param a side, mode, events, ending, k
     */
    public At09(String... a) {
        if (a.length != 5) {
            throw new IllegalArgumentException("usage: <spec|port|portfix>,<plain|assert|verdict>,<events>,<open|final>,<k>");
        }
        side = a[0];
        if (!List.of("spec", "port", "portfix").contains(side)) {
            throw new IllegalArgumentException("side: " + side);
        }
        mode = Notes.Mode.valueOf(a[1].toUpperCase());
        events = Integer.parseInt(a[2]);
        if (!List.of("open", "final").contains(a[3])) {
            throw new IllegalArgumentException("ending: " + a[3]);
        }
        finalEnding = a[3].equals("final");
        k = Integer.parseInt(a[4]);
        if (events < 1 || events > 8 || k < 0 || k > Notes.MAX_REQ) {
            throw new IllegalArgumentException("events in 1..8, k in 0.." + Notes.MAX_REQ);
        }
    }

    @Override
    public String programName() {
        return "secp3-at09";
    }

    @Override
    public String size() {
        return mode.name().toLowerCase() + ",ev" + events + "," + (finalEnding ? "final" : "open") + ",k" + k;
    }

    @Override
    public CommunicationModel model() {
        return M;
    }

    private boolean fixed() {
        return side.equals("portfix");
    }

    @Override
    public List<String> rolesInSpawnOrder() {
        List<String> r = new ArrayList<>(List.of("agent", "observer"));
        if (side.equals("spec")) {
            r.add("server");
        } else {
            r.addAll(List.of("handler", "tstore", "bus", "mainq"));
            if (fixed()) {
                r.add("lock");
            }
        }
        if (mode != Notes.Mode.PLAIN) {
            r.add("monitor");
        }
        return r;
    }

    @Override
    public List<String> visibleRoles() {
        return mode == Notes.Mode.VERDICT ? List.of("observer", "monitor") : List.of("observer");
    }

    @Override
    public void run() {
        boolean spec = side.equals("spec");
        boolean notes = mode != Notes.Mode.PLAIN;
        boolean visFin = mode == Notes.Mode.VERDICT;
        MpProcess.Pending monitor = notes ? MpProcess.create("monitor") : null;
        MpProcess.Pending agent = MpProcess.create("agent");
        MpProcess.Pending observer = MpProcess.create("observer");
        MpProcess.Pending server = spec ? MpProcess.create("server") : null;
        MpProcess.Pending handler = spec ? null : MpProcess.create("handler");
        MpProcess.Pending tstore = spec ? null : MpProcess.create("tstore");
        MpProcess.Pending bus = spec ? null : MpProcess.create("bus");
        MpProcess.Pending mainq = spec ? null : MpProcess.create("mainq");
        MpProcess.Pending lock = fixed() ? MpProcess.create("lock") : null;
        Tid mon = notes ? monitor.tid() : null;
        Tid front = spec ? server.tid() : handler.tid();     // where the observer's requests go
        Tid sink = spec ? server.tid() : bus.tid();          // where the agent's events go
        Tid obs = observer.tid();
        List<MpProcess.Handle> all = new ArrayList<>();
        if (notes) {
            Tid self = mon;
            int notifiers = spec ? 1 : 3;
            all.add(monitor.start(() -> Notes.monitor(mode, notifiers, 1, self)));
        }
        all.add(agent.start(() -> {
            for (int ev = 1; ev <= events; ev++) {
                Channel.send(M, sink, new Event(ev, finalEnding && ev == events));
            }
        }));
        all.add(observer.start(() -> {
            List<Integer> opened = new ArrayList<>();
            int[] next = {1};
            Adv.Adversary adv = Adv.Adversary.of(new Adv.Principal("Observer"), k,
                    Adv.Knowledge.seed(List.of(Msgs.TASK), List.of()), true);
            adv.with(Adv.call("observe", kn -> kn.has(Adv.Type.TASK), kn -> {
                int req = next[0]++;
                String t = kn.pick(Adv.Type.TASK);
                Channel.send(M, front, new Subscribe(req, t));
                MpMessage first = Channel.recv(M, x -> (x instanceof TaskItem ti && ti.req() == req)
                        || (x instanceof SubErr se && se.req() == req));
                if (first instanceof TaskItem ti) {
                    kn.learn(Adv.Type.TASK, ti.task());                  // learn
                    if (!ti.fin()) {                                     // a terminal Task ends its stream (a2a-rs)
                        opened.add(req);
                    }
                }
            }));
            adv.run();
            Channel.send(M, front, new Bye());
            // Read the open streams to their ends, in arrival order (after Bye only the stream source sends to the
            // observer: mainq, or the spec server), as the Rust twin does.
            List<Integer> live = new ArrayList<>(opened);
            while (!live.isEmpty()) {
                MpMessage msg = Channel.recv(M, x -> x instanceof Item || x instanceof End);
                if (msg instanceof End e) {
                    live.remove(Integer.valueOf(e.req()));
                } else if (msg instanceof Item i && i.fin()) {
                    live.remove(Integer.valueOf(i.req()));
                }
            }
            if (visFin) {
                Channel.send(M, Visibility.INVISIBLE, mon, new Notes.NVisFin());
            }
        }));
        if (spec) {
            all.add(server.start(() -> SpecServer.run(events, obs, new Notes.Notifier(0, mon))));
        } else {
            Tid hd = handler.tid();
            Tid ts = tstore.tid();
            Tid bu = bus.tid();
            Tid mq = mainq.tid();
            Tid lk = fixed() ? lock.tid() : null;
            all.add(handler.start(() -> PortJava.handler(obs, ts, mq, lk, new Notes.Notifier(1, mon))));
            all.add(tstore.start(() -> PortJava.tstore(bu, hd, new Notes.Notifier(0, mon))));
            all.add(bus.start(() -> PortJava.bus(events, ts, mq, lk)));
            all.add(mainq.start(() -> PortJava.mainq(bu, hd, obs, new Notes.Notifier(2, mon))));
            if (fixed()) {
                all.add(lock.start(() -> PortJava.lock(bu, hd)));
            }
        }
        for (MpProcess.Handle h : all) {
            h.await();
        }
    }

    @Override
    public String toString() {
        return "At09(" + side + "," + size() + ")";
    }
}
