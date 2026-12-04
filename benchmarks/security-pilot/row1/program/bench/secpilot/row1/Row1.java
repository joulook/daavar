package bench.secpilot.row1;

import bench.secpilot.row1.Msgs.Bye;
import bench.secpilot.row1.Msgs.Close;
import bench.secpilot.row1.Msgs.DeleteOk;
import bench.secpilot.row1.Msgs.DeleteReq;
import bench.secpilot.row1.Msgs.Event;
import bench.secpilot.row1.Msgs.Post;
import bench.secpilot.row1.Msgs.PostResp;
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
 * Pilot row 1 (catalogue AB-04 / AT-05): a push notification sent to a webhook after its configuration was deleted.
 * Model p2p.
 *
 * <p>ARGS {@code <side>,<mode>,<events>,<reading>,<k>}:
 * <ul>
 *   <li>side: {@code spec} ({@link SpecServer}), {@code port} (a2a-java 3f321f1c, {@link PortJava}), {@code portfix}
 *       (the port with the per-task lock fix);</li>
 *   <li>mode: {@code plain} (no monitor, no notes; export), {@code assert} (assertion monitor; {@code count
 *       --assertions-as-err}), {@code verdict} (the monitor is visible and sends {@code Verdict(ok)}; export);</li>
 *   <li>events: the number of task events the agent publishes (1 or 2);</li>
 *   <li>reading: {@code commit} (Revoke at the removal) or {@code ack} (Revoke at the confirmation); the spec
 *       server does both in one step, so the reading changes the port only;</li>
 *   <li>k: the adversary's step bound K.</li>
 * </ul>
 *
 * <p>Roles: {@code agent} (hidden; the executor whose events reach the push path through the event bus),
 * {@code owner} (the adversary process: principal {@code Owner}, owns t1 and both configurations; capability
 * {@code del}: DeleteTaskPushNotificationConfig of a configuration id in its knowledge; K0 = {t1, c1, c2}; always
 * waits for the confirmation; its revocations' timing against the pushes is the exploration's), {@code hook1},
 * {@code hook2} (the webhooks of principals P1, P2: answer every POST with 2xx until {@code Close}); the spec's
 * {@code server}, or the port's {@code handler}, {@code store}, {@code pusher}, {@code disp1}, {@code disp2} (hidden); {@code monitor} (modes
 * assert, verdict). Visible: {@code owner}, {@code hook1}, {@code hook2}, and {@code monitor} in verdict mode.
 */
public final class Row1 implements MpProgram {

    private static final CommunicationModel M = CommunicationModel.P2P;

    private final String side;
    private final Notes.Mode mode;
    private final int events;
    private final boolean ackReading;
    private final int k;

    /** Default: the port, plain, one event, commit reading, K = 2. */
    public Row1() {
        this("port", "plain", "1", "commit", "2");
    }

    /**
     * @param a side, mode, events, reading, k
     */
    public Row1(String... a) {
        if (a.length != 5) {
            throw new IllegalArgumentException("usage: <spec|port|portfix>,<plain|assert|verdict>,<events>,<commit|ack>,<k>");
        }
        side = a[0];
        if (!List.of("spec", "port", "portfix").contains(side)) {
            throw new IllegalArgumentException("side: " + side);
        }
        mode = Notes.Mode.valueOf(a[1].toUpperCase());
        events = Integer.parseInt(a[2]);
        if (!List.of("commit", "ack").contains(a[3])) {
            throw new IllegalArgumentException("reading: " + a[3]);
        }
        ackReading = a[3].equals("ack");
        k = Integer.parseInt(a[4]);
    }

    @Override
    public String programName() {
        return "secpilot-row1";
    }

    @Override
    public String size() {
        return mode.name().toLowerCase() + ",ev" + events + "," + (ackReading ? "ack" : "commit") + ",k" + k;
    }

    @Override
    public CommunicationModel model() {
        return M;
    }

    @Override
    public List<String> rolesInSpawnOrder() {
        List<String> r = new ArrayList<>(List.of("agent", "owner", "hook1", "hook2"));
        r.addAll(side.equals("spec") ? List.of("server") : List.of("handler", "store", "pusher", "disp1", "disp2"));
        if (mode != Notes.Mode.PLAIN) {
            r.add("monitor");
        }
        return r;
    }

    @Override
    public List<String> visibleRoles() {
        return mode == Notes.Mode.VERDICT ? List.of("owner", "hook1", "hook2", "monitor")
                : List.of("owner", "hook1", "hook2");
    }

    /** A webhook: answer each POST with 2xx until Close. */
    private static void hook(Tid poster, Tid monitor, boolean visFin) {
        while (true) {
            MpMessage msg = Channel.recv(M);
            if (msg instanceof Post) {
                Channel.send(M, poster, new PostResp());   // to the POST's sender: the spec server or the pusher
            } else if (msg instanceof Close) {
                break;
            } else {
                throw new IllegalStateException("hook: unexpected " + msg);
            }
        }
        if (visFin) {
            Channel.send(M, Visibility.INVISIBLE, monitor, new Notes.NVisFin());
        }
    }

    @Override
    public void run() {
        boolean spec = side.equals("spec");
        boolean notes = mode != Notes.Mode.PLAIN;
        boolean visFin = mode == Notes.Mode.VERDICT;
        MpProcess.Pending monitor = notes ? MpProcess.create("monitor") : null;
        MpProcess.Pending agent = MpProcess.create("agent");
        MpProcess.Pending owner = MpProcess.create("owner");
        MpProcess.Pending hook1 = MpProcess.create("hook1");
        MpProcess.Pending hook2 = MpProcess.create("hook2");
        MpProcess.Pending server = spec ? MpProcess.create("server") : null;
        MpProcess.Pending handler = spec ? null : MpProcess.create("handler");
        MpProcess.Pending store = spec ? null : MpProcess.create("store");
        MpProcess.Pending pusher = spec ? null : MpProcess.create("pusher");
        MpProcess.Pending disp1 = spec ? null : MpProcess.create("disp1");
        MpProcess.Pending disp2 = spec ? null : MpProcess.create("disp2");
        Tid mon = notes ? monitor.tid() : null;
        Tid front = spec ? server.tid() : handler.tid();     // where the owner's requests go
        Tid events1 = spec ? server.tid() : pusher.tid();    // where the agent's events go
        Tid poster1 = spec ? server.tid() : disp1.tid();     // who POSTs to hook1
        Tid poster2 = spec ? server.tid() : disp2.tid();     // who POSTs to hook2
        Tid h1 = hook1.tid();
        Tid h2 = hook2.tid();
        Tid ownerTid = owner.tid();
        List<MpProcess.Handle> all = new ArrayList<>();
        if (notes) {
            Tid self = mon;
            int notifiers = spec ? 1 : 4;
            all.add(monitor.start(() -> Notes.monitor(mode, notifiers, 3, self)));
        }
        all.add(agent.start(() -> {
            for (int ev = 1; ev <= events; ev++) {
                Channel.send(M, events1, new Event(ev));
            }
        }));
        all.add(owner.start(() -> {
            Adv.Adversary adv = Adv.Adversary.of(new Adv.Principal("Owner"), k,
                    Adv.Knowledge.seed(List.of(Msgs.TASK), List.of(Msgs.C1, Msgs.C2)), true);
            adv.with(Adv.call("del", kn -> kn.has(Adv.Type.CONFIG) && kn.has(Adv.Type.TASK), kn -> {
                String c = kn.pick(Adv.Type.CONFIG);
                Channel.send(M, front, new DeleteReq(Msgs.TASK, c));
                DeleteOk ok = Channel.recv(M, DeleteOk.class);
                kn.learn(Adv.Type.TASK, ok.task());                              // learn
                kn.learn(Adv.Type.CONFIG, ok.config());
            }));
            adv.run();
            Channel.send(M, front, new Bye());
            if (visFin) {
                Channel.send(M, Visibility.INVISIBLE, mon, new Notes.NVisFin());
            }
        }));
        all.add(hook1.start(() -> hook(poster1, mon, visFin)));
        all.add(hook2.start(() -> hook(poster2, mon, visFin)));
        if (spec) {
            all.add(server.start(() -> SpecServer.run(events, ownerTid, h1, h2,
                    new Notes.Clock(Notes.STORE, mon))));
        } else {
            boolean fixed = side.equals("portfix");
            Tid st = store.tid();
            Tid hd = handler.tid();
            Tid pu = pusher.tid();
            Tid d1 = disp1.tid();
            Tid d2 = disp2.tid();
            all.add(handler.start(() -> PortJava.handler(ownerTid, st, ackReading, new Notes.Clock(Notes.HANDLER, mon))));
            all.add(store.start(() -> PortJava.store(hd, pu, ackReading, new Notes.Clock(Notes.STORE, mon))));
            all.add(pusher.start(() -> PortJava.pusher(events, st, d1, d2, fixed, new Notes.Clock(-1, mon))));
            all.add(disp1.start(() -> PortJava.dispatcher(pu, h1, new Notes.Clock(Notes.DISP1, mon))));
            all.add(disp2.start(() -> PortJava.dispatcher(pu, h2, new Notes.Clock(Notes.DISP2, mon))));
        }
        for (MpProcess.Handle h : all) {
            h.await();
        }
    }

    @Override
    public String toString() {
        return "Row1(" + side + "," + size() + ")";
    }
}
