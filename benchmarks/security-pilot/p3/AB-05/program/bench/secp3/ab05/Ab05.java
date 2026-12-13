package bench.secp3.ab05;

import bench.secp3.ab05.Msgs.Bye;
import bench.secp3.ab05.Msgs.End;
import bench.secp3.ab05.Msgs.Event;
import bench.secp3.ab05.Msgs.Item;
import bench.secp3.ab05.Msgs.SubErr;
import bench.secp3.ab05.Msgs.Subscribe;
import bench.secp3.ab05.Msgs.TaskItem;
import org.mpi_sws.jmc.api.mp.Channel;
import org.mpi_sws.jmc.api.mp.MpProcess;
import org.mpi_sws.jmc.mp.cli.MpProgram;
import org.mpi_sws.jmc.mp.events.CommunicationModel;
import org.mpi_sws.jmc.mp.events.MpMessage;
import org.mpi_sws.jmc.mp.events.Tid;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * P3 row AB-05 (catalogue AB-05, A2ABreak #5 "Artifact Chunk Integrity Gap"): the subscriber's assembled artifact
 * must equal the executor's chunks c1..cn, each exactly once, in order. Model p2p. Adapted from P3 AT-09's At09.java
 * (benchmarks/security-pilot/p3/AT-09/program/bench/secp3/at09/At09.java): chunk payloads, the client's artifact
 * assembly, AB-05's notes, and the disconnect clients.
 *
 * <p>ARGS {@code <side>,<mode>,<chunks>,<k>,<client>}:
 * <ul>
 *   <li>side: {@code spec} ({@link SpecServer}), {@code port} (a2a-java 3f321f1c, {@link PortJava}), {@code portfix}
 *       (the port with a2aproject/a2a-java#1371's per-task lock, a2a-java 32e658d4);</li>
 *   <li>mode: {@code plain}, {@code assert}, {@code aloss}, {@code adup}, {@code verdict} ({@link Notes.Mode});</li>
 *   <li>chunks: n, the number of chunks the executor emits (1..8);</li>
 *   <li>k: the adversary's step bound K (at most {@link Notes#MAX_REQ});</li>
 *   <li>client: {@code live} (the main cell: no disconnect; every subscription has its own tracker and the property
 *       is checked per opened stream), {@code discsnap} or {@code disckeep} (the disconnect variant, our harness;
 *       the catalogue attributes a disconnect to A2ABreak #5: one client that subscribes, may disconnect and resubscribe; {@code discsnap} takes the resubscription's
 *       Task as its artifact, as a2a-java's client does (a new ClientTaskManager per subscribeToTask), {@code disckeep}
 *       starts from its first subscription's Task, keeps the chunks it assembled before the disconnect and ignores the
 *       resubscription's Task; our harness, not an SDK client).</li>
 * </ul>
 *
 * <p>Roles: {@code agent} (hidden; the executor publishing c1..cn; notifier 0), {@code observer} (the adversary
 * process: principal Subscriber, an authorised reader of t1; notifier 1), the spec's {@code server} or the port's
 * {@code handler}, {@code tstore}, {@code bus}, {@code mainq} and, in portfix, {@code lock} (hidden); {@code monitor}
 * (modes other than plain). Visible: {@code observer}, and {@code monitor} in verdict mode.
 *
 * <p>The adversary (ADVERSARY-API.md rev 3, user-space cut {@link Adv}): K0 = {t1}, K steps, always waits for a
 * subscribe's first item. Capability: delay/reorder only, i.e. none beyond being a compliant subscriber whose calls
 * the scheduler interleaves freely with the executor's chunks; no inject, no disconnect in {@code live}. Actions:
 * {@code live}: "observe" (SubscribeToTask of a task id in K; it learns the task id). Disconnect clients:
 * "observe" (enabled while K holds no stream id; learns the stream id) and "resume" (enabled when K holds a stream
 * id: reads the items of its current stream that have arrived, with non-blocking receives (every prefix is
 * explored), then disconnects from it, i.e. ignores its later items, and subscribes again). The server's handling
 * of the disconnect is not modelled (its later items reach the observer and are dropped there).
 *
 * <p>The client (harness, identical on every side): a2a-java's (client/base/.../Client.java:615-625 at 3f321f1c: a
 * new ClientTaskManager per subscription; :679-690 getClientEvent; CTM:45-51 a Task sets the current task; CTM:89-106
 * an artifact update applies Utils.appendArtifactToTask, {@link Msgs#appendArtifact}).
 */
public final class Ab05 implements MpProgram {

    private static final CommunicationModel M = CommunicationModel.P2P;

    private final String side;
    private final Notes.Mode mode;
    private final int events;
    private final int k;
    private final String client;

    /** Default: the port, plain, two chunks, K = 2, live. */
    public Ab05() {
        this("port", "plain", "2", "2", "live");
    }

    /**
     * @param a side, mode, chunks, k, client
     */
    public Ab05(String... a) {
        if (a.length != 5) {
            throw new IllegalArgumentException(
                    "usage: <spec|port|portfix>,<plain|assert|aloss|adup|verdict>,<chunks>,<k>,<live|discsnap|disckeep>");
        }
        side = a[0];
        if (!List.of("spec", "port", "portfix").contains(side)) {
            throw new IllegalArgumentException("side: " + side);
        }
        mode = Notes.Mode.valueOf(a[1].toUpperCase());
        events = Integer.parseInt(a[2]);
        k = Integer.parseInt(a[3]);
        client = a[4];
        if (!List.of("live", "discsnap", "disckeep").contains(client)) {
            throw new IllegalArgumentException("client: " + client);
        }
        if (events < 1 || events > 8 || k < 0 || k > Notes.MAX_REQ) {
            throw new IllegalArgumentException("chunks in 1..8, k in 0.." + Notes.MAX_REQ);
        }
    }

    @Override
    public String programName() {
        return "secp3-ab05";
    }

    @Override
    public String size() {
        return mode.name().toLowerCase() + ",c" + events + ",k" + k + "," + client;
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

    /** The subscriber (adversary process). */
    private void observer(Tid front, Notes.Notifier nt) {
        boolean live = client.equals("live");
        boolean keep = client.equals("disckeep");
        List<Integer> opened = new ArrayList<>();          // every stream opened, in order
        Map<Integer, Long> art = new HashMap<>();          // live: each stream's tracker (a1's parts code)
        long[] mine = {0};                                 // disconnect clients: the one client's a1
        int[] current = {-1};                              // disconnect clients: the stream it reads
        int[] next = {1};
        Adv.Adversary adv = Adv.Adversary.of(new Adv.Principal("Subscriber"), k,
                Adv.Knowledge.seed(List.of(Msgs.TASK), List.of()), true);
        // SubscribeToTask: the call and its first item (the Task); returns the request id, or -1 if refused.
        java.util.function.Function<Adv.Knowledge, Integer> subscribe = kn -> {
            int req = next[0]++;
            String t = kn.pick(Adv.Type.TASK);
            Channel.send(M, front, new Subscribe(req, t));
            MpMessage first = Channel.recv(M, x -> (x instanceof TaskItem ti && ti.req() == req)
                    || (x instanceof SubErr se && se.req() == req));
            if (first instanceof TaskItem ti) {
                kn.learn(Adv.Type.TASK, ti.task());                          // learn
                kn.learn(Adv.Type.STREAM, Integer.toString(req));            // learn the stream id
                opened.add(req);
                if (live) {
                    art.put(req, ti.parts());                                // CTM:45-51 (a new tracker)
                } else if (!keep || opened.size() == 1) {
                    mine[0] = ti.parts();                                    // discsnap: the new tracker's Task;
                }                                                            // disckeep: only the first Task
                return req;
            }
            return -1;
        };
        if (live) {
            adv.with(Adv.call("observe", kn -> kn.has(Adv.Type.TASK), kn -> subscribe.apply(kn)));
        } else {
            adv.with(Adv.call("observe", kn -> kn.has(Adv.Type.TASK) && !kn.has(Adv.Type.STREAM),
                    kn -> current[0] = subscribe.apply(kn)));
            adv.with(Adv.call("resume", kn -> kn.has(Adv.Type.STREAM), kn -> {
                kn.pick(Adv.Type.STREAM);                                    // K = 2: the one stream id
                int cur = current[0];
                while (cur > 0) {                                            // the items that have arrived
                    Optional<MpMessage> o = Channel.tryRecv(M, x -> x instanceof Item i && i.req() == cur);
                    if (o.isEmpty()) {
                        break;
                    }
                    Item i = (Item) o.get();
                    mine[0] = Msgs.appendArtifact(mine[0], i.ev(), i.append()); // CTM:89-106
                }
                current[0] = subscribe.apply(kn);                            // disconnect, then resubscribe
            }));
        }
        adv.run();
        Channel.send(M, front, new Bye());
        // Read the open streams to their ends, in arrival order (after Bye only the stream source sends to the
        // observer: mainq, or the spec server). Disconnect clients drop the items of a stream they left.
        List<Integer> liveStreams = new ArrayList<>(opened);
        while (!liveStreams.isEmpty()) {
            MpMessage msg = Channel.recv(M, x -> x instanceof Item || x instanceof End);
            if (msg instanceof End e) {
                liveStreams.remove(Integer.valueOf(e.req()));
            } else if (msg instanceof Item i) {
                if (live) {
                    art.put(i.req(), Msgs.appendArtifact(art.get(i.req()), i.ev(), i.append())); // CTM:89-106
                } else if (i.req() == current[0]) {
                    mine[0] = Msgs.appendArtifact(mine[0], i.ev(), i.append());
                }
            }
        }
        if (live) {
            for (int r : opened) {
                nt.assembled(r, art.get(r));
            }
        } else if (!opened.isEmpty()) {
            nt.assembled(0, mine[0]);
        }
        nt.fin();
    }

    @Override
    public void run() {
        boolean spec = side.equals("spec");
        boolean notes = mode != Notes.Mode.PLAIN;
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
            all.add(monitor.start(() -> Notes.monitor(mode, self)));
        }
        Notes.Notifier agentNt = new Notes.Notifier(0, mon);
        all.add(agent.start(() -> {
            for (int ev = 1; ev <= events; ev++) {
                agentNt.sent(ev);                                            // before the event is exposed
                Channel.send(M, sink, new Event(ev, ev > 1));               // c1 creates a1, c2.. append
            }
            agentNt.fin();
        }));
        Notes.Notifier obsNt = new Notes.Notifier(1, mon);
        all.add(observer.start(() -> observer(front, obsNt)));
        if (spec) {
            all.add(server.start(() -> SpecServer.run(events, obs)));
        } else {
            Tid hd = handler.tid();
            Tid ts = tstore.tid();
            Tid bu = bus.tid();
            Tid mq = mainq.tid();
            Tid lk = fixed() ? lock.tid() : null;
            all.add(handler.start(() -> PortJava.handler(obs, ts, mq, lk)));
            all.add(tstore.start(() -> PortJava.tstore(bu, hd)));
            all.add(bus.start(() -> PortJava.bus(events, ts, mq, lk)));
            all.add(mainq.start(() -> PortJava.mainq(bu, hd, obs)));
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
        return "Ab05(" + side + "," + size() + ")";
    }
}
