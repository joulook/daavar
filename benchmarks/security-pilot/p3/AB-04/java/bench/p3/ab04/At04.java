package bench.p3.ab04;

import bench.p3.ab04.Msgs.Go;
import bench.p3.ab04.Msgs.RevokeOk;
import bench.p3.ab04.Msgs.Revoke;
import bench.p3.ab04.Msgs.Bye;
import bench.p3.ab04.Msgs.End;
import bench.p3.ab04.Msgs.Event;
import bench.p3.ab04.Msgs.Item;
import bench.p3.ab04.Msgs.SubErr;
import bench.p3.ab04.Msgs.Subscribe;
import bench.p3.ab04.Msgs.TaskItem;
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
 * Catalogue row AB-04 (SSE post-revocation leakage), SSE form, a2a-java 3f321f1c. Copied from p3/AT-02
 * ({@code program/bench/secp3/at02/At02.java}, itself AT-09's); changed: package, class and program names, the
 * schedule argument, the processes {@code acl} (the authorization provider's grant) and {@code revoker} (the
 * application that revokes the observer), the ordered monitor (Notes.java, AT-05's acknowledged notes), the spec
 * variant {@code close} (ours); the fixed form {@code portfix} of AT-02 is not offered (no fix for an absent feature).
 *
 * <p>ARGS {@code <side>,<mode>,<events>,final,<k>,<sched>}:
 * <ul>
 *   <li>side: {@code spec} ({@link SpecServer}, the text's reading), {@code close} (the spec with our close-on-revoke
 *       variant), {@code port} (a2a-java 3f321f1c, {@link PortJava});</li>
 *   <li>mode: {@code plain} (no monitor; export), {@code assert} ({@code count --assertions-as-err}), {@code verdict}
 *       (visible {@code Verdict(ok)}; export);</li>
 *   <li>events: the number of task events the agent publishes (1..8); the last one is final (AT-02's ending
 *       {@code final}; the only ending offered here);</li>
 *   <li>k: the adversary's step bound K (at most {@link Notes#MAX_REQ});</li>
 *   <li>sched: {@code conc} (the revocation concurrent with everything) or {@code seq} (the revoker waits until the
 *       observer has read every opened stream to its end).</li>
 * </ul>
 * Further switches (README "Split and second client"; they leave the forms above unchanged): modes {@code late},
 * {@code prod}, {@code split} (one {@code AB04-TALLY} line per execution, no assertion; {@code count} runs); an
 * optional seventh argument {@code keep} (a second client whose access is kept, with its own stream, open at the
 * start; tally modes only); side {@code closeall} (ours, a control: the spec whose revocation ends every stream).
 *
 * <p>Roles: {@code agent} (hidden; the executor publishing t1's events), {@code observer} (the adversary process:
 * principal Observer, granted read access to t1 at the start; capability {@code observe} = SubscribeToTask of a task
 * id in its knowledge, K0 = {t1}, K steps, always waits for the stream's first item or the refusal; then Bye; then
 * reads each opened stream to its end), {@code revoker} (hidden; the application revoking the observer's access to
 * t1 once), the spec's {@code server}, or the port's {@code handler}, {@code tstore}, {@code bus}, {@code mainq},
 * {@code acl}, {@code writer1..writerK} (hidden; stream emission apart from the enqueue); {@code monitor} (modes assert, verdict). Visible: {@code observer}, and {@code monitor} in
 * verdict mode.
 */
public final class At04 implements MpProgram {

    private static final CommunicationModel M = CommunicationModel.P2P;

    private final String side;
    private final Notes.Mode mode;
    private final int events;
    private final boolean finalEnding;
    private final int k;
    private final boolean seq;
    private final boolean keep;

    /** Default: the port, plain, one event, final, K = 1, conc. */
    public At04() {
        this("port", "plain", "1", "final", "1", "conc");
    }

    /**
     * @param a side, mode, events, ending, k
     */
    public At04(String... a) {
        if (a.length != 6 && !(a.length == 7 && a[6].equals("keep"))) {
            throw new IllegalArgumentException("usage: <spec|close|port|closeall>,<plain|assert|verdict|late|prod|split>,"
                    + "<events>,final,<k>,<seq|conc>[,keep]");
        }
        side = a[0];
        if (!List.of("spec", "close", "port", "closeall").contains(side)) {
            throw new IllegalArgumentException("side: " + side);
        }
        mode = Notes.Mode.valueOf(a[1].toUpperCase());
        keep = a.length == 7;
        if (keep && !mode.tally() || mode == Notes.Mode.SPLIT && !side.equals("port")) {
            throw new IllegalArgumentException("keep needs a tally mode; split is for the port only");
        }
        events = Integer.parseInt(a[2]);
        if (!a[3].equals("final")) {
            throw new IllegalArgumentException("ending: " + a[3] + " (only final)");
        }
        if (!List.of("seq", "conc").contains(a[5])) {
            throw new IllegalArgumentException("sched: " + a[5]);
        }
        seq = a[5].equals("seq");
        finalEnding = a[3].equals("final");
        k = Integer.parseInt(a[4]);
        if (events < 1 || events > 8 || k < 0 || k > Notes.MAX_REQ) {
            throw new IllegalArgumentException("events in 1..8, k in 0.." + Notes.MAX_REQ);
        }
    }

    @Override
    public String programName() {
        return "p3-ab04";
    }

    @Override
    public String size() {
        return mode.name().toLowerCase() + ",ev" + events + "," + (finalEnding ? "final" : "open") + ",k" + k
                + "," + (seq ? "seq" : "conc") + (keep ? ",keep" : "");
    }

    @Override
    public CommunicationModel model() {
        return M;
    }

    private boolean specSide() {
        return !side.equals("port");
    }

    @Override
    public List<String> rolesInSpawnOrder() {
        List<String> r = new ArrayList<>(List.of("agent", "observer", "revoker"));
        if (specSide()) {
            r.add("server");
        } else {
            r.addAll(List.of("handler", "tstore", "bus", "mainq", "acl"));
            for (int i = 1; i <= k; i++) {
                r.add("writer" + i);
            }
        }
        if (mode != Notes.Mode.PLAIN) {
            r.add("monitor");
        }
        if (keep) {
            r.add("keeper");
            if (!specSide()) {
                r.add("writerK");
            }
        }
        return r;
    }

    @Override
    public List<String> visibleRoles() {
        return mode == Notes.Mode.VERDICT ? List.of("observer", "monitor") : List.of("observer");
    }

    @Override
    public void run() {
        boolean spec = specSide();
        boolean notes = mode != Notes.Mode.PLAIN;
        boolean visFin = mode == Notes.Mode.VERDICT;
        MpProcess.Pending monitor = notes ? MpProcess.create("monitor") : null;
        MpProcess.Pending agent = MpProcess.create("agent");
        MpProcess.Pending observer = MpProcess.create("observer");
        MpProcess.Pending revoker = MpProcess.create("revoker");
        MpProcess.Pending server = spec ? MpProcess.create("server") : null;
        MpProcess.Pending handler = spec ? null : MpProcess.create("handler");
        MpProcess.Pending tstore = spec ? null : MpProcess.create("tstore");
        MpProcess.Pending bus = spec ? null : MpProcess.create("bus");
        MpProcess.Pending mainq = spec ? null : MpProcess.create("mainq");
        MpProcess.Pending acl = spec ? null : MpProcess.create("acl");
        MpProcess.Pending[] writers = new MpProcess.Pending[k + 1];
        Tid[] wt = new Tid[k + 1];
        if (!spec) {
            for (int i = 1; i <= k; i++) {
                writers[i] = MpProcess.create("writer" + i);
                wt[i] = writers[i].tid();
            }
        }
        MpProcess.Pending keeper = keep ? MpProcess.create("keeper") : null;
        MpProcess.Pending keepWriter = keep && !spec ? MpProcess.create("writerK") : null;
        int held = keep ? k + 1 : 0;                         // the second client's stream id
        Tid kt = keep ? keeper.tid() : null;
        Tid mon = notes ? monitor.tid() : null;
        Tid front = spec ? server.tid() : handler.tid();     // where the observer's requests go
        Tid sink = spec ? server.tid() : bus.tid();          // where the agent's events go
        Tid obs = observer.tid();
        Tid rev = revoker.tid();
        Tid revDst = spec ? server.tid() : acl.tid();        // where the revocation goes
        List<MpProcess.Handle> all = new ArrayList<>();
        Notes.Tally tally = mode.tally() ? new Notes.Tally(mode, keep) : null;
        int agentId = spec ? 1 : k + 1;                      // notifier ids of the tally modes' further notifiers
        if (mode.tally()) {
            Tid[] notifiers = new Tid[agentId + 2];
            notifiers[0] = spec ? server.tid() : acl.tid();
            for (int i = 1; !spec && i <= k; i++) {
                notifiers[i] = wt[i];
            }
            notifiers[agentId] = agent.tid();
            notifiers[agentId + 1] = spec ? null : mainq.tid();
            all.add(monitor.start(() -> Notes.tally(tally, notifiers, agentId, events)));
        } else if (notes) {
            Tid self = mon;
            Tid[] notifiers = new Tid[spec ? 1 : k + 1];
            notifiers[0] = spec ? server.tid() : acl.tid();
            for (int i = 1; !spec && i <= k; i++) {
                notifiers[i] = wt[i];
            }
            all.add(monitor.start(() -> Notes.monitor(mode, notifiers, self)));
        }
        boolean noteProduce = mode == Notes.Mode.PROD || mode == Notes.Mode.SPLIT;
        all.add(agent.start(() -> {
            Notes.Notifier nt = new Notes.Notifier(agentId, noteProduce ? mon : null);
            for (int ev = 1; ev <= events; ev++) {
                nt.produce(ev);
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
                    opened.add(req);
                }
            }));
            adv.run();
            Channel.send(M, front, new Bye());
            for (int r : opened) {                                       // read each stream to its end
                final int req = r;
                while (true) {
                    MpMessage msg = Channel.recv(M, x -> (x instanceof Item i && i.req() == req)
                            || (x instanceof End e && e.req() == req));
                    if (msg instanceof End || (msg instanceof Item i && i.fin())) {
                        break;
                    }
                }
            }
            if (seq) {
                Channel.send(M, rev, new Go());
            }
            if (visFin) {
                Channel.send(M, Visibility.INVISIBLE, mon, new Notes.NVisFin());
            }
        }));
        all.add(revoker.start(() -> {
            if (seq) {
                Channel.recv(M, Go.class);
            }
            Channel.send(M, revDst, new Revoke());
            Channel.recv(M, RevokeOk.class);
        }));
        if (keep) {
            all.add(keeper.start(() -> {
                int got = 0;
                while (true) {
                    MpMessage msg = Channel.recv(M);
                    if (msg instanceof Item i) {
                        got |= Msgs.bit(i.ev());
                    }
                    if (msg instanceof End || (msg instanceof Item i && i.fin())) {
                        break;
                    }
                }
                Channel.send(M, Visibility.INVISIBLE, mon, new Notes.NGot(got));
            }));
            if (!spec) {
                all.add(keepWriter.start(() -> PortJava.heldWriter(held, kt)));
            }
        }
        if (spec) {
            boolean closeAll = side.equals("closeall");
            boolean close = side.equals("close") || closeAll;
            all.add(server.start(() -> SpecServer.run(events, obs, rev, close, new Notes.Notifier(0, mon), held, kt,
                    closeAll)));
        } else {
            Tid hd = handler.tid();
            Tid ts = tstore.tid();
            Tid bu = bus.tid();
            Tid mq = mainq.tid();
            Tid ac = acl.tid();
            all.add(handler.start(() -> PortJava.handler(obs, ts, mq, null, ac, wt)));
            all.add(tstore.start(() -> PortJava.tstore(bu, hd, new Notes.Notifier(-1, null))));
            all.add(bus.start(() -> PortJava.bus(events, ts, mq, null)));
            Tid[] mw = wt;                                   // mainq's view: the streams' writers and writerK
            if (keep) {
                mw = java.util.Arrays.copyOf(wt, k + 2);
                mw[held] = keepWriter.tid();
            }
            final Tid[] mwf = mw;
            Tid enqMon = mode == Notes.Mode.SPLIT ? mon : null;
            all.add(mainq.start(() -> PortJava.mainq(bu, hd, mwf, held, new Notes.Notifier(agentId + 1, enqMon))));
            for (int i = 1; i <= k; i++) {
                final int r = i;
                all.add(writers[i].start(() -> PortJava.writer(r, obs, new Notes.Notifier(r, mon))));
            }
            all.add(acl.start(() -> PortJava.acl(hd, rev, new Notes.Notifier(0, mon))));
        }
        for (MpProcess.Handle h : all) {
            h.await();
        }
        if (tally != null) {
            System.out.println(tally.line());                // once per execution, after every process ended
        }
    }

    @Override
    public String toString() {
        return "At04(" + side + "," + size() + ")";
    }
}
