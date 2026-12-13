package bench.secp3.ab10;

import org.mpi_sws.jmc.api.mp.Channel;
import org.mpi_sws.jmc.api.mp.MpProcess;
import org.mpi_sws.jmc.mp.cli.MpProgram;
import org.mpi_sws.jmc.mp.events.CommunicationModel;
import org.mpi_sws.jmc.mp.events.MpMessage;
import org.mpi_sws.jmc.mp.events.Tid;
import org.mpi_sws.jmc.mp.summary.Tag;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/**
 * AB-10 (A2ABreak #10, circular delegation deadlock): the a2a-java port (two agents A and B,
 * each a server whose agent runs on a pool of {@code s} executor threads and a client of the other;
 * {@code c} chains of length {@code L}), with the paper's mitigation in two placements. The Java twin of
 * {@code rust/src/model.rs}: same processes, messages and order of events, for the forms {@code sdk},
 * {@code visited}, {@code depth} and {@code visited-exec} (the last three ours); the specification program and the a2a-rs
 * port are the Rust ones. Program shape (constructor parsing, {@code MpProgram} methods, {@code @Tag}
 * records, {@code MpProcess.create}/{@code start}/{@code await}) copied from
 * {@code benchmarks/security-pilot/p3/AB-06/java/bench/secp3/ab06/Ab06.java} (Daavar main e1c755e).
 *
 * <p>Source: a2aproject/a2a-java at {@code 369ee86771f561c4596ab7c22e3bccb3415c301e} (upstream main
 * {@code bc7f9d74}: the lines below unchanged in substance, DRH shifted to 1479 and 1522). DRH =
 * {@code server-common/src/main/java/org/a2aproject/sdk/server/requesthandlers/DefaultRequestHandler.java};
 * AEP = {@code server-common/.../server/util/async/AsyncExecutorProducer.java}.
 * <ul>
 * <li>admission ({@code A}/{@code B} receives {@code Req}): {@code onMessageSend} DRH:805-858 on the
 *     transport thread. The mitigation forms {@code visited} and {@code depth} refuse here, before
 *     the submission (no such check exists in the SDK; the paper's mitigation, ours to place).</li>
 * <li>slot acquisition: {@code CompletableFuture.runAsync(wrappedRunnable, executor)} DRH:1512 on the
 *     {@code ThreadPoolExecutor(core, max, keepAlive, SECONDS, new ArrayBlockingQueue<>(queueCapacity))}
 *     of AEP:89-96 (defaults core 5, max 50, queue 100: {@code META-INF/a2a-defaults.properties}:19,
 *     22, 29). JDK semantics: below {@code core} threads a new thread runs the task; otherwise it is
 *     queued and the pool grows only when the queue is full. Port: {@code s} = core executors; a
 *     request with none idle waits in a FIFO queue (the model never queues 100).</li>
 * <li>agent turn: {@code resolvedExecutor.execute(requestContext, emitter)} DRH:1469 on the pool thread.
 *     A delegating agent calls the other agent with the SDK client, non-streaming:
 *     {@code Client.sendMessage} (client/base/.../Client.java:315-316) → {@code JSONRPCTransport.sendMessage}
 *     (:106-112) → {@code JdkA2AHttpClient} post (:582-585, synchronous {@code HttpClient.send}; no timeout on
 *     the request builder, :257-267, nor on the default client, :136-140). Port: the executor sends {@code Req} and blocks for
 *     {@code Resp}, holding its slot.</li>
 * <li>the callee answers when its agent is done: blocking is the default (A2A v1.0.0 l.446-448), DRH:874
 *     ({@code consumeAndBreakOnInterrupt}; while the agent has not started and enqueued nothing the consumer
 *     polls without a limit, ResultAggregator.java:210-223, EventConsumer.java:131-193); the timed wait DRH:927
 *     (30 s) comes only after that consumption returns, so it does not end a wait for a queued agent. Port: the callee's executor sends
 *     {@code Resp} at the end of its turn (the transport thread folded into it).</li>
 * <li>slot release: {@code execute} returns (DRH:1469-1491); the JDK worker takes the queue's head.
 *     Port: {@code Done{w}}; the admission hands the head of the queue to {@code w}.</li>
 * </ul>
 * ARGS {@code <sdk|visited|depth|visited-exec>,s<k>,c<n>,L<l>,<seq|conc>}. Visible: the clients.
 * Model: P2P.
 */
public final class Ab10 implements MpProgram {

    private static final CommunicationModel M = CommunicationModel.P2P;
    private static final String USAGE = "usage: Ab10:<sdk|visited|depth|visited-exec>,s<k>,c<n>,L<l>,<seq|conc>";

    // ---------------------------------------------------------------- vocabulary (model.rs)

    public enum Ag { A, B }

    @Tag("Slot")
    public record Slot(Ag ag, int w) {}

    @Tag("Req")
    public record Req(int chain, int hop, int visited, Optional<Slot> from) implements MpMessage {}

    @Tag("Resp")
    public record Resp(int chain, boolean ok) implements MpMessage {}

    @Tag("Run")
    public record Run(int chain, int hop, int visited, Optional<Slot> from) implements MpMessage {}

    @Tag("Done")
    public record Done(int w) implements MpMessage {}

    @Tag("Stop")
    public record Stop() implements MpMessage {}

    @Tag("Go")
    public record Go() implements MpMessage {}

    // ---------------------------------------------------------------- arguments

    enum Form { Sdk, Visited, Depth, VisitedExec }

    private final Form form;
    private final int s;
    private final int c;
    private final int l;
    private final boolean seq;
    private final String sizeName;

    private static IllegalArgumentException bad(String why) {
        return new IllegalArgumentException("Ab10: " + why + "; " + USAGE);
    }

    private static int num(String f, String p) {
        f = f.trim();
        if (!f.startsWith(p)) {
            throw bad("expected " + p + "<number>, got " + f);
        }
        try {
            return Integer.parseInt(f.substring(p.length()));
        } catch (NumberFormatException e) {
            throw bad("expected " + p + "<number>, got " + f);
        }
    }

    public Ab10(String... args) {
        if (args.length != 5) {
            throw bad("expected 5 fields, got " + args.length);
        }
        form = switch (args[0].trim()) {
            case "sdk" -> Form.Sdk;
            case "visited" -> Form.Visited;
            case "depth" -> Form.Depth;
            case "visited-exec" -> Form.VisitedExec;
            case "spec", "rs" -> throw bad("the specification and the a2a-rs port are the Rust program");
            default -> throw bad("unknown form " + args[0].trim());
        };
        s = num(args[1], "s");
        c = num(args[2], "c");
        l = num(args[3], "L");
        // Domain, as model.rs: at most 16 requests per agent, so the queue never reaches
        // the 100 tasks at which AEP:89-96 grows the pool past core.
        if (s < 1 || s > 4 || c < 1 || c > 8 || l < 1 || l > 3) {
            throw bad("need 1 <= s <= 4, 1 <= c <= 8, 1 <= L <= 3");
        }
        seq = switch (args[4].trim()) {
            case "seq" -> true;
            case "conc" -> false;
            default -> throw bad("unknown schedule " + args[4].trim());
        };
        sizeName = args[1].trim() + "," + args[2].trim() + "," + args[3].trim() + "," + args[4].trim();
    }

    @Override
    public String programName() {
        return "secp3-ab10";
    }

    @Override
    public String size() {
        return sizeName;
    }

    @Override
    public CommunicationModel model() {
        return M;
    }

    @Override
    public List<String> rolesInSpawnOrder() {
        List<String> r = new ArrayList<>();
        for (Ag x : Ag.values()) {
            r.add(x.name());
            for (int w = 0; w < s; w++) {
                r.add(x.name() + ".w" + (w + 1));
            }
        }
        for (int i = 1; i <= c; i++) {
            r.add("c" + i);
        }
        return r;
    }

    @Override
    public List<String> visibleRoles() {
        List<String> r = new ArrayList<>();
        for (int i = 1; i <= c; i++) {
            r.add("c" + i);
        }
        return r;
    }

    @Override
    public String toString() {
        return "Ab10(" + form + ",s" + s + ",c" + c + ",L" + l + "," + (seq ? "seq" : "conc") + ")";
    }

    // ---------------------------------------------------------------- the chains

    private static Ag other(Ag x) {
        return x == Ag.A ? Ag.B : Ag.A;
    }

    private static int bit(Ag x) {
        return x == Ag.A ? 1 : 2;
    }

    private static Ag origin(int chain) {
        return chain % 2 == 1 ? Ag.A : Ag.B;
    }

    private static Ag at(int chain, int hop) {
        return hop % 2 == 0 ? origin(chain) : other(origin(chain));
    }

    private int jobs(Ag x) {
        int n = 0;
        for (int i = 1; i <= c; i++) {
            for (int h = 0; h < l; h++) {
                if (at(i, h) == x) {
                    n++;
                }
            }
        }
        return n;
    }

    record Peers(Tid[] adm, Tid[][] exe, Tid[] cli) {}

    @Override
    public void run() {
        List<MpProcess.Pending> ps = new ArrayList<>();
        Tid[] adm = new Tid[2];
        Tid[][] exe = new Tid[2][s];
        Tid[] cli = new Tid[c];
        List<MpProcess.Pending> admP = new ArrayList<>();
        List<List<MpProcess.Pending>> exeP = new ArrayList<>();
        for (Ag x : Ag.values()) {
            MpProcess.Pending a = MpProcess.create(x.name());
            admP.add(a);
            adm[x.ordinal()] = a.tid();
            List<MpProcess.Pending> ws = new ArrayList<>();
            for (int w = 0; w < s; w++) {
                MpProcess.Pending e = MpProcess.create(x.name() + ".w" + (w + 1));
                ws.add(e);
                exe[x.ordinal()][w] = e.tid();
            }
            exeP.add(ws);
        }
        List<MpProcess.Pending> cliP = new ArrayList<>();
        for (int i = 1; i <= c; i++) {
            MpProcess.Pending p = MpProcess.create("c" + i);
            cliP.add(p);
            cli[i - 1] = p.tid();
        }
        Peers p = new Peers(adm, exe, cli);
        List<MpProcess.Handle> hs = new ArrayList<>();
        for (Ag x : Ag.values()) {
            hs.add(admP.get(x.ordinal()).start(() -> admission(x, p)));
            for (int w = 0; w < s; w++) {
                final int ww = w;
                hs.add(exeP.get(x.ordinal()).get(w).start(() -> executor(x, ww, p)));
            }
        }
        for (int i = 1; i <= c; i++) {
            final int ii = i;
            hs.add(cliP.get(i - 1).start(() -> client(ii, p)));
        }
        for (MpProcess.Handle h : hs) {
            h.await();
        }
    }

    private static void reply(Peers p, Optional<Slot> to, int chain, boolean ok) {
        Tid t = to.isEmpty() ? p.cli()[chain - 1] : p.exe()[to.get().ag().ordinal()][to.get().w()];
        Channel.send(M, t, new Resp(chain, ok));
    }

    /** model.rs `admission`. */
    private void admission(Ag x, Peers p) {
        boolean[] idle = new boolean[s];
        java.util.Arrays.fill(idle, true);
        ArrayDeque<Run> queue = new ArrayDeque<>();
        int handled = 0;
        int total = jobs(x);
        while (handled < total) {
            MpMessage m = Channel.recv(M);
            if (m instanceof Req r) {
                boolean refuse = switch (form) {
                    case Visited -> (r.visited() & bit(x)) != 0;
                    case Depth -> r.hop() > 1;
                    default -> false;
                };
                if (refuse) {
                    reply(p, r.from(), r.chain(), false);
                    handled++;
                    continue;
                }
                Run run = new Run(r.chain(), r.hop(), r.visited(), r.from());
                int w = -1;
                for (int i = 0; i < s; i++) {
                    if (idle[i]) {
                        w = i;
                        break;
                    }
                }
                if (w >= 0) {
                    idle[w] = false;
                    Channel.send(M, p.exe()[x.ordinal()][w], run);
                } else {
                    queue.addLast(run);
                }
            } else if (m instanceof Done d) {
                handled++;
                Run run = queue.pollFirst();
                if (run != null) {
                    Channel.send(M, p.exe()[x.ordinal()][d.w()], run);
                } else {
                    idle[d.w()] = true;
                }
            } else {
                throw new IllegalStateException("admission " + x + ": unexpected " + m);
            }
        }
        for (Tid t : p.exe()[x.ordinal()]) {
            Channel.send(M, t, new Stop());
        }
    }

    /** model.rs `executor`. */
    private void executor(Ag x, int w, Peers p) {
        while (true) {
            MpMessage m = Channel.recv(M);
            if (m instanceof Run r) {
                boolean ok;
                if (form == Form.VisitedExec && (r.visited() & bit(x)) != 0) {
                    ok = false;
                } else if (r.hop() + 1 < l) {
                    Ag y = other(x);
                    Channel.send(M, p.adm()[y.ordinal()],
                            new Req(r.chain(), r.hop() + 1, r.visited() | bit(x), Optional.of(new Slot(x, w))));
                    MpMessage a = Channel.recv(M);
                    if (!(a instanceof Resp resp) || resp.chain() != r.chain()) {
                        throw new IllegalStateException("executor " + x + ".w" + (w + 1) + ": unexpected " + a);
                    }
                    ok = resp.ok();
                } else {
                    ok = true;
                }
                reply(p, r.from(), r.chain(), ok);
                Channel.send(M, p.adm()[x.ordinal()], new Done(w));
            } else if (m instanceof Stop) {
                return;
            } else {
                throw new IllegalStateException("executor " + x + ".w" + (w + 1) + ": unexpected " + m);
            }
        }
    }

    /** model.rs `client`. */
    private void client(int chain, Peers p) {
        if (seq && chain > 1) {
            MpMessage m = Channel.recv(M);
            if (!(m instanceof Go)) {
                throw new IllegalStateException("client " + chain + ": unexpected " + m);
            }
        }
        Channel.send(M, p.adm()[origin(chain).ordinal()], new Req(chain, 0, 0, Optional.empty()));
        MpMessage m = Channel.recv(M);
        if (!(m instanceof Resp r) || r.chain() != chain) {
            throw new IllegalStateException("client " + chain + ": unexpected " + m);
        }
        if (seq && chain < c) {
            Channel.send(M, p.cli()[chain], new Go());
        }
    }
}
