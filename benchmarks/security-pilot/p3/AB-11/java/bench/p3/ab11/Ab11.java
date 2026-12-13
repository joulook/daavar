package bench.p3.ab11;

import org.mpi_sws.jmc.api.mp.Channel;
import org.mpi_sws.jmc.api.mp.MpProcess;
import org.mpi_sws.jmc.api.mp.Visibility;
import org.mpi_sws.jmc.api.util.statements.JmcAssert;
import org.mpi_sws.jmc.mp.events.CommunicationModel;
import org.mpi_sws.jmc.mp.events.MpMessage;
import org.mpi_sws.jmc.mp.events.Tid;
import org.mpi_sws.jmc.mp.cli.MpProgram;
import org.mpi_sws.jmc.mp.summary.Tag;

import java.util.List;

/**
 * Catalogue row AB-11 (no timeout from interrupted states): our hypothetical model; no SDK has the mechanism (step 0,
 * the README). It models a proposed mitigation, a server timeout that reads INPUT_REQUIRED and writes FAILED, against a
 * late client answer that reads INPUT_REQUIRED and writes WORKING.
 *
 * <p>Processes: {@code store} (the task's state, initially INPUT_REQUIRED; each Get, Put and Cas one atomic step; the
 * only notifier), {@code client} (the counterparty: {@code never} answers, or sends one {@code answer}),
 * {@code ahandler} (the request thread of the answer: Get; if INPUT_REQUIRED, write WORKING, the answer is applied,
 * reply Accepted; otherwise reply Rejected), {@code timer} (the bound: one {@code Fire}), {@code thandler} (forms
 * {@code timeout} and {@code cas}: the timeout handler: Get; if INPUT_REQUIRED, write FAILED; then the bound check),
 * {@code monitor}. Form {@code none}: no timeout handler; the timer's Fire goes to the store as the bound check.
 * Form {@code cas} (our fix): the answer and the timeout write with compare-and-set on INPUT_REQUIRED (one
 * store step: compare and write); a failed CAS = the read saw a stale state (Rejected / no write).
 *
 * <p>Properties (monitor modes):
 * <ul>
 *   <li>{@code bound} (a reaction postcondition, weaker than the catalogue's deadline wording): once the
 *       server has finished its reaction to the bound, the task is not interrupted, or an answer is pending. The
 *       check is at the end of that reaction: form {@code none} has no reaction, so at the store's receipt of the
 *       timer's Fire, where the check fails by construction (nothing writes the state); forms
 *       {@code timeout}/{@code cas}, after the timeout handler's read and write. It does not
 *       claim completion by a wall-clock deadline (between Fire and the handler's write the task is still
 *       interrupted; the model has no time). Evaluated with client {@code never} only (no answer is ever pending),
 *       so the assertion is: state != INPUT_REQUIRED at the check.</li>
 *   <li>{@code race} (the mitigation's race): not both the answer and the timeout commit: an answer applied to a
 *       task already FAILED (WORKING overwriting a terminal state), or a task failed after its answer committed. Evaluated with client {@code answer}.</li>
 * </ul>
 * Notes: the store notes every committed write ({@code NPut(state, by)}) and the bound check ({@code NCheck(state)}) in
 * the step that performs it; single notifier, P2P keeps the order.
 *
 * <p>ARGS {@code <none|timeout|cas>,<never|answer>,<seq|conc>,<plain|bound|race>}. {@code seq}: the timer fires only
 * after the client received its reply (client {@code never}: as {@code conc}). Visible: {@code client}.
 */
public final class Ab11 implements MpProgram {

    private static final CommunicationModel M = CommunicationModel.P2P;

    public enum State { INPUT_REQUIRED, WORKING, FAILED }

    public enum By { ANSWER, TIMEOUT }

    @Tag("Answer")
    public record Answer() implements MpMessage {}

    @Tag("Accepted")
    public record Accepted() implements MpMessage {}

    @Tag("Rejected")
    public record Rejected() implements MpMessage {}

    @Tag("Fire")
    public record Fire() implements MpMessage {}

    @Tag("Get")
    public record Get(By by) implements MpMessage {}

    @Tag("Got")
    public record Got(State s) implements MpMessage {}

    @Tag("Put")
    public record Put(State s, By by) implements MpMessage {}

    /** Compare-and-set: write {@code s} iff the state is INPUT_REQUIRED. */
    @Tag("Cas")
    public record Cas(State s, By by) implements MpMessage {}

    @Tag("Done")
    public record Done(boolean ok) implements MpMessage {}

    @Tag("Check")
    public record Check() implements MpMessage {}

    @Tag("ClientDone")
    public record ClientDone() implements MpMessage {}

    @Tag("Quit")
    public record Quit() implements MpMessage {}

    @Tag("NPut")
    public record NPut(State s, By by) implements MpMessage {}

    @Tag("NCheck")
    public record NCheck(State s) implements MpMessage {}

    @Tag("NFin")
    public record NFin() implements MpMessage {}

    enum Form { NONE, TIMEOUT, CAS }

    enum Mode { PLAIN, BOUND, RACE }

    private final Form form;
    private final boolean answers;
    private final boolean seq;
    private final Mode mode;
    private final String size;

    public Ab11(String... a) {
        if (a.length != 4) {
            throw new IllegalArgumentException("usage: <none|timeout|cas>,<never|answer>,<seq|conc>,<plain|bound|race>");
        }
        form = Form.valueOf(a[0].trim().toUpperCase());
        answers = switch (a[1].trim()) {
            case "never" -> false;
            case "answer" -> true;
            default -> throw new IllegalArgumentException("client: " + a[1]);
        };
        seq = switch (a[2].trim()) {
            case "seq" -> true;
            case "conc" -> false;
            default -> throw new IllegalArgumentException("sched: " + a[2]);
        };
        mode = Mode.valueOf(a[3].trim().toUpperCase());
        size = a[1].trim() + "," + a[2].trim();
    }

    @Override
    public String programName() {
        return "p3-ab11";
    }

    @Override
    public String size() {
        return size;
    }

    @Override
    public CommunicationModel model() {
        return M;
    }

    @Override
    public List<String> rolesInSpawnOrder() {
        return List.of("monitor", "store", "ahandler", "thandler", "timer", "client");
    }

    @Override
    public List<String> visibleRoles() {
        return List.of("client");
    }

    @Override
    public void run() {
        MpProcess.Pending pm = MpProcess.create("monitor");
        MpProcess.Pending ps = MpProcess.create("store");
        MpProcess.Pending pa = MpProcess.create("ahandler");
        MpProcess.Pending pt = MpProcess.create("thandler");
        MpProcess.Pending pr = MpProcess.create("timer");
        MpProcess.Pending pc = MpProcess.create("client");
        Tid mon = pm.tid();
        Tid st = ps.tid();
        Tid ah = pa.tid();
        Tid th = pt.tid();
        Tid tm = pr.tid();
        Tid cl = pc.tid();
        MpProcess.Handle hm = pm.start(this::monitor);
        MpProcess.Handle hs = ps.start(() -> store(mon, ah, th));
        MpProcess.Handle ha = pa.start(() -> ahandler(st, cl));
        MpProcess.Handle ht = pt.start(() -> thandler(st));
        MpProcess.Handle hr = pr.start(() -> timer(form == Form.NONE ? st : th));
        MpProcess.Handle hc = pc.start(() -> client(ah, tm, st));
        hm.await();
        hs.await();
        ha.await();
        ht.await();
        hr.await();
        hc.await();
    }

    @Override
    public String toString() {
        return "Ab11(" + form + "," + size + "," + mode + ")";
    }

    /** The counterparty: never answers, or sends one answer and waits for the reply. Then tells the store it is done. */
    private void client(Tid ah, Tid tm, Tid st) {
        if (answers) {
            Channel.send(M, ah, new Answer());
            Channel.recv(M, x -> x instanceof Accepted || x instanceof Rejected);
        }
        if (seq) {
            Channel.send(M, Visibility.INVISIBLE, tm, new ClientDone());
        }
        Channel.send(M, Visibility.INVISIBLE, st, new ClientDone());
    }

    /** The bound: fires once (seq: after the client is done). */
    private void timer(Tid dst) {
        if (seq) {
            Channel.recv(M, ClientDone.class);
        }
        Channel.send(M, Visibility.INVISIBLE, dst, new Fire());
    }

    /** The answer's request thread (one answer at most; ends at Quit). */
    private void ahandler(Tid st, Tid cl) {
        while (true) {
            MpMessage m = Channel.recv(M, x -> x instanceof Answer || x instanceof Quit);
            if (m instanceof Quit) {
                return;
            }
            boolean ok;
            if (form == Form.CAS) {
                Channel.send(M, Visibility.INVISIBLE, st, new Cas(State.WORKING, By.ANSWER));
                ok = Channel.recv(M, Done.class).ok();
            } else {
                Channel.send(M, Visibility.INVISIBLE, st, new Get(By.ANSWER));
                ok = Channel.recv(M, Got.class).s() == State.INPUT_REQUIRED;
                if (ok) {
                    Channel.send(M, Visibility.INVISIBLE, st, new Put(State.WORKING, By.ANSWER));
                    Channel.recv(M, Done.class);
                }
            }
            Channel.send(M, cl, ok ? new Accepted() : new Rejected());
        }
    }

    /** The timeout handler (forms timeout, cas): at Fire, fail an interrupted task, then the bound check. */
    private void thandler(Tid st) {
        while (true) {
            MpMessage m = Channel.recv(M, x -> x instanceof Fire || x instanceof Quit);
            if (m instanceof Quit) {
                return;
            }
            if (form == Form.CAS) {
                Channel.send(M, Visibility.INVISIBLE, st, new Cas(State.FAILED, By.TIMEOUT));
                Channel.recv(M, Done.class);
            } else {
                Channel.send(M, Visibility.INVISIBLE, st, new Get(By.TIMEOUT));
                if (Channel.recv(M, Got.class).s() == State.INPUT_REQUIRED) {
                    Channel.send(M, Visibility.INVISIBLE, st, new Put(State.FAILED, By.TIMEOUT));
                    Channel.recv(M, Done.class);
                }
            }
            Channel.send(M, Visibility.INVISIBLE, st, new Check());
        }
    }

    /** The task store. Ends once the client is done and the bound check has run; then stops the handlers. */
    private void store(Tid mon, Tid ah, Tid th) {
        State s = State.INPUT_REQUIRED;
        boolean clientDone = false;
        boolean checked = false;
        while (!clientDone || !checked) {
            MpMessage m = Channel.recv(M);
            if (m instanceof Get g) {
                Channel.send(M, Visibility.INVISIBLE, g.by() == By.ANSWER ? ah : th, new Got(s));
            } else if (m instanceof Put p) {
                s = p.s();
                note(mon, new NPut(p.s(), p.by()));
                Channel.send(M, Visibility.INVISIBLE, p.by() == By.ANSWER ? ah : th, new Done(true));
            } else if (m instanceof Cas c) {
                boolean ok = s == State.INPUT_REQUIRED;
                if (ok) {
                    s = c.s();
                    note(mon, new NPut(c.s(), c.by()));
                }
                Channel.send(M, Visibility.INVISIBLE, c.by() == By.ANSWER ? ah : th, new Done(ok));
            } else if (m instanceof Fire || m instanceof Check) {
                checked = true;
                note(mon, new NCheck(s));
            } else if (m instanceof ClientDone) {
                clientDone = true;
            } else {
                throw new IllegalStateException("store: unexpected " + m);
            }
        }
        Channel.send(M, Visibility.INVISIBLE, ah, new Quit());
        Channel.send(M, Visibility.INVISIBLE, th, new Quit());
        note(mon, new NFin());
    }

    private static void note(Tid mon, MpMessage n) {
        Channel.send(M, Visibility.INVISIBLE, mon, n);
    }

    private void monitor() {
        boolean answerApplied = false;
        boolean timeoutApplied = false;
        while (true) {
            MpMessage m = Channel.recv(M);
            if (m instanceof NPut p) {
                if (p.by() == By.ANSWER) {
                    answerApplied = true;
                } else {
                    timeoutApplied = true;
                }
                if (mode == Mode.RACE) {
                    JmcAssert.check(!(answerApplied && timeoutApplied),
                            "AB-11 race: the answer and the timeout both committed (last: " + p.by() + ")");
                }
            } else if (m instanceof NCheck c) {
                if (mode == Mode.BOUND) {
                    JmcAssert.check(c.s() != State.INPUT_REQUIRED,
                            "AB-11 bound: task still INPUT_REQUIRED at the bound with no answer pending");
                }
            } else if (m instanceof NFin) {
                return;
            } else {
                throw new IllegalStateException("monitor: unexpected " + m);
            }
        }
    }
}
