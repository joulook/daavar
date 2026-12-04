package bench.secpilot.row1;

import org.mpi_sws.jmc.api.mp.Nondet;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;
import java.util.function.Predicate;

/**
 * A user-space cut of the Java adversary API ({@code org.mpi_sws.jmc.api.mp.adv} is not
 * built): {@code Principal}, {@code Knowledge} (insertion-ordered, one list per declared type; {@code pick} is
 * {@link Nondet#choose}, index 0 = min(S)), {@code Action} (name, enabledness, body), and {@code Adversary.of(p,
 * kSteps, k0, alwaysWait).with(Cap.call(..))}. Only what row 1 needs: {@code call} actions with
 * {@code alwaysWait = true} (the body waits for its reply, as in the prototype adversary); no {@code observe}, {@code relay},
 * {@code replay}, {@code inject} (row 1's adversary is the owner's revocation, an environment process).
 * The loop is the adversary API's: at most {@code kSteps} times, compute the enabled actions, choose stop or one of them with
 * {@code nondet} (stop = index 0), perform it.
 */
public final class Adv {

    private Adv() {}

    /** A principal (a value, not a process id). */
    public record Principal(String name) {}

    /** A declared object type of the program (row 1: configuration ids). */
    public enum Type { TASK, CONFIG }

    /** The knowledge set K: per type, an insertion-ordered list of distinct values. */
    public static final class Knowledge {
        private final List<String> tasks = new ArrayList<>();
        private final List<String> configs = new ArrayList<>();

        /** K0: seed values of type TASK and CONFIG. */
        public static Knowledge seed(List<String> tasks, List<String> configs) {
            Knowledge k = new Knowledge();
            tasks.forEach(t -> k.learn(Type.TASK, t));
            configs.forEach(c -> k.learn(Type.CONFIG, c));
            return k;
        }

        /** learn: append a value if new. */
        public void learn(Type t, String v) {
            List<String> l = t == Type.TASK ? tasks : configs;
            if (!l.contains(v)) {
                l.add(v);
            }
        }

        /** Whether K holds a value of type t. */
        public boolean has(Type t) {
            return !(t == Type.TASK ? tasks : configs).isEmpty();
        }

        /** pick: a nondeterministic value of type t (enabledness requires {@link #has}). */
        public String pick(Type t) {
            return Nondet.choose(List.copyOf(t == Type.TASK ? tasks : configs));
        }
    }

    /** An action: enabled in K, then performed (a client call that waits for its reply). */
    public record Action(String name, Predicate<Knowledge> enabled, Consumer<Knowledge> body) {}

    /** Cap.call(name, enabled, clientStub). */
    public static Action call(String name, Predicate<Knowledge> enabled, Consumer<Knowledge> clientStub) {
        return new Action(name, enabled, clientStub);
    }

    /** The adversary: one principal, a capability list, a step bound. */
    public static final class Adversary {
        private final Principal principal;
        private final int kSteps;
        private final Knowledge k;
        private final List<Action> actions = new ArrayList<>();

        private Adversary(Principal p, int kSteps, Knowledge k0) {
            this.principal = p;
            this.kSteps = kSteps;
            this.k = k0;
        }

        /** Adversary.of(p, kSteps, k0, alwaysWait); only alwaysWait = true is built. */
        public static Adversary of(Principal p, int kSteps, Knowledge k0, boolean alwaysWait) {
            if (!alwaysWait) {
                throw new IllegalArgumentException("row 1 builds alwaysWait = true only");
            }
            return new Adversary(p, kSteps, k0);
        }

        /** Adds a capability. */
        public Adversary with(Action a) {
            actions.add(a);
            return this;
        }

        /** The principal. */
        public Principal principal() {
            return principal;
        }

        /** The knowledge set (the body's client stub learns into it). */
        public Knowledge knowledge() {
            return k;
        }

        /** The adversary loop (the process body, without its harness end). */
        public void run() {
            for (int step = 0; step < kSteps; step++) {
                List<Action> enabled = new ArrayList<>();
                for (Action a : actions) {
                    if (a.enabled().test(k)) {
                        enabled.add(a);
                    }
                }
                int choice = Nondet.chooseIndex(1 + enabled.size());   // 0 = stop
                if (choice == 0) {
                    return;
                }
                enabled.get(choice - 1).body().accept(k);
            }
        }
    }
}
