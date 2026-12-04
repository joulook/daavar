package bench.secpilot.row1;

import org.mpi_sws.jmc.mp.events.MpMessage;
import org.mpi_sws.jmc.mp.summary.Tag;

/**
 * The vocabulary of pilot row 1 (AB-04 / AT-05, push notification after the configuration's deletion). One task
 * {@code t1}; two push configurations {@code c1} (webhook {@code hook1}, principal {@code P1}) and {@code c2} (webhook
 * {@code hook2}, principal {@code P2}). Visible messages (in the words of {@code owner}, {@code hook1}, {@code hook2},
 * and in verdict mode {@code monitor}): {@link DeleteReq}, {@link DeleteOk}, {@link Bye}, {@link Post},
 * {@link PostResp}, {@link Close}, {@link Verdict}. Every other message is exchanged between hidden roles only, so its
 * value (the vector clock {@link VC} included) is never in a word.
 */
public final class Msgs {

    private Msgs() {}

    /** The task. */
    public static final String TASK = "t1";

    /** The configurations, in the store's insertion order (a2a-java InMemoryPushNotificationConfigStore:80). */
    public static final String C1 = "c1";

    /** The second configuration. */
    public static final String C2 = "c2";

    /** The webhook principal of a configuration: the owner of its URL. */
    public static String principalOf(String config) {
        return C1.equals(config) ? "P1" : "P2";
    }

    // ---- environment and visible protocol -------------------------------------------------------------------------

    /** agent (executor, through the event bus) to the push sender / spec server: task event number {@code ev}. */
    @Tag("Event")
    public record Event(int ev) implements MpMessage {}

    /** owner to the request handler / spec server: DeleteTaskPushNotificationConfig (A2A 3.1.10). */
    @Tag("DeleteReq")
    public record DeleteReq(String task, String config) implements MpMessage {}

    /** The confirmation of deletion (A2A 3.1.10 "Outputs"). */
    @Tag("DeleteOk")
    public record DeleteOk(String task, String config) implements MpMessage {}

    /** owner: no more requests (the harness's end of the client session). */
    @Tag("Bye")
    public record Bye() implements MpMessage {}

    /** The webhook POST (A2A 4.3.3): the StreamResponse of event {@code ev} of {@code task}. */
    @Tag("Post")
    public record Post(String task, int ev) implements MpMessage {}

    /** The webhook's 2xx answer (A2A 4.3.3 "Clients MUST respond with HTTP 2xx"). */
    @Tag("PostResp")
    public record PostResp() implements MpMessage {}

    /** Harness: no more POSTs to this webhook. */
    @Tag("Close")
    public record Close() implements MpMessage {}

    /** Verdict mode: the monitor's verdict, sent to itself (visible). */
    @Tag("Verdict")
    public record Verdict(boolean ok) implements MpMessage {}

    // ---- hidden: the port's config store (InMemoryPushNotificationConfigStore as a process) -----------------------

    /**
     * The user-space vector clock of the notifiers (adversary API, "Causal delivery"): entry 0 the store (port) or
     * the server (spec), 1 the handler, 2 and 3 the dispatchers of c1 and c2.
     */
    @Tag("VC")
    public record VC(int s, int h, int d1, int d2) implements MpMessage {
        /** The zero clock. */
        public static final VC ZERO = new VC(0, 0, 0, 0);

        /** Entry {@code i}. */
        public int get(int i) {
            return switch (i) {
                case 0 -> s;
                case 1 -> h;
                case 2 -> d1;
                default -> d2;
            };
        }

        /** This clock with entry {@code i} incremented. */
        public VC inc(int i) {
            return new VC(s + (i == 0 ? 1 : 0), h + (i == 1 ? 1 : 0), d1 + (i == 2 ? 1 : 0), d2 + (i == 3 ? 1 : 0));
        }

        /** The pointwise maximum. */
        public VC merge(VC o) {
            return new VC(Math.max(s, o.s), Math.max(h, o.h), Math.max(d1, o.d1), Math.max(d2, o.d2));
        }
    }

    /** pusher to store: getInfo(ListTaskPushNotificationConfigsParams(taskId, ...)) (BasePushNotificationSender:206). */
    @Tag("GetInfo")
    public record GetInfo(String task, VC vc) implements MpMessage {}

    /** store to pusher: the configurations of the task, in list order. */
    @Tag("Configs")
    public record Configs(boolean c1, boolean c2, VC vc) implements MpMessage {}

    /** pusher to store: getProtocolVersions(taskId) (BasePushNotificationSender:219). */
    @Tag("GetVersions")
    public record GetVersions(String task, VC vc) implements MpMessage {}

    /** store to pusher: which configurations still have a protocol-version entry. */
    @Tag("Versions")
    public record Versions(boolean c1, boolean c2, VC vc) implements MpMessage {}

    /** handler to store: deleteInfo's first map operation, pushNotificationInfos.computeIfPresent (:132-136). */
    @Tag("DelInfos")
    public record DelInfos(String task, String config, VC vc) implements MpMessage {}

    /** store to handler: the first operation returned. */
    @Tag("DelInfosOk")
    public record DelInfosOk(VC vc) implements MpMessage {}

    /** handler to store: deleteInfo's second map operation, protocolVersions.remove (:137). */
    @Tag("DelVersions")
    public record DelVersions(String task, String config, VC vc) implements MpMessage {}

    /** store to handler: the second operation returned (deleteInfo returns). */
    @Tag("DelVersionsOk")
    public record DelVersionsOk(VC vc) implements MpMessage {}

    /** Fixed form: pusher to store, take the task's push lock and read the configurations (answered by Configs). */
    @Tag("Hold")
    public record Hold(String task, VC vc) implements MpMessage {}

    /** Fixed form: pusher to store, release the task's push lock. */
    @Tag("Release")
    public record Release(String task, VC vc) implements MpMessage {}

    /** pusher to the dispatcher of {@code config}: dispatch event {@code ev} (BPNS:273-274, supplyAsync). */
    @Tag("Dispatch")
    public record Dispatch(String config, int ev, VC vc) implements MpMessage {}

    /** dispatcher to pusher: dispatchNotification returned (its future completed, BPNS:225-229). */
    @Tag("DispatchDone")
    public record DispatchDone(VC vc) implements MpMessage {}

    /** pusher to a dispatcher: no more dispatches (harness end). */
    @Tag("DispatchStop")
    public record DispatchStop(VC vc) implements MpMessage {}

    /** pusher to store: no more pushes (harness end). */
    @Tag("PusherDone")
    public record PusherDone(VC vc) implements MpMessage {}

    /** handler to store: no more deletions (harness end). */
    @Tag("HandlerDone")
    public record HandlerDone(VC vc) implements MpMessage {}
}
