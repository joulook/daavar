package bench.secpilot.row1;

import bench.secpilot.row1.Msgs.Bye;
import bench.secpilot.row1.Msgs.Close;
import bench.secpilot.row1.Msgs.Configs;
import bench.secpilot.row1.Msgs.DelInfos;
import bench.secpilot.row1.Msgs.DelInfosOk;
import bench.secpilot.row1.Msgs.DelVersions;
import bench.secpilot.row1.Msgs.DelVersionsOk;
import bench.secpilot.row1.Msgs.DeleteOk;
import bench.secpilot.row1.Msgs.DeleteReq;
import bench.secpilot.row1.Msgs.Dispatch;
import bench.secpilot.row1.Msgs.DispatchDone;
import bench.secpilot.row1.Msgs.DispatchStop;
import bench.secpilot.row1.Msgs.Event;
import bench.secpilot.row1.Msgs.GetInfo;
import bench.secpilot.row1.Msgs.GetVersions;
import bench.secpilot.row1.Msgs.HandlerDone;
import bench.secpilot.row1.Msgs.Hold;
import bench.secpilot.row1.Msgs.Post;
import bench.secpilot.row1.Msgs.PostResp;
import bench.secpilot.row1.Msgs.PusherDone;
import bench.secpilot.row1.Msgs.Release;
import bench.secpilot.row1.Msgs.Versions;
import org.mpi_sws.jmc.api.mp.Channel;
import org.mpi_sws.jmc.mp.events.CommunicationModel;
import org.mpi_sws.jmc.mp.events.MpMessage;
import org.mpi_sws.jmc.mp.events.Tid;

import java.util.ArrayList;
import java.util.List;

/**
 * The mp port of the a2a-java push-notification path (a2aproject/a2a-java 3f321f1c; the four files below are
 * byte-identical at 369ee867 except DefaultRequestHandler, whose diff 3f321f1c..369ee867 touches only :916-960, the
 * blocking send path, not the lines cited). Paths: {@code S} = server-common/src/main/java/org/a2aproject/sdk/server;
 * BPNS = S/tasks/BasePushNotificationSender.java, IMS = S/tasks/InMemoryPushNotificationConfigStore.java, DRH =
 * S/requesthandlers/DefaultRequestHandler.java, MEBP = S/events/MainEventBusProcessor.java.
 *
 * <p>Threads to processes (concurrency abstracted, semantics kept):
 * <ul>
 *   <li>{@code store}: the IMS instance. Its two ConcurrentHashMaps (IMS:37-38) are shared by the request threads
 *       and the push threads; each map operation is linearizable, so each is one atomic step of this process, and a
 *       method that performs two map operations (deleteInfo, IMS:132 then :137) is two calls. This is the
 *       LinearizedStore abstraction of a linearizable store.</li>
 *   <li>{@code handler}: the request thread of DRH.onDeleteTaskPushNotificationConfig (DRH:1415-1430) for the
 *       owner's requests, one request at a time (the owner always waits for its reply). validateRequiredId
 *       (:1417-1418), the null-store check (:1419), enforceWrite (:1422) and taskStore.get (:1424) pass in the
 *       scenario (ids given, the owner owns t1, t1 exists) and touch no push state; not modelled. Then
 *       deleteInfo (:1429) = DelInfos (IMS:127-136) and DelVersions (IMS:137); the method returns, and the transport
 *       sends the confirmation (DeleteOk).</li>
 *   <li>{@code pusher}: the push executor thread. MEBP persists each event and calls sendPushNotification
 *       (MEBP:324-328), which chains a pushTask per task on the push executor (MEBP:475-503), so the pushes of one
 *       task run one after another in event order: this process takes the events in order. Each pushTask runs
 *       BPNS.sendNotification (MEBP:480): getInfo pages (BPNS:203-212; one page, 2 configs &lt; DEFAULT_PAGE_SIZE
 *       100, BPNS:45, IMS:110-111), return if none (:214-217), getProtocolVersions (:219), then one dispatch per
 *       config in list order (:221-224), each submitted with supplyAsync to dispatchExecutor (:269-275), and a wait
 *       for all of them (:225-229).</li>
 *   <li>{@code disp1}, {@code disp2}: the dispatchExecutor threads running dispatchNotification for c1 and c2
 *       (BPNS:277-361). Each is its own process, so the two POSTs are scheduled independently of each other and of
 *       the deletion. One process per configuration is enough: a configuration gets at most one dispatch per event,
 *       and the pusher waits for all dispatches of an event before the next (:229).</li>
 * </ul>
 *
 * <p>Scenario restrictions (stated, not modelled as branches): the sender is built with the constructor BPNS:147-154
 * (formattersByVersion = Map.of(), :152), so the formatter is always null (:293-294) whatever the version map holds,
 * and the body is JsonUtil.toJsonStreamingEvent(event) (:312), which succeeds for the scenario's events; both URLs
 * pass the validator (:283-288); the configurations carry no token (:321) and no authentication (:331); the webhooks
 * answer 2xx (:351). Under these, dispatchNotification's only branch is the POST, and the version map's content is
 * unused: getProtocolVersions (IMS:147-156, a weakly consistent traversal, not a snapshot) is kept as one step only
 * as a scheduling point between the configuration read and the dispatches.
 *
 * <p>Fixed form ({@code fixed = true}; the proposed fix): the configuration read and every POST
 * of one sendNotification are serialised with the deletion through one per-task lock: sendNotification holds it from
 * before getInfo (Hold, answered with the configurations) until every dispatch has returned (Release); deleteInfo's
 * removal (DelInfos) waits while it is held. Nothing else changes.
 *
 * <p>Notes: Effect before each POST (the dispatcher); Revoke in the store's removal step (reading {@code commit}) or in the
 * handler's step that sends the confirmation (reading {@code ack}). Every hidden message carries the sender's clock.
 */
final class PortJava {

    private PortJava() {}

    private static final CommunicationModel M = CommunicationModel.P2P;

    /** IMS as a process. Ends after the handler's and the pusher's harness ends. */
    static void store(Tid handler, Tid pusher, boolean ackReading, Notes.Clock clock) {
        List<String> infos = new ArrayList<>(List.of(Msgs.C1, Msgs.C2));      // pushNotificationInfos.get(t1), IMS:37
        List<String> versions = new ArrayList<>(List.of(Msgs.C1, Msgs.C2));   // protocolVersions "t1:<id>", IMS:38
        boolean held = false;
        boolean pusherDone = false;
        boolean handlerDone = false;
        while (!pusherDone || !handlerDone) {
            final boolean lockHeld = held;
            // Fixed form: while the push lock is held, the removal waits (Hold is never sent by the unfixed pusher).
            MpMessage msg = Channel.recv(M, x -> !(lockHeld && x instanceof DelInfos));
            if (msg instanceof GetInfo g) {                                       // getInfo, IMS:96-115
                clock.recv(g.vc());
                Channel.send(M, pusher, new Configs(infos.contains(Msgs.C1), infos.contains(Msgs.C2), clock.now()));
            } else if (msg instanceof Hold h) {                                   // fixed: lock, then getInfo
                clock.recv(h.vc());
                held = true;
                Channel.send(M, pusher, new Configs(infos.contains(Msgs.C1), infos.contains(Msgs.C2), clock.now()));
            } else if (msg instanceof Release r) {                                // fixed: unlock
                clock.recv(r.vc());
                held = false;
            } else if (msg instanceof GetVersions g) {                            // getProtocolVersions, IMS:147-156
                clock.recv(g.vc());
                Channel.send(M, pusher, new Versions(versions.contains(Msgs.C1), versions.contains(Msgs.C2),
                        clock.now()));
            } else if (msg instanceof DelInfos d) {                               // computeIfPresent, IMS:132-136
                clock.recv(d.vc());
                boolean present = infos.remove(d.config());
                if (present && !ackReading) {
                    clock.revoke(d.config());                                     // the removal is the commit
                }
                Channel.send(M, handler, new DelInfosOk(clock.now()));
            } else if (msg instanceof DelVersions d) {                            // protocolVersions.remove, IMS:137
                clock.recv(d.vc());
                versions.remove(d.config());
                Channel.send(M, handler, new DelVersionsOk(clock.now()));
            } else if (msg instanceof PusherDone p) {
                clock.recv(p.vc());
                pusherDone = true;
            } else if (msg instanceof HandlerDone h) {
                clock.recv(h.vc());
                handlerDone = true;
            } else {
                throw new IllegalStateException("store: unexpected " + msg);
            }
        }
        clock.fin();
    }

    /** DRH.onDeleteTaskPushNotificationConfig's request thread, one request at a time. Ends at the owner's Bye. */
    static void handler(Tid owner, Tid store, boolean ackReading, Notes.Clock clock) {
        while (true) {
            MpMessage msg = Channel.recv(M);
            if (msg instanceof DeleteReq d) {
                // :1417-1428 pass (not modelled); :1429 pushConfigStore.deleteInfo(taskId, id):
                Channel.send(M, store, new DelInfos(d.task(), d.config(), clock.now()));        // IMS:132-136
                clock.recv(Channel.recv(M, DelInfosOk.class).vc());
                Channel.send(M, store, new DelVersions(d.task(), d.config(), clock.now()));     // IMS:137
                clock.recv(Channel.recv(M, DelVersionsOk.class).vc());
                // :1430 returns; the transport confirms.
                if (ackReading) {
                    clock.revoke(d.config());
                }
                Channel.send(M, owner, new DeleteOk(d.task(), d.config()));
            } else if (msg instanceof Bye) {
                Channel.send(M, store, new HandlerDone(clock.now()));
                clock.fin();
                return;
            } else {
                throw new IllegalStateException("handler: unexpected " + msg);
            }
        }
    }

    /** The push executor running sendNotification for each event of t1, in order. */
    static void pusher(int events, Tid store, Tid disp1, Tid disp2, boolean fixed, Notes.Clock clock) {
        for (int i = 0; i < events; i++) {
            Event e = Channel.recv(M, Event.class);                              // MEBP:327 -> :480
            // BPNS:203-212 (fixed: take the task's push lock first)
            Channel.send(M, store, fixed ? new Hold(Msgs.TASK, clock.now()) : new GetInfo(Msgs.TASK, clock.now()));
            Configs cs = Channel.recv(M, Configs.class);
            clock.recv(cs.vc());
            if (!cs.c1() && !cs.c2()) {                                          // BPNS:214-217
                if (fixed) {
                    Channel.send(M, store, new Release(Msgs.TASK, clock.now()));
                }
                continue;
            }
            Channel.send(M, store, new GetVersions(Msgs.TASK, clock.now()));    // BPNS:219
            clock.recv(Channel.recv(M, Versions.class).vc());
            int dispatched = 0;                                                  // BPNS:221-224 -> :273-274
            if (cs.c1()) {
                Channel.send(M, disp1, new Dispatch(Msgs.C1, e.ev(), clock.now()));
                dispatched++;
            }
            if (cs.c2()) {
                Channel.send(M, disp2, new Dispatch(Msgs.C2, e.ev(), clock.now()));
                dispatched++;
            }
            for (int j = 0; j < dispatched; j++) {                               // BPNS:225-229
                clock.recv(Channel.recv(M, DispatchDone.class).vc());
            }
            if (fixed) {
                Channel.send(M, store, new Release(Msgs.TASK, clock.now()));
            }
        }
        Channel.send(M, disp1, new DispatchStop(clock.now()));
        Channel.send(M, disp2, new DispatchStop(clock.now()));
        Channel.send(M, store, new PusherDone(clock.now()));
    }

    /**
     * The dispatch of one configuration on dispatchExecutor (BPNS:273-274): dispatchNotification (BPNS:277-361), whose
     * one shared-state effect in the scenario is the POST to the configuration's URL (:345-350), which returns with
     * the webhook's answer. Ends at the pusher's harness end, then closes its webhook.
     */
    static void dispatcher(Tid pusher, Tid hook, Notes.Clock clock) {
        while (true) {
            MpMessage msg = Channel.recv(M, x -> x instanceof Dispatch || x instanceof DispatchStop);
            if (msg instanceof Dispatch d) {
                clock.recv(d.vc());
                clock.effect(d.config(), d.ev());
                Channel.send(M, hook, new Post(Msgs.TASK, d.ev()));            // BPNS:345-350
                Channel.recv(M, PostResp.class);                                // response.success(), :351
                Channel.send(M, pusher, new DispatchDone(clock.now()));         // the future completes, :273
            } else {
                clock.recv(((DispatchStop) msg).vc());
                Channel.send(M, hook, new Close());
                clock.fin();
                return;
            }
        }
    }
}
