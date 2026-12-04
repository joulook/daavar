package org.a2aproject.sdk.server.requesthandlers;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import org.a2aproject.sdk.server.ServerCallContext;
import org.a2aproject.sdk.server.agentexecution.AgentExecutor;
import org.a2aproject.sdk.server.agentexecution.RequestContext;
import org.a2aproject.sdk.server.events.EventQueueUtil;
import org.a2aproject.sdk.server.events.InMemoryQueueManager;
import org.a2aproject.sdk.server.events.MainEventBus;
import org.a2aproject.sdk.server.events.MainEventBusProcessor;
import org.a2aproject.sdk.server.tasks.AgentEmitter;
import org.a2aproject.sdk.server.tasks.InMemoryPushNotificationConfigStore;
import org.a2aproject.sdk.server.tasks.InMemoryTaskStore;
import org.a2aproject.sdk.server.tasks.PushNotificationSender;
import org.a2aproject.sdk.spec.A2AError;
import org.a2aproject.sdk.spec.CancelTaskParams;
import org.a2aproject.sdk.spec.Message;
import org.a2aproject.sdk.spec.MessageSendConfiguration;
import org.a2aproject.sdk.spec.MessageSendParams;
import org.a2aproject.sdk.spec.Task;
import org.a2aproject.sdk.spec.TaskNotCancelableError;
import org.a2aproject.sdk.spec.TaskState;
import org.a2aproject.sdk.spec.TextPart;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.RepeatedTest;

/**
 * P3 row AT-10, separate observation (not property P): CancelTask answers TaskNotCancelableError although the task
 * ends CANCELED, on a2a-java 369ee867. The cancel's tap is registered (DRH:746) before agentExecutor.cancel (DRH:764);
 * with blocking = true the wait ends on the FIRST event of any kind (ResultAggregator:155-171); an artifact is not
 * captured as a Task (RA:116-124), so the result is a store read (RA:246-253, TaskManager:54-64); if that read is
 * still WORKING, DRH:795-797 throws. Deterministic form: the agent's cancel() releases the
 * running agent's artifact, waits until it is stored (asserted), arms an ordering point, and only then calls
 * emitter.cancel(); the task store holds the persistence of CANCELED until a store read by a thread other than the
 * processor has been made after arming (normally the cancel's reconciliation read, TM:54-64, from the caller RA:269
 * or, with DEBUG logging, the consumer RA:295-297; another pending read can release it too). The hook only
 * steers the schedule; the evidence is the outcome the test asserts: CancelTask throws TaskNotCancelableError and the
 * task then ends CANCELED (the error's message, printed, names the state the cancel read) (the ordering point is the
 * test's; it fixes one schedule the SDK allows, it adds no behaviour).
 */
public class CancelNotCancelableYetCanceledTest {

    private final Executor internalExecutor = Executors.newCachedThreadPool();
    private MainEventBusProcessor processor;
    private DefaultRequestHandler handler;
    private InMemoryTaskStore taskStore;
    private CountDownLatch release;
    private volatile String taskId;
    private volatile Thread caller;
    private volatile boolean armed;
    private volatile boolean stored;
    private CountDownLatch reconciled;
    private volatile boolean ordered;

    @BeforeEach
    void init() {
        release = new CountDownLatch(1);
        reconciled = new CountDownLatch(1);
        AgentExecutor agent = new AgentExecutor() {
            @Override
            public void execute(RequestContext context, AgentEmitter emitter) throws A2AError {
                try {
                    emitter.startWork();
                    release.await(10, TimeUnit.SECONDS);
                    emitter.addArtifact(List.of(new TextPart("late")));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }

            @Override
            public void cancel(RequestContext context, AgentEmitter emitter) throws A2AError {
                release.countDown();
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                while (System.nanoTime() < deadline) {
                    Task t = taskStore.get(taskId);
                    if (t != null && t.artifacts() != null && !t.artifacts().isEmpty()) {
                        stored = true;
                        break;
                    }
                    Thread.onSpinWait();
                }
                armed = true;
                emitter.cancel();
            }
        };
        taskStore = new InMemoryTaskStore() {
            @Override
            public Task get(String id) {
                Task t = super.get(id);
                // Normally the cancel's reconciliation read (TM:54-64; caller RA:269 or DEBUG consumer RA:295-297);
                // any non-processor read after arming releases the hold (a schedule steer, not an attribution).
                if (armed && !"MainEventBusProcessor".equals(Thread.currentThread().getName())) {
                    reconciled.countDown();
                }
                return t;
            }

            @Override
            public void save(Task task, boolean isReplicated) {
                if (armed && task.status() != null && task.status().state() == TaskState.TASK_STATE_CANCELED) {
                    try {
                        ordered = reconciled.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
                super.save(task, isReplicated);
            }
        };
        MainEventBus bus = new MainEventBus();
        InMemoryQueueManager queueManager = new InMemoryQueueManager(taskStore, bus);
        processor = new MainEventBusProcessor(bus, taskStore, PushNotificationSender.NOOP, queueManager);
        EventQueueUtil.start(processor);
        handler = DefaultRequestHandler.builder()
                .agentExecutor(agent)
                .taskStore(taskStore)
                .queueManager(queueManager)
                .pushConfigStore(new InMemoryPushNotificationConfigStore())
                .pushNotificationsEnabled(true)
                .mainEventBusProcessor(processor)
                .executor(internalExecutor)
                .eventConsumerExecutor(internalExecutor)
                .authorizationRequired(false)
                .build();
    }

    @AfterEach
    void cleanup() {
        EventQueueUtil.stop(processor);
    }

    @RepeatedTest(5)
    void aRefusedCancelLeavesTheTaskNotCanceled() throws Exception {
        MessageSendParams params = MessageSendParams.builder()
                .message(Message.builder().messageId("m-at10x").role(Message.Role.ROLE_USER)
                        .parts(new TextPart("work")).build())
                .configuration(MessageSendConfiguration.builder().returnImmediately(true)
                        .acceptedOutputModes(List.of()).build())
                .build();
        Task started = (Task) handler.onMessageSend(params, (ServerCallContext) null);
        taskId = started.id();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (taskStore.get(taskId) == null || taskStore.get(taskId).status().state() != TaskState.TASK_STATE_WORKING) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("task never WORKING");
            }
            Thread.sleep(5);
        }
        String outcome;
        boolean refused;
        caller = Thread.currentThread();
        try {
            Task t = handler.onCancelTask(new CancelTaskParams(taskId, null, Map.of()), (ServerCallContext) null);
            outcome = "returned " + t.status().state();
            refused = false;
        } catch (TaskNotCancelableError e) {
            outcome = "threw TaskNotCancelableError: " + e.getMessage();
            refused = true;
        }
        caller = null;
        assertTrue(stored, "the artifact was never stored");
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (taskStore.get(taskId).status().state() != TaskState.TASK_STATE_CANCELED && System.nanoTime() < until) {
            Thread.sleep(5);
        }
        TaskState finalState = taskStore.get(taskId).status().state();
        System.out.printf("AT10X cancel %s; final state %s; ordered=%s%n", outcome, finalState, ordered);
        assertTrue(ordered, "the reconciliation read was not ordered before CANCELED was stored (schedule not reached)");
        assertEquals(TaskState.TASK_STATE_CANCELED, finalState, "the task did not end CANCELED");
        assertFalse(refused && finalState == TaskState.TASK_STATE_CANCELED,
                "CancelTask was refused but the task ended CANCELED: " + outcome);
    }
}
