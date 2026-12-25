package org.a2aproject.sdk.server.requesthandlers;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.a2aproject.sdk.server.agentexecution.AgentExecutor;
import org.a2aproject.sdk.server.agentexecution.RequestContext;
import org.a2aproject.sdk.server.config.DefaultValuesConfigProvider;
import org.a2aproject.sdk.server.events.EventQueueUtil;
import org.a2aproject.sdk.server.events.InMemoryQueueManager;
import org.a2aproject.sdk.server.events.MainEventBus;
import org.a2aproject.sdk.server.events.MainEventBusProcessor;
import org.a2aproject.sdk.server.tasks.AgentEmitter;
import org.a2aproject.sdk.server.tasks.InMemoryPushNotificationConfigStore;
import org.a2aproject.sdk.server.tasks.InMemoryTaskStore;
import org.a2aproject.sdk.server.tasks.PushNotificationSender;
import org.a2aproject.sdk.server.util.async.AsyncExecutorProducer;
import org.a2aproject.sdk.spec.A2AError;
import org.a2aproject.sdk.spec.EventKind;
import org.a2aproject.sdk.spec.Message;
import org.a2aproject.sdk.spec.MessageSendParams;
import org.a2aproject.sdk.spec.Task;
import org.a2aproject.sdk.spec.TaskQueryParams;
import org.a2aproject.sdk.spec.TextPart;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * The delegating-executor pattern proposed for crossing delegations (companion of
 * CrossingDelegationPoolTest). Two agents A and B, each served by a DefaultRequestHandler whose agents run on
 * the SDK's default agent pool (AsyncExecutorProducer, META-INF/a2a-defaults.properties: core 5, max 50, queue
 * 100). A delegating turn calls {@code emitter.startWork()}, submits its outbound call to the agent's delegation
 * executor and returns its agent-pool thread at once; the delegation task makes the blocking SendMessage to the
 * other agent (its {@code onMessageSend}, in process), then calls {@code emitter.complete()}.
 * <p>
 * Delegation executor: {@code cached} = {@code Executors.newCachedThreadPool()}; {@code bounded} = a second pool
 * built by AsyncExecutorProducer, the agent pool's shape (core 5, then a queue of 100).
 * <p>
 * Chains: k start at each agent; {@code hops = 2}: X -> Y (the callee answers on its agent-pool thread);
 * {@code hops = 3}: X -> Y -> X (the middle turn delegates again). A barrier makes the 2k outer delegation tasks
 * all run before any of them sends its nested call (one interleaving, forced).
 * <p>
 * Wait: {@code sdk} = the delegation task takes what the blocking {@code onMessageSend} returns as the answer;
 * {@code terminal} = the delegation task then waits, on its thread, until the callee's task is in a terminal
 * state (polling {@code onGetTask}), i.e. the wait A2A v1.0.0 l.448 describes for a blocking call.
 * <p>
 * A chain counts as finished when its outer task is COMPLETED within the deadline (20 s).
 */
class DelegationExecutorPoolTest {

    private static final int K = 5;
    private static final long DEADLINE_S = 20;

    private final List<MainEventBusProcessor> processors = new ArrayList<>();
    private final List<ExecutorService> pools = new ArrayList<>();

    @AfterEach
    void stop() {
        processors.forEach(EventQueueUtil::stop);
        pools.forEach(ExecutorService::shutdownNow);
    }

    /** A pool built by AsyncExecutorProducer from the default configuration (the SDK's default agent pool). */
    private ThreadPoolExecutor defaultPool() throws Exception {
        DefaultValuesConfigProvider config = new DefaultValuesConfigProvider();
        Method init = DefaultValuesConfigProvider.class.getDeclaredMethod("init");
        init.setAccessible(true);
        init.invoke(config);
        AsyncExecutorProducer producer = new AsyncExecutorProducer();
        Field f = AsyncExecutorProducer.class.getDeclaredField("configProvider");
        f.setAccessible(true);
        f.set(producer, config);
        producer.init();
        ThreadPoolExecutor pool = (ThreadPoolExecutor) producer.produce();
        pools.add(pool);
        return pool;
    }

    private ThreadPoolExecutor delegationPool(boolean bounded) throws Exception {
        if (bounded) {
            return defaultPool();
        }
        ThreadPoolExecutor pool = (ThreadPoolExecutor) Executors.newCachedThreadPool();
        pools.add(pool);
        return pool;
    }

    private RequestHandler handler(AgentExecutor agent, Executor agentPool) {
        InMemoryTaskStore store = new InMemoryTaskStore();
        MainEventBus bus = new MainEventBus();
        InMemoryQueueManager queues = new InMemoryQueueManager(store, bus);
        MainEventBusProcessor p = new MainEventBusProcessor(bus, store, PushNotificationSender.NOOP, queues);
        EventQueueUtil.start(p);
        processors.add(p);
        ExecutorService consumers = Executors.newCachedThreadPool();
        pools.add(consumers);
        return DefaultRequestHandler.builder()
                .agentExecutor(agent)
                .taskStore(store)
                .queueManager(queues)
                .pushConfigStore(new InMemoryPushNotificationConfigStore())
                .mainEventBusProcessor(p)
                .executor(agentPool)
                .eventConsumerExecutor(consumers)
                .authorizationRequired(false)
                .build();
    }

    private static MessageSendParams send(String text) {
        return MessageSendParams.builder()
                .message(Message.builder().messageId("m-" + text).role(Message.Role.ROLE_USER)
                        .parts(new TextPart(text)).build())
                .build();
    }

    private static String describe(EventKind kind) {
        if (kind instanceof Task t) {
            return t.status().state().name();
        }
        return kind == null ? "null" : kind.getClass().getSimpleName();
    }

    /** Polls the task until it is in a terminal state; returns it, or the last read if the deadline passes. */
    private static Task waitTerminal(RequestHandler h, String id, long deadlineNanos) throws InterruptedException {
        Task t = h.onGetTask(new TaskQueryParams(id), null);
        while ((t == null || !t.status().state().isFinal()) && System.nanoTime() < deadlineNanos) {
            Thread.sleep(5);
            t = h.onGetTask(new TaskQueryParams(id), null);
        }
        return t;
    }

    private static void count(Map<String, AtomicInteger> m, String key) {
        m.computeIfAbsent(key, x -> new AtomicInteger()).incrementAndGet();
    }

    /** Runs k chains from each agent; returns how many of the 2k outer tasks are COMPLETED by the deadline. */
    private int chains(boolean bounded, int hops, boolean terminalWait, int k) throws Exception {
        ThreadPoolExecutor poolA = defaultPool();
        ThreadPoolExecutor poolB = defaultPool();
        ThreadPoolExecutor dlgA = delegationPool(bounded);
        ThreadPoolExecutor dlgB = delegationPool(bounded);
        assertEquals(5, poolA.getCorePoolSize());
        if (bounded) {
            assertEquals(5, dlgA.getCorePoolSize());
        }
        CyclicBarrier outerCalls = new CyclicBarrier(2 * k);
        Map<String, AtomicInteger> nested = new ConcurrentHashMap<>();
        AtomicReference<RequestHandler> a = new AtomicReference<>();
        AtomicReference<RequestHandler> b = new AtomicReference<>();
        class Delegating implements AgentExecutor {
            final AtomicReference<RequestHandler> other;
            final Executor delegation;

            Delegating(AtomicReference<RequestHandler> other, Executor delegation) {
                this.other = other;
                this.delegation = delegation;
            }

            @Override
            public void execute(RequestContext context, AgentEmitter emitter) throws A2AError {
                String text = context.getUserInput();
                boolean outer = text.startsWith("outer");
                if (!outer && !text.startsWith("middle")) {
                    emitter.complete();                       // leaf: answers on the agent-pool thread
                    return;
                }
                String next = (outer && hops == 3 ? "middle" : "leaf") + text.substring(text.indexOf('-'));
                emitter.startWork();
                delegation.execute(() -> {
                    try {
                        if (outer) {
                            outerCalls.await(10, TimeUnit.SECONDS);
                        }
                        EventKind r = other.get().onMessageSend(send(next), null);   // blocking SendMessage
                        String how = "returned " + describe(r);
                        if (terminalWait && r instanceof Task t && !t.status().state().isFinal()) {
                            Task done = waitTerminal(other.get(), t.id(), Long.MAX_VALUE);
                            how += " then " + describe(done);
                        }
                        count(nested, how);
                        emitter.complete();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } catch (Exception e) {
                        count(nested, "threw " + e.getClass().getSimpleName() + ": " + e.getMessage());
                        emitter.fail();
                    }
                });
            }

            @Override
            public void cancel(RequestContext context, AgentEmitter emitter) throws A2AError {
            }
        }
        a.set(handler(new Delegating(b, dlgA), poolA));
        b.set(handler(new Delegating(a, dlgB), poolB));
        ExecutorService clients = Executors.newCachedThreadPool();
        pools.add(clients);
        List<Future<EventKind>> calls = new ArrayList<>();
        List<RequestHandler> at = new ArrayList<>();
        for (int i = 0; i < k; i++) {
            String n = String.valueOf(i);
            calls.add(clients.submit(() -> a.get().onMessageSend(send("outer-A" + n), null)));
            at.add(a.get());
            calls.add(clients.submit(() -> b.get().onMessageSend(send("outer-B" + n), null)));
            at.add(b.get());
        }
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(DEADLINE_S);
        Map<String, AtomicInteger> client = new TreeMap<>();
        int completed = 0;
        for (int i = 0; i < calls.size(); i++) {
            EventKind r;
            try {
                r = calls.get(i).get(Math.max(1, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
            } catch (java.util.concurrent.TimeoutException e) {
                count(client, "call still waiting");
                continue;
            } catch (java.util.concurrent.ExecutionException e) {
                count(client, "call threw " + e.getCause().getClass().getSimpleName());
                continue;
            }
            count(client, "call returned " + describe(r));
            if (r instanceof Task t) {
                Task end = waitTerminal(at.get(i), t.id(), deadline);
                if (end != null && end.status().state().name().equals("TASK_STATE_COMPLETED")) {
                    completed++;
                }
            }
        }
        System.out.println("AB10-DLG delegation=" + (bounded ? "bounded" : "cached") + " hops=" + hops + " wait="
                + (terminalWait ? "terminal" : "sdk") + " k=" + k + ": " + completed + " of " + (2 * k)
                + " outer tasks COMPLETED in " + DEADLINE_S + " s; clients " + client + "; nested calls "
                + new TreeMap<>(nested) + "; agent pool A active " + poolA.getActiveCount() + " queued "
                + poolA.getQueue().size() + ", B active " + poolB.getActiveCount() + " queued "
                + poolB.getQueue().size() + "; delegation pool A active " + dlgA.getActiveCount() + " queued "
                + dlgA.getQueue().size() + ", B active " + dlgB.getActiveCount() + " queued " + dlgB.getQueue().size());
        return completed;
    }

    // (a) unbounded delegation executor, two-hop crossing chains.
    @Test
    void cachedTwoHopSdkWait() throws Exception {
        assertEquals(2 * K, chains(false, 2, false, K));
    }

    @Test
    void cachedTwoHopTerminalWait() throws Exception {
        assertEquals(2 * K, chains(false, 2, true, K));
    }

    // (b) bounded delegation executor (agent-pool shape), three-hop crossing chains.
    @Test
    void boundedThreeHopSdkWait() throws Exception {
        assertEquals(2 * K, chains(true, 3, false, K));
    }

    @Test
    void boundedThreeHopTerminalWait() throws Exception {
        assertEquals(2 * K, chains(true, 3, true, K));
    }

    // Controls: bounded with two hops; cached with three hops; bounded three hops below the core size.
    @Test
    void boundedTwoHopTerminalWait() throws Exception {
        assertEquals(2 * K, chains(true, 2, true, K));
    }

    @Test
    void cachedThreeHopTerminalWait() throws Exception {
        assertEquals(2 * K, chains(false, 3, true, K));
    }

    @Test
    void boundedThreeHopTerminalWaitBelowCore() throws Exception {
        assertEquals(2 * (K - 1), chains(true, 3, true, K - 1));
    }
}
