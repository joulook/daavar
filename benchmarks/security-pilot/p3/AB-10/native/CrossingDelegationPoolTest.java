package org.a2aproject.sdk.server.requesthandlers;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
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
import org.a2aproject.sdk.spec.Message;
import org.a2aproject.sdk.spec.MessageSendParams;
import org.a2aproject.sdk.spec.TextPart;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * Two agents A and B, each served by a DefaultRequestHandler whose agents run on the SDK's default agent pool
 * (AsyncExecutorProducer with META-INF/a2a-defaults.properties: core 5, max 50, queue 100). Each agent delegates
 * to the other with a blocking SendMessage (the default, A2A v1.0.0 l.448) and waits for the answer inside
 * {@code execute}, as an agent using the SDK client's non-streaming {@code Client.sendMessage} does; the call
 * goes to the other handler's {@code onMessageSend} in process (the transport is left out). k delegation chains
 * start at each agent; each chain has depth 1 and visits no agent twice. The barrier makes the k outer turns of
 * both agents run before any nested call is submitted (one of the interleavings, forced). With k = core every pool
 * thread holds a turn that waits for a nested turn queued behind it on the other agent: no chain completes. With
 * k = core - 1 every chain completes.
 */
class CrossingDelegationPoolTest {

    private final List<MainEventBusProcessor> processors = new ArrayList<>();
    private final List<ExecutorService> pools = new ArrayList<>();

    @AfterEach
    void stop() {
        processors.forEach(EventQueueUtil::stop);
        pools.forEach(ExecutorService::shutdownNow);
    }

    /** The SDK's default agent pool, built by AsyncExecutorProducer from the default configuration. */
    private ThreadPoolExecutor defaultAgentPool() throws Exception {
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

    /** Runs k chains from each agent; returns how many of the 2k finish within the deadline. */
    private int crossingChains(int k) throws Exception {
        ThreadPoolExecutor poolA = defaultAgentPool();
        ThreadPoolExecutor poolB = defaultAgentPool();
        assertEquals(5, poolA.getCorePoolSize());
        CyclicBarrier outerTurns = new CyclicBarrier(2 * k);
        AtomicReference<RequestHandler> a = new AtomicReference<>();
        AtomicReference<RequestHandler> b = new AtomicReference<>();
        class Delegating implements AgentExecutor {
            final AtomicReference<RequestHandler> other;

            Delegating(AtomicReference<RequestHandler> other) {
                this.other = other;
            }

            @Override
            public void execute(RequestContext context, AgentEmitter emitter) throws A2AError {
                String text = context.getUserInput();
                if (text.startsWith("outer")) {
                    try {
                        outerTurns.await(10, TimeUnit.SECONDS);
                    } catch (Exception e) {
                        emitter.fail();
                        return;
                    }
                    other.get().onMessageSend(send("nested-" + text), null);   // blocking SendMessage
                }
                emitter.complete();
            }

            @Override
            public void cancel(RequestContext context, AgentEmitter emitter) throws A2AError {
            }
        }
        a.set(handler(new Delegating(b), poolA));
        b.set(handler(new Delegating(a), poolB));
        ExecutorService clients = Executors.newCachedThreadPool();
        pools.add(clients);
        List<Future<?>> chains = new ArrayList<>();
        for (int i = 0; i < k; i++) {
            String n = String.valueOf(i);
            chains.add(clients.submit(() -> a.get().onMessageSend(send("outer-A" + n), null)));
            chains.add(clients.submit(() -> b.get().onMessageSend(send("outer-B" + n), null)));
        }
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        int done = 0;
        for (Future<?> c : chains) {
            try {
                c.get(Math.max(1, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
                done++;
            } catch (java.util.concurrent.TimeoutException e) {
                // still waiting
            }
        }
        System.out.println("AB10 k=" + k + ": " + done + " of " + (2 * k) + " chains finished in 20 s; pool A active "
                + poolA.getActiveCount() + " queued " + poolA.getQueue().size() + ", pool B active "
                + poolB.getActiveCount() + " queued " + poolB.getQueue().size());
        return done;
    }

    @Test
    void crossingChainsAtCoreSizeFinish() throws Exception {
        assertEquals(10, crossingChains(5), "crossing delegation chains deadlocked on the default agent pool");
    }

    @Test
    void crossingChainsBelowCoreSizeFinish() throws Exception {
        assertEquals(8, crossingChains(4));
    }
}
