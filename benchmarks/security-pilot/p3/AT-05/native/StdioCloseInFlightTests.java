/*
 * P3 AT-05 native test (java-sdk 779893c0): closeGracefully completes while a write of an in-flight request is
 * still running on the writer thread; the line is then written after the completion. The client reads: the write
 * is released when the close completes or after 100 ms, whichever is first, within the bounded fix's wait (500 ms).
 * Fail at the pin and pass at the fix are timing-dependent (scheduling delays can change either), not guaranteed.
 * Placed at
 * mcp-test/src/test/java/io/modelcontextprotocol/modern/server/transport/.
 */

package io.modelcontextprotocol.modern.server.transport;

import java.io.ByteArrayOutputStream;
import java.io.OutputStream;
import java.io.PipedInputStream;
import java.io.PipedOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import io.modelcontextprotocol.common.McpTransportContext;
import io.modelcontextprotocol.json.McpJsonDefaults;
import io.modelcontextprotocol.modern.JsonRpc.JSONRPCNotification;
import io.modelcontextprotocol.modern.JsonRpc.JSONRPCRequest;
import io.modelcontextprotocol.modern.JsonRpc.JSONRPCResponse;
import io.modelcontextprotocol.modern.server.McpRequestManager;
import io.modelcontextprotocol.modern.server.McpTransportResponse;
import org.junit.jupiter.api.RepeatedTest;
import reactor.core.publisher.Mono;

import static org.assertj.core.api.Assertions.assertThat;

class StdioCloseInFlightTests {

	/** stdout whose write blocks until released, ignoring interrupts (as a FileOutputStream write does). */
	static final class SlowOut extends OutputStream {

		final CountDownLatch entered = new CountDownLatch(1);

		final CountDownLatch release = new CountDownLatch(1);

		final CountDownLatch written = new CountDownLatch(1);

		final AtomicBoolean completed = new AtomicBoolean();

		final AtomicInteger writesAfterCompletion = new AtomicInteger();

		final ByteArrayOutputStream bytes = new ByteArrayOutputStream();

		@Override
		public void write(int b) {
			write(new byte[] { (byte) b }, 0, 1);
		}

		@Override
		public synchronized void write(byte[] b, int off, int len) {
			this.entered.countDown();
			boolean interrupted = false;
			while (true) {
				try {
					this.release.await();
					break;
				}
				catch (InterruptedException e) {
					interrupted = true;
				}
			}
			if (this.completed.get()) {
				this.writesAfterCompletion.incrementAndGet();
			}
			this.bytes.write(b, off, len);
			this.written.countDown();
			if (interrupted) {
				Thread.currentThread().interrupt();
			}
		}

	}

	static final class OneResult implements McpRequestManager {

		@Override
		public Mono<McpTransportResponse> handle(McpTransportContext c, JSONRPCRequest request) {
			return Mono.just(McpTransportResponse.result(JSONRPCResponse.result(request.id(), Map.of())));
		}

		@Override
		public Mono<McpTransportResponse> handleBlocking(McpTransportContext c, JSONRPCRequest request) {
			return handle(c, request);
		}

		@Override
		public Mono<Void> handleNotification(McpTransportContext c, JSONRPCNotification notification) {
			return Mono.empty();
		}

	}

	@RepeatedTest(5)
	void noWriteAfterCloseGracefullyCompletes() throws Exception {
		PipedOutputStream clientOut = new PipedOutputStream();
		PipedInputStream serverIn = new PipedInputStream(clientOut);
		SlowOut out = new SlowOut();
		StdioMcpTransport transport = new StdioMcpTransport(new OneResult(), McpJsonDefaults.getMapper(), serverIn,
				out);
		transport.start().subscribe();
		clientOut.write("{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\",\"params\":{\"name\":\"t\"}}\n"
			.getBytes(StandardCharsets.UTF_8));
		clientOut.flush();
		// The response's write task is running on the writer thread.
		assertThat(out.entered.await(5, TimeUnit.SECONDS)).isTrue();

		CountDownLatch closed = new CountDownLatch(1);
		transport.closeGracefully().doFinally(s -> {
			out.completed.set(true);
			closed.countDown();
		}).subscribe();
		// The client keeps reading: the blocked write ends when the close completes or after 100 ms, whichever is first.
		boolean completedWhileWriting = closed.await(100, TimeUnit.MILLISECONDS);
		out.release.countDown();
		assertThat(out.written.await(5, TimeUnit.SECONDS)).isTrue();
		assertThat(closed.await(5, TimeUnit.SECONDS)).isTrue();
		clientOut.close();

		System.out.println("AT05-NATIVE completedWhileWriting=" + completedWhileWriting + " writesAfterCompletion="
				+ out.writesAfterCompletion.get());
		assertThat(out.writesAfterCompletion.get()).as("lines written after closeGracefully() completed").isZero();
	}

}
