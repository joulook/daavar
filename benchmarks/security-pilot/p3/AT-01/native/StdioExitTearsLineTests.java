/*
 * P3 row AT-01 (java-sdk form), native test. Not part of java-sdk; copied into a git-archive copy of the pin
 * (779893c0) as mcp-test/src/test/java/io/modelcontextprotocol/modern/client/StdioExitTearsLineTests.java.
 */

package io.modelcontextprotocol.modern.client;

import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import io.modelcontextprotocol.json.McpJsonDefaults;
import io.modelcontextprotocol.json.McpJsonMapper;
import org.junit.jupiter.api.RepeatedTest;

import static io.modelcontextprotocol.modern.server.ModernTestFixtures.meta;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The stdio server process (the SDK's own {@link StdioTestServer}, which serves with
 * {@code new StdioMcpTransport(...).start().block()} as docs/server-modern.md shows) is writing a response line larger
 * than the pipe when the client closes the server's stdin, the client shutdown of the stdio transport. The client then
 * stops reading for a moment and afterwards reads stdout to EOF. Every line it reads must be a whole JSON-RPC message
 * ("The server MUST NOT write anything to its stdout that is not a valid MCP message", basic/transports/stdio).
 */
class StdioExitTearsLineTests {

	private static final int TEXT_BYTES = 1 << 20; // 1 MiB of result text, far above a 64 KiB pipe

	// How long the client stops reading after closing stdin (system property at01.pauseMs, default 500). Against a
	// bounded close (500 ms): shorter = the client drains within the bound, longer = it does not.
	private static final long PAUSE_MS = Long.getLong("at01.pauseMs", 500);

	private final McpJsonMapper jsonMapper = McpJsonDefaults.getMapper();

	@RepeatedTest(5)
	void serverExitAfterEofLeavesNoPartialLine() throws Exception {
		String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
		Process server = new ProcessBuilder(java, "-cp", System.getProperty("java.class.path"),
				StdioTestServer.class.getName())
			.redirectError(ProcessBuilder.Redirect.DISCARD)
			.start();
		try {
			// StdioTestServer's default tool answers with its own name as the text.
			String name = "x".repeat(TEXT_BYTES);
			Map<String, Object> call = Map.of("jsonrpc", "2.0", "id", 1, "method", "tools/call", "params",
					Map.of("_meta", meta(), "name", name));
			OutputStream toServer = server.getOutputStream();
			toServer.write((this.jsonMapper.writeValueAsString(call) + "\n").getBytes(StandardCharsets.UTF_8));
			toServer.flush();

			InputStream fromServer = server.getInputStream();
			ByteArrayOutputStream read = new ByteArrayOutputStream();
			int first = fromServer.read(); // the response has started: the writer is inside the line
			assertThat(first).isNotNegative();
			read.write(first);

			toServer.close(); // EOF on the server's stdin
			Thread.sleep(PAUSE_MS); // not reading for a while
			read.writeBytes(fromServer.readAllBytes()); // then read stdout to EOF
			assertThat(server.waitFor(20, TimeUnit.SECONDS)).isTrue();

			String output = read.toString(StandardCharsets.UTF_8);
			System.out.println("AT01-NATIVE bytes=" + output.length() + " endsWithNewline=" + output.endsWith("\n")
					+ " exit=" + server.exitValue() + " pauseMs=" + PAUSE_MS);
			assertThat(output).as("stdout ends with a whole line").endsWith("\n");
			for (String line : output.split("\n")) {
				Map<?, ?> message = this.jsonMapper.readValue(line, Map.class);
				assertThat(message.get("id")).isEqualTo(1);
			}
		}
		finally {
			server.destroyForcibly().waitFor();
		}
	}

}
