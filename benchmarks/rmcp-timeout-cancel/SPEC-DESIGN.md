# rmcp-timeout-cancel: specification design

Scenario: one connection after start-up. The client sends one `tools/call` (id 1). The server answers with a
result or an error, at any time, or never. The client's timer may fire at any time. After the call returns, the
client closes the connection. Size: 1 request, at most 1 cancellation.

Roles: `client` (under check), `server` (environment, `rust/src/env.rs`). Model: fifo.

The specification program (`rust/src/spec.rs`) is one process that at each step chooses one action: send the
request, send a cancellation, close, read, end. Nothing is sent after the close. It covers the rules on which
requests a cancellation may reference, and nothing else of the text.

| clause | text | in the program |
|---|---|---|
| id of the cancellation | stdio.mdx:78-79 | `Cancelled` carries the id of the request |
| first clause | cancellation.mdx:68-69, "previously issued by the client" | `Cancel` only after `Request` |
| second clause | cancellation.mdx:70, "believed to still be in-progress"; cancellation.mdx:113-117 | `in-progress`, the reading under check: no `Cancel` after the response for the request was read; `issued`, the relaxed baseline: clause off |
| server after a cancellation | stdio.mdx:81-82, "MUST NOT send any further messages for it" | environment: no answer once the `Cancelled` for the pending request was read |
| crossing | cancellation.mdx:86-89 | a `Cancel` before the read may cross the response; allowed in both |

The timeout rule (cancellation.mdx:48-50, SHOULD cancel and stop waiting) is not an obligation in the program: the
client may or may not cancel.

Mutants: `mutant1` wrong id, `mutant2` cancellation of an unissued request, `mutant3` second clause off.
