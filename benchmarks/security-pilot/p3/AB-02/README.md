# P3 row AB-02: JWS key trust for signed Agent Cards, model only

Clause: A2A v1.0.0 §8.4.3
(`git show v1.0.0:docs/specification.md`, l.2092-2110): "Clients verifying Agent Card signatures **MUST**: [...] 2.
Retrieve the public key using the `kid` and `jku` (or from a trusted key store) [...] 6. Verify the signature against
the canonicalized payload"; "Clients **MAY** maintain a trusted key store for known agent providers"; "Expired or revoked
keys **MUST NOT** be used for verification".

Properties (monitor, `rust/src/env.rs`):
- **P-anchor** (ours; not a MUST: step 2 allows the card's own `kid`+`jku`): a card is accepted only
  under a key of the configured trust anchor.
- **P-rev** (the MUST above, in causal form): no card is accepted under a key whose revocation is in the acceptance's
  causal past, taken over the messages the client has read (an unread buffered message does not count). Expiry is not
  modelled; a revocation concurrent with the acceptance is not a violation.

## Step 0: no mechanism at these revisions

Neither a2a-java nor a2a-rs at these revisions verifies Agent Card signatures or caches verification keys (read with `git show`/`git grep` at each rev):
- a2a-java 369ee867, 3f321f1c, upstream/main bc7f9d74: `spec/.../spec/AgentCardSignature.java:36` (data record),
  `spec/.../spec/AgentCard.java:58` (field); card fetch `http-client/.../client/http/A2ACardResolver.java:237-253`
  (`getAgentCard`) and 288-321 (`fetchAgentCard`: HTTP GET, JSON parse 315-318, return); no JOSE/JWS/JWK class or
  dependency; `signatures` used only by builders, copies, conversions. `server/AgentCardCacheMetadata.java` (HTTP
  cache headers for the served card) is not a key cache.
- a2a-rs 7b6de5d, 4842220, upstream/main b874531 (and our fork at 9235453): `a2a/src/agent_card.rs:57` (field),
  :650 (struct); `a2a-client/src/agent_card.rs:23-46` (`resolve`: GET, JSON parse, return); only `a2a-pb/src/pbconv.rs`
  conversions touch signatures. `rcgen`/`ring` serve TLS certificates and, in `a2a-slimrpc` tests, SLIM identity keys
  and a JWKS; none verifies a card.
Hence a model-only cell; classification fixed before any run: design absence confirmation.

## Programs (`rust/src`, one TraceForge binary `tf_secp3_ab02`)

| form | side | what |
|---|---|---|
| `spec` | spec | §8.4.3 as written under readings R1-R4 (`client.rs` header): per card, retrieve by `kid`+`jku` or from the trusted store (nondet); revocation state from the trust anchor, fetched after the card's receipt |
| `spec-anchor` | spec | strengthening (ours): trusted store only |
| `anchor` | impl | hypothetical client design (ours): key from the trust anchor at each verification (same path as `spec-anchor`; the "fixed" form) |
| `jku` | impl | hypothetical client design (ours): key from the host the card's `jku` names |
| `cache` | impl | hypothetical client design (ours): trust anchor with a key cache initialised (one fetch of KA) before any card is processed |
| `probe` | impl | non-vacuity: `anchor` treating Revoked as Valid |

Environment (identical for all forms, `env.rs`): `anchor` (trust store {KA} with A's revocation; also A's honest JWKS
host, which drops KA at revocation), `xhost` (a second adversary-controlled process: the attacker's key host, answers
every fetch with Valid, serving KX and a stolen KA), `owner` (A's operator, revokes KA), `adv` (K = 2 inject; it waits
for the client's `Done` after each card, or with `nowait` never waits; no per-action wait choice; menu stop, c1 card {kid KX, jku HostX, signed KX}, c2 {KA, HostA, stolen KA}, c3 {KA,
HostX, stolen KA}, c4 query KA's state at the anchor), `user` (visible: `Result{req,kid,jku,ok}`, `End`), `monitor`.
P-rev uses a ghost bit `g` ("revocation of KA in the sender's causal past"; a one-entry vector clock), ORed when a
message is consumed (`take`/`next`, not when it is buffered), attached to every hidden send, never read for a decision
(`msgs.rs`, `env.rs` `Proc`). `seq`: the revocation completes before client and adversary start (`Go`); `seq` therefore
excludes a stale cache by definition (the revocation precedes the fill). `conc`: free; a fill before the revocation can
then violate P-rev whenever a later KA acceptance has consumed a causal chain from the revocation: staleness on one
causal chain, not a race.

Copied (cited in file headers): structure of `main.rs`, `env.rs`, `msgs.rs`, `scripts/run-tf.sh` from P3 row AB-06
(this branch's base, Daavar main e1c755e); the id wiring message and the visible verdict from pilot row 1
(`benchmarks/security-pilot/row1/port-rust/src/{main,msgs}.rs`).

ARGS `<form>,<seq|conc>[,plain|verdict|anc|rev][,nowait]`. Visible `user` (+ `monitor` in `verdict`); fifo; one notifier.
No JMC cell: there is no SDK code to port.

## Commands (TraceForge 9296694, fifo)

```
cd rust && cargo build --release --offline -j 2 && bash ../scripts/run-tf.sh <fresh outdir>
python3 -I ../scripts/classify.py <outdir>/join-<spec>-<form>-<sched>-verdict.out
```

## Results

Monitor runs, counted as N of M model executions violating the property (TraceForge: M = execs + blocked; every
assertions-off control has blocked = 0, so violating = blocked = failed assertions). Adversary waits for `Done` (the
default):

| program | P-anchor seq | P-anchor conc | P-rev seq | P-rev conc |
|---|---|---|---|---|
| `spec` (text) | **6816 of 27936** | **4384 of 18192** | 0 of 27936 | 0 of 18192 |
| `spec-anchor` | 0 of 9504 | 0 of 5856 | 0 of 9504 | 0 of 5856 |
| `anchor` | 0 of 9504 | 0 of 5856 | 0 of 9504 | 0 of 5856 |
| `jku` | **2688 of 7776** | **1472 of 4416** | **2688 of 7776** | **176 of 4416** |
| `cache` | 0 of 16000 | 0 of 13460 | 0 of 16000 (seq excludes it by definition) | **528 of 13460** |
| `probe` | 0 of 9504 | 0 of 5856 | **6528 of 9504** | **2288 of 5856** |

Adversary with `nowait` (never waits for `Done`):

| program | P-anchor seq | P-anchor conc | P-rev seq | P-rev conc |
|---|---|---|---|---|
| `spec` (text) | **192384 of 625952** | **121576 of 402324** | 0 of 625952 | 0 of 402324 |
| `spec-anchor` | 0 of 105696 | 0 of 62064 | 0 of 105696 | 0 of 62064 |
| `anchor` | 0 of 105696 | 0 of 62064 | 0 of 105696 | 0 of 62064 |
| `jku` | **22368 of 57440** | **10384 of 29472** | **22368 of 57440** | **1564 of 29472** |
| `cache` | 0 of 114048 | 0 of 80572 | 0 of 114048 | **5148 of 80572** |
| `probe` | 0 of 105696 | 0 of 62064 | **87616 of 105696** | **33672 of 62064** |

Joins (adversary waits), as uncovered words, verdict mode (visible `user` and the monitor's `Verdict`), seq / conc:

| impl | vs `spec` | vs `spec-anchor` |
|---|---|---|
| `anchor` | conforms / conforms | conforms / conforms |
| `jku` | 6 / 2 uncovered words, all Verdict rev=false | 10 / 10 uncovered words |
| `cache` | conforms / 4 uncovered words, all rev=false | conforms / 4 uncovered words |
| `probe` | 10 / 10 uncovered words | 10 / 10 uncovered words |
| `spec` | - | 8 / 12 uncovered words, all anc=false |

Plain mode (visible `user` only): `cache` conc conforms to both spec programs (0 uncovered words): without the visible
verdict the join does not see the causal dependency on the revocation. `results/classify.txt` lists every uncovered
verdict-mode word by (Verdict, accepted cards).

Verdicts.
1. Row: **design absence confirmation**: neither a2a-java nor a2a-rs at these revisions verifies signed cards or caches
   keys (Step 0).
2. P-anchor is a **spec gap**: the §8.4.3 text (kid+jku branch) violates it (KX accepted from the attacker's host);
   the `jku` client's P-anchor violations are covered by `spec`. Only the strengthening `spec-anchor` excludes them.
3. P-rev is a literal MUST. The hypothetical `jku` design (a stolen KA served by the attacker's host after revocation,
   also sequentially) and the hypothetical `cache` design (a fill before the revocation, stale on one causal chain; `seq`
   excludes it by definition) violate it and are not covered by `spec`. The hypothetical `anchor` design (fetch per
   verification) and both spec programs give 0 in every modelled execution, with and without the adversary waiting.
4. The MUST names no revocation source (R2): a client that follows the text's kid+jku branch has no place to learn a
   revocation unless it also consults an authority; `spec` does so by our reading.

Bounded models (one agent key, one attacker key, adversary K = 2), not runs of any SDK.
