//! The vocabulary of P3 row AB-02 (JWS key trust for signed Agent Cards). Model only: neither a2a-java nor
//! a2a-rs verifies Agent Card signatures at the pins or on main (README "Step 0").
//! Shape copied from P3 row AB-06 (`benchmarks/security-pilot/p3/AB-06/rust/src/msgs.rs`, Daavar main
//! e1c755e): principals as values, notes to a plain monitor; the requests and notes are this row's.
//!
//! Visible: `user` (the verifying client's caller, receives one `Result` per card) and, in
//! `verdict` mode, `monitor` (its `Verdict` to itself). Every other message travels between hidden
//! roles. Hidden messages carry `g`, a ghost bit: "the revocation of KA is in the sender's causal
//! past" (a one-entry vector clock), taken over the messages a process has read (`env.rs` `Proc`). Every process that can
//! lie on a path to a client acceptance (anchor, xhost, owner, adversary, client) ORs it at every
//! consumption through `take`/`next` and attaches it to every hidden send; no process reads it for a decision. Exceptions, all
//! terminal observation paths: `user` and `monitor` keep no bit; `Result`, `End`, `NFin`, `Verdict`,
//! `Wire` carry none; `NAccept` carries the client's bit for the monitor.

use traceforge::thread::ThreadId;

/// Keys. `KA`: agent A's signing key, the one key of the client's configured trust anchor; the
/// adversary holds a stolen copy, and A's operator revokes it. `KX`: the adversary's own key,
/// never in the trust anchor.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum Key {
    KA,
    KX,
}

/// Key-set hosts a card's `jku` can name. `HostA`: A's honest JWKS endpoint (modelled by the
/// `anchor` process, which removes a key at revocation). `HostX`: the adversary's host (`xhost`).
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum Host {
    HostA,
    HostX,
}

/// What a key host or the trust anchor says about a `kid`.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum KSt {
    Valid,
    Revoked,
    Unknown,
}

/// Every process's thread id, sent once by main (invisibly) before anything else (as pilot row 1's
/// `Wiring`, `benchmarks/security-pilot/row1/port-rust/src/msgs.rs`).
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub struct Ids {
    pub mon: ThreadId,
    pub user: ThreadId,
    pub anchor: ThreadId,
    pub xhost: ThreadId,
    pub client: ThreadId,
    pub adv: ThreadId,
    pub owner: ThreadId,
}

/// Who sent a `Fetch` (the servers answer by role).
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum Who {
    Client,
    Adv,
}

#[derive(Clone, PartialEq, Hash, Debug)]
pub enum Msg {
    // ---- adversary -> client (hidden): an injected signed card (A2A v1.0.0 §8.4.2: protected
    // header with `kid` and optional `jku`); `sig` = the key that actually signed it.
    Card { req: u32, kid: Key, jku: Host, sig: Key, g: bool },
    /// client -> adversary: the card was processed (the inject's reply; the adversary waits).
    Done { req: u32, g: bool },
    // ---- client -> user (VISIBLE): the verification outcome of card `req` (its kid and jku).
    Result { req: u32, kid: Key, jku: Host, ok: bool },
    /// client -> user (VISIBLE): no more cards (carries no ghost bit).
    End,
    // ---- client / adversary -> anchor or xhost (hidden): retrieve the key `kid`.
    Fetch { kid: Key, from: Who, g: bool },
    /// The answer to `Fetch`.
    KeyIs { kid: Key, st: KSt, g: bool },
    // ---- owner (A's operator) -> anchor: revoke KA; the anchor answers `Revoked`.
    Revoke { g: bool },
    Revoked { g: bool },
    /// owner -> client, adversary: `seq` schedule only, the revocation is done.
    Go { g: bool },
    /// A process's last message to a server or to `user`.
    Bye { g: bool },
    /// main -> every hidden process (invisible, first message): the thread ids.
    Wire(Ids),
    // ---- client -> monitor (invisible notes) ----
    /// The client accepted a card under key `key`; `g` = the client's ghost bit at that step.
    /// Sent in the accepting step, before the `Result` that exposes it.
    NAccept { key: Key, g: bool },
    /// The client's last note.
    NFin,
    // ---- monitor -> itself (VISIBLE in `verdict` mode) ----
    /// `anc`: P-anchor held in this execution; `rev`: P-rev held.
    Verdict { anc: bool, rev: bool },
}

/// The configured trust anchor (the client's trusted key store): `kid -> key`, here {KA}.
pub const ANCHOR_KEYS: [Key; 1] = [Key::KA];
