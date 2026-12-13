// Copied from P3 AT-09 (benchmarks/security-pilot/p3/AT-09/adversary/adv.rs, itself pilot row 1's adv.rs). AB-05
// changes: this header, the assertion message, and a third declared type Stream (a stream id, the API note's
// ChannelId Obj, learned from a subscribe's answer; used by the disconnect variant's `resume`), as in Adv.java.
//! A user-space cut of the Rust adversary API (`traceforge::adv` is not built),
//! mirroring adversary/bench/secpilot/row1/Adv.java: a principal, a knowledge set K (insertion-ordered values
//! per declared type; `pick` = `(0..n).nondet()`, index 0 = min(S)), actions (name, enabledness, body), and the
//! loop: at most `k_steps` times choose stop (index 0) or one enabled action and perform it. Only what row 1
//! needs: client calls that wait for their reply (always_wait = true); no observe, relay, replay or inject.
use traceforge::Nondet;

#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Type {
    Task,
    Config,
    Stream,
}

#[derive(Default)]
pub struct Knowledge {
    tasks: Vec<String>,
    configs: Vec<String>,
    streams: Vec<String>,
}

impl Knowledge {
    pub fn seed(tasks: &[&str], configs: &[&str]) -> Self {
        let mut k = Knowledge::default();
        tasks.iter().for_each(|t| k.learn(Type::Task, t));
        configs.iter().for_each(|c| k.learn(Type::Config, c));
        k
    }
    fn list(&mut self, t: Type) -> &mut Vec<String> {
        match t {
            Type::Task => &mut self.tasks,
            Type::Config => &mut self.configs,
            Type::Stream => &mut self.streams,
        }
    }
    pub fn learn(&mut self, t: Type, v: &str) {
        let l = self.list(t);
        if !l.iter().any(|x| x == v) {
            l.push(v.to_string());
        }
    }
    pub fn has(&mut self, t: Type) -> bool {
        !self.list(t).is_empty()
    }
    pub fn pick(&mut self, t: Type) -> String {
        let l = self.list(t).clone();
        l[(0..l.len()).nondet()].clone()
    }
}

pub struct Action {
    pub name: &'static str,
    pub enabled: fn(&mut Knowledge) -> bool,
    pub body: Box<dyn Fn(&mut Knowledge)>,
}

pub struct Adversary {
    pub principal: &'static str,
    k_steps: usize,
    k: Knowledge,
    actions: Vec<Action>,
}

impl Adversary {
    pub fn new(principal: &'static str, k_steps: usize, k0: Knowledge, always_wait: bool) -> Self {
        assert!(always_wait, "AB-05 builds always_wait = true only");
        Adversary { principal, k_steps, k: k0, actions: Vec::new() }
    }
    pub fn cap(mut self, a: Action) -> Self {
        self.actions.push(a);
        self
    }
    pub fn run(mut self) {
        for _ in 0..self.k_steps {
            let enabled: Vec<usize> =
                (0..self.actions.len()).filter(|&i| (self.actions[i].enabled)(&mut self.k)).collect();
            let choice = (0..enabled.len() + 1).nondet(); // 0 = stop
            if choice == 0 {
                return;
            }
            (self.actions[enabled[choice - 1]].body)(&mut self.k);
        }
    }
}
