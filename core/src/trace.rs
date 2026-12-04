/*
 * JSON trace for the browser replay. The format is specified in
 * docs/trace-format.md; this file is the only place that knows its spelling.
 *
 * No serde: a tiny streaming writer is enough, and keeping it here means the
 * core crate stays dependency-free (and compiles to wasm without fuss).
 * Events are written as they happen into one buffer; the header needs the
 * final stats and verdict, so it is assembled around that buffer at the end.
 */
use std::fmt::Write as _;

use crate::sim::{SimConfig, Stats, Violation};
use crate::types::*;

/// Minimal streaming JSON writer. It only tracks whether the next value needs
/// a leading comma; nesting correctness is up to the caller.
pub struct JsonWriter {
    out: String,
    /// True right after `{`, `[` or a key: the next item needs no comma.
    fresh: bool,
}

impl Default for JsonWriter {
    fn default() -> Self {
        JsonWriter::new()
    }
}

impl JsonWriter {
    pub fn new() -> JsonWriter {
        JsonWriter { out: String::new(), fresh: true }
    }

    pub fn into_string(self) -> String {
        self.out
    }

    fn separate(&mut self) {
        if !self.fresh {
            self.out.push(',');
        }
        self.fresh = false;
    }

    pub fn begin_object(&mut self) -> &mut Self {
        self.separate();
        self.out.push('{');
        self.fresh = true;
        self
    }

    pub fn end_object(&mut self) -> &mut Self {
        self.out.push('}');
        self.fresh = false;
        self
    }

    pub fn begin_array(&mut self) -> &mut Self {
        self.separate();
        self.out.push('[');
        self.fresh = true;
        self
    }

    pub fn end_array(&mut self) -> &mut Self {
        self.out.push(']');
        self.fresh = false;
        self
    }

    pub fn key(&mut self, key: &str) -> &mut Self {
        self.separate();
        write_escaped(&mut self.out, key);
        self.out.push(':');
        self.fresh = true;
        self
    }

    pub fn str(&mut self, value: &str) -> &mut Self {
        self.separate();
        write_escaped(&mut self.out, value);
        self
    }

    pub fn num(&mut self, value: u64) -> &mut Self {
        self.separate();
        let _ = write!(self.out, "{value}");
        self
    }

    pub fn bool(&mut self, value: bool) -> &mut Self {
        self.separate();
        self.out.push_str(if value { "true" } else { "false" });
        self
    }

    pub fn null(&mut self) -> &mut Self {
        self.separate();
        self.out.push_str("null");
        self
    }

    pub fn opt_num(&mut self, value: Option<u64>) -> &mut Self {
        match value {
            Some(v) => self.num(v),
            None => self.null(),
        }
    }

    /// Splices already-rendered array items (comma separated, no brackets)
    /// into the array that is currently open.
    fn items(&mut self, rendered: &str) -> &mut Self {
        if !rendered.is_empty() {
            self.separate();
            self.out.push_str(rendered);
        }
        self
    }
}

fn write_escaped(out: &mut String, s: &str) {
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

/// One end of a message: a Raft node, or a client (rendered as `"c1"`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Endpoint {
    Node(NodeId),
    Client(u32),
}

/// Everything the `send` event carries, bundled to keep call sites readable.
pub struct SentMessage<'a> {
    pub id: u64,
    pub from: Endpoint,
    pub to: Endpoint,
    /// `vote`, `vote-resp`, `append`, `append-resp`, `client`, `client-resp`.
    pub kind: &'a str,
    pub label: &'a str,
    pub deliver: Time,
    pub dropped: bool,
}

pub fn op_text(op: &Op) -> String {
    match op {
        Op::Get { key } => format!("get k{key}"),
        Op::Put { key, value } => format!("put k{key} = {value}"),
    }
}

/// Records events in the order they happen. The simulator only ever moves
/// time forward, so that order is already sorted by `t`.
pub struct Trace {
    events: JsonWriter,
}

impl Default for Trace {
    fn default() -> Self {
        Trace::new()
    }
}

impl Trace {
    pub fn new() -> Trace {
        Trace { events: JsonWriter::new() }
    }

    fn event(&mut self, t: Time, kind: &str) -> &mut JsonWriter {
        self.events.begin_object().key("t").num(t).key("k").str(kind)
    }

    pub fn role(&mut self, t: Time, node: NodeId, role: Role, term: Term) {
        self.event(t, "role")
            .key("n")
            .num(node.into())
            .key("role")
            .str(role.as_str())
            .key("term")
            .num(term)
            .end_object();
    }

    pub fn log(&mut self, t: Time, node: NodeId, from: Index, terms: &[Term]) {
        let w = self.event(t, "log");
        w.key("n").num(node.into()).key("from").num(from).key("terms").begin_array();
        for &term in terms {
            w.num(term);
        }
        w.end_array().end_object();
    }

    pub fn commit(&mut self, t: Time, node: NodeId, index: Index) {
        self.event(t, "commit").key("n").num(node.into()).key("index").num(index).end_object();
    }

    pub fn send(&mut self, t: Time, m: &SentMessage) {
        let w = self.event(t, "send");
        w.key("id").num(m.id);
        endpoint(w.key("from"), m.from);
        endpoint(w.key("to"), m.to);
        w.key("type")
            .str(m.kind)
            .key("label")
            .str(m.label)
            .key("deliver")
            .num(m.deliver)
            .key("drop")
            .bool(m.dropped)
            .end_object();
    }

    /// Message `id`, traced with `drop: false`, reached a node that had
    /// crashed since it was sent and was discarded at `t`.
    pub fn lost(&mut self, t: Time, id: u64) {
        self.event(t, "lost").key("id").num(id).end_object();
    }

    pub fn crash(&mut self, t: Time, node: NodeId) {
        self.event(t, "crash").key("n").num(node.into()).end_object();
    }

    pub fn restart(&mut self, t: Time, node: NodeId) {
        self.event(t, "restart").key("n").num(node.into()).end_object();
    }

    pub fn partition(&mut self, t: Time, groups: &[Vec<NodeId>]) {
        let w = self.event(t, "partition");
        w.key("groups").begin_array();
        for group in groups {
            w.begin_array();
            for &n in group {
                w.num(n.into());
            }
            w.end_array();
        }
        w.end_array().end_object();
    }

    pub fn heal(&mut self, t: Time) {
        self.event(t, "heal").end_object();
    }

    /// `result` is only meaningful for a completed Get: `Some(read)`.
    pub fn op(
        &mut self,
        t: Time,
        client: u32,
        phase: &str,
        op: &Op,
        node: Option<NodeId>,
        result: Option<Option<u64>>,
    ) {
        let w = self.event(t, "op");
        w.key("c").num(client.into()).key("phase").str(phase).key("op").str(&op_text(op));
        if let Some(n) = node {
            w.key("node").num(n.into());
        }
        if let Some(read) = result {
            w.key("result").opt_num(read);
        }
        w.end_object();
    }

    pub fn violation(&mut self, t: Time, v: &Violation) {
        self.event(t, "violation").key("kind").str(v.kind()).key("text").str(&v.describe()).end_object();
    }

    /// Wraps the recorded events in the header and returns the whole document.
    pub fn finish(self, cfg: &SimConfig, stats: &Stats, violation: Option<&Violation>) -> String {
        let events = self.events.into_string();
        let mut w = JsonWriter::new();
        w.begin_object()
            .key("seed")
            .num(cfg.seed)
            .key("bug")
            .str(cfg.bugs.name())
            .key("nodes")
            .num(cfg.nodes.into())
            .key("clients")
            .num(cfg.clients.into())
            .key("faultUntil")
            .num(cfg.fault_until)
            .key("end")
            .num(cfg.end);
        w.key("violation");
        match violation {
            None => {
                w.null();
            }
            Some(v) => {
                w.begin_object()
                    .key("kind")
                    .str(v.kind())
                    .key("at")
                    .opt_num(v.at())
                    .key("text")
                    .str(&v.describe())
                    .end_object();
            }
        }
        w.key("stats")
            .begin_object()
            .key("messages")
            .num(stats.messages)
            .key("dropped")
            .num(stats.dropped)
            .key("crashes")
            .num(stats.crashes.into())
            .key("partitions")
            .num(stats.partitions.into())
            .key("leadersElected")
            .num(stats.leaders_elected.into())
            .key("opsOk")
            .num(stats.ops_ok.into())
            .key("opsUnknown")
            .num(stats.ops_unknown.into())
            .key("maxCommit")
            .num(stats.max_commit)
            .end_object();
        w.key("events").begin_array().items(&events).end_array();
        w.end_object();
        w.into_string()
    }
}

fn endpoint(w: &mut JsonWriter, e: Endpoint) {
    match e {
        Endpoint::Node(n) => w.num(n.into()),
        Endpoint::Client(c) => w.str(&format!("c{c}")),
    };
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn writer_places_commas_and_escapes() {
        let mut w = JsonWriter::new();
        w.begin_object()
            .key("a")
            .num(1)
            .key("b")
            .begin_array()
            .num(2)
            .str("x\"y\\\n\u{1}")
            .null()
            .end_array()
            .key("c")
            .begin_object()
            .end_object()
            .end_object();
        assert_eq!(w.into_string(), r#"{"a":1,"b":[2,"x\"y\\\n\u0001",null],"c":{}}"#);
    }

    #[test]
    fn events_are_spliced_into_the_header() {
        let mut t = Trace::new();
        t.role(0, 1, Role::Follower, 0);
        t.send(
            3,
            &SentMessage {
                id: 7,
                from: Endpoint::Client(2),
                to: Endpoint::Node(1),
                kind: "client",
                label: "get k1",
                deliver: 9,
                dropped: false,
            },
        );
        let cfg = SimConfig::new(42, Bugs::none());
        let json = t.finish(&cfg, &Stats::default(), None);
        assert!(json.starts_with(r#"{"seed":42,"bug":"none","#));
        assert!(json.contains(r#""violation":null"#));
        assert!(json.ends_with(
            r#""events":[{"t":0,"k":"role","n":1,"role":"follower","term":0},{"t":3,"k":"send","id":7,"from":"c2","to":1,"type":"client","label":"get k1","deliver":9,"drop":false}]}"#
        ));
    }
}
