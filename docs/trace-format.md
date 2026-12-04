# Trace format

`sim::run` with `record_trace: true` returns one JSON object. The browser
replay (web/) reads exactly this. Times are virtual milliseconds. Node ids are
1..=nodes, client ids 1..=clients.

```json
{
  "seed": 48213,
  "bug": "none",
  "nodes": 5,
  "clients": 3,
  "faultUntil": 10000,
  "end": 13000,
  "violation": null,
  "stats": { "messages": 9120, "dropped": 211, "crashes": 4, "partitions": 3,
             "leadersElected": 6, "opsOk": 402, "opsUnknown": 7, "maxCommit": 431 },
  "events": [ ... ]
}
```

`violation` is `null` or
`{ "kind": "two-leaders" | "diverged" | "lost-commit" | "apply-order" | "old-term-commit" | "not-linearizable" | "no-progress" | "stuck-op" | "commit-lag", "at": 4211, "text": "one-line description" }`
(`at` may be null for not-linearizable). The text names nodes as `node 3`;
for `diverged` it names both nodes and both entries, the node that applied
the conflicting entry first in the sentence.

The kinds, in short:

| kind | what broke |
|---|---|
| `two-leaders` | election safety: two nodes led the same term |
| `diverged` | state machine safety: two nodes applied different entries at one index |
| `lost-commit` | leader completeness: a new leader lacks an entry committed in an earlier term |
| `apply-order` | a node applied its log out of order (each incarnation applies 1, 2, 3, ...) |
| `old-term-commit` | Figure 8 (§5.4.2): a leader moved its commit index onto an entry of an older term |
| `not-linearizable` | the client history of one key has no linearization |
| `no-progress` | after faults stopped, no leader at the end or no client op completed |
| `stuck-op` | an op invoked after the cluster had a second to settle never completed |
| `commit-lag` | in the quiet tail the leader left an entry it held uncommitted, or a node it can reach stopped short of the leader's commit index |

`stuck-op` and `commit-lag` only exist in runs whose recovery phase
(`end - faultUntil`) is at least 3,000 ms, as in the default shape.
In those runs clients stop invoking new ops 1,500 ms before `end`. `at` is
`end` for `no-progress`, `stuck-op` and `commit-lag`.

After `faultUntil` some seeds keep a minority of followers crashed, or
partitioned away (a `partition` event at `faultUntil` that never heals),
until the end. Others crash the leader once just after the clients stop and
restart it a few ms later. Both show up in `events` like any other fault.

`events` is sorted by `t` (stable, in the order things happened). Kinds:

| k | fields | meaning |
|---|---|---|
| `role` | `t, n, role, term` | node `n` became `"follower" \| "candidate" \| "leader"` in `term`. Emitted on every role or term change, and once per node at t=0. |
| `log` | `t, n, from, terms` | node `n` truncated its log to length `from - 1`, then appended entries whose terms are `terms` (array of ints). `from` is the index of the first appended entry. `terms` may be empty (pure truncation). |
| `commit` | `t, n, index` | node `n` commit index is now `index`. |
| `send` | `t, id, from, to, type, label, deliver, drop` | message `id` sent. `type`: `"vote" \| "vote-resp" \| "append" \| "append-resp" \| "client" \| "client-resp"`. `label` short text like `"RV t4"`, `"AE t4 +3"`, `"ok"`, `"no"`. `deliver` = arrival time, `drop` = true if it never arrives, decided when it is sent: random loss, a partition, or a destination that is down (then `deliver` is when it would have). For client messages `from`/`to` use the node id and `"c1"`-style string ids for clients. |
| `lost` | `t, id` | message `id`, sent with `drop: false`, reached a node that crashed after it was sent and was discarded unread. `t` equals that send's `deliver`. |
| `crash` | `t, n` | node `n` lost its volatile state and stopped. |
| `restart` | `t, n` | node `n` came back from its persisted state. A `role` event follows. |
| `partition` | `t, groups` | network split, e.g. `[[1,2],[3,4,5]]`. Messages sent across groups from now on are dropped; ones already in flight still arrive. |
| `heal` | `t` | partition removed. |
| `op` | `t, c, phase, op, node?, result?` | client `c`. `phase`: `"invoke" \| "ok" \| "retry" \| "unknown"`. `op` like `"put k1 = 17"` / `"get k2"`. On `"ok"` for a get, `result` is the value or null. |
| `violation` | `t, kind, text` | the moment an invariant broke. Last event in the trace. |

Messages from a client to a node and back are `send` events with `type`
`client` / `client-resp`, so the replay can draw them like any other message.

A `send` with `drop: false` is delivered at `deliver` unless a `lost` event
with its `id` says otherwise. Messages still in flight when the run ends (at
`end`, or at the violation that stopped it) have a `deliver` later than the
last event: they were never delivered, and nothing more is said about them.
