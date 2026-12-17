# Agent Task State

Agent Task State is an offline Rust SDK and CLI for bounded task-local working
memory and explicit task switching. The host selects the active task. The model
cannot activate a task by describing one in natural language.

The runtime keeps enough structured state to answer "what matters for this
task?" without retaining an unbounded transcript. It also keeps task status
separate from remembered content, so stale actions from a suspended, superseded,
or closed task fail before mutation.

## Why this exists

Two common agent failures share a root cause:

- transcript truncation can discard constraints needed for the current task;
- long conversations can retain an obsolete task and let its stale action
  interfere with the selected task.

The runtime addresses these with a bounded, typed per-task buffer and an
explicit lifecycle. It does not infer the task, adjudicate conflicting claims,
or decide that a tool result is true.

## One-command offline example

```text
cargo run --example walkthrough
```

The example creates a local state under `target/walkthrough-state`, switches
from one task to another, denies a stale action, resumes the first task, and
recovers its protected constraint. It also compares the fixture with naive
transcript truncation.

[`examples/recorded-output.json`](examples/recorded-output.json) is the checked-in
deterministic result. The synthetic byte and token-proxy numbers are not live
model evidence. They separate quality measures (constraint recovery and stale
action denial) from cost measures (stored bytes and a four-bytes-per-token
proxy).

## Install and build

Requires Rust 1.89 or later. No hosted service, credential, model, or database
is required.

```text
cargo build --release --offline
# The binary is target/release/agent-task-state
```

Install from the source checkout:

```text
cargo install --path . --locked
```

The plugin registration data is in
[`plugin/manifest.json`](plugin/manifest.json). The parent Agent Kit controls
registration and discovery. This repository does not register itself.

## CLI

Run `agent-task-state guide` for machine-readable integration guidance and
`agent-task-state show` for a visible task summary.

The host supplies a short opaque authority ID through the environment. It is not
a credential and should not be a model-readable secret:

```text
set AGENT_TASK_STATE_AUTHORITY=host-session-a
agent-task-state activate --task release --title "Prepare release" --contract release-v1
agent-task-state add --task release --id offline --kind active_constraint \
  --value "The release must support offline use" --source-id review-42 \
  --producer release-policy --transformation "review text reduced to a constraint"
agent-task-state inspect --task release --requesting-task release
agent-task-state show
agent-task-state doctor
```

On PowerShell, use backticks instead of a trailing backslash for line
continuation.

Useful read and lifecycle commands:

```text
agent-task-state suspend --task release --reason "host selected incident"
agent-task-state resume --task release
agent-task-state supersede --task release --successor release-v2
agent-task-state close --task release
agent-task-state events
agent-task-state admit-replay --deny < examples/replay.json
```

Every mutation pins `--task`. Only the currently selected active task is
mutable. A suspended, superseded, or closed task fails closed. A stale action
cannot become valid by naming another task or supplying a different desired
status.

`inspect` denies cross-task retrieval unless the caller supplies
`--allow-cross-task`. That permission authorizes only the read. It never grants
cross-task mutation authority.

## Typed bounded memory

Supported entry kinds are:

- `active_constraint`: protected from automatic eviction;
- `pending_question`;
- `verified_result`;
- `rejected_hypothesis`;
- `next_action`.

`activate` sets independent `--max-entries` and `--max-bytes` limits. Addition
uses value bytes from canonical JSON encoding; entries with a forged byte count
or a duplicate ID are rejected. On overflow, the runtime evicts
the lowest-priority, oldest, deterministic entry first. The priority order is
rejected hypothesis, next action, pending question, verified result. Active
constraints are never evicted. If the buffer still cannot fit, the operation is
rejected and the caller receives no silent partial success.

Contradictions remain separate entries. There is no ranking, merging, or
automatic promotion to Agent Experience.

Every entry requires:

- an event/source ID;
- a producer;
- the exact task scope;
- a host-provided or runtime-generated timestamp;
- a redaction class (`metadata-only`, `redacted`, or `explicit-sensitive`);
- optional parent IDs;
- an explicit transformation description.

Provenance is not an input transcript. Do not put raw sensitive input in a
source ID or transformation field. Values marked `explicit-sensitive` require a
JSON `retention_label` of `explicit-sensitive`; that label makes retention
visible but does not make the host policy optional.

## Lifecycle

```text
activate -> active -> suspend -> suspended -> resume -> active -> close -> closed
                    \-> supersede -> superseded
```

`activate` may suspend a currently active task while creating and selecting a
new task. `resume` may similarly suspend the old active selection. These
transitions are explicit host operations and produce visible receipts.

## Crash, concurrency, and persistence

The store uses:

- a per-store `store.lock` file with OS file locking;
- compare/reload under the lock before every mutation;
- an append-only `events.ndjson` ledger, appended and synced first;
- an atomic `state.json` snapshot with Windows replacement handling.

Recovery replays the ledger, so a deleted or stale snapshot is a cache miss
rather than lost authority. The ledger records admission-worthy operations and
deterministic evicted entry IDs. On recovery, the same operation reproduces the
bounded task state.

Authority values are reduced to a non-cryptographic marker before persistence.
This avoids recording the literal environment value, but it is not a password
hashing or authentication system. Pass an opaque host authority ID, not a
credential.

## Replay admission

`admit-replay` is a deliberately small integration point:

```json
{
  "task_id": "alpha",
  "revision": 6,
  "contract_revision": "contract-v1"
}
```

The caller pins all three values. Admission additionally requires the task to be
active. `--deny` supplies an explicit host denial. The report lists
`task_revision_drift`, `contract_revision_drift`, `task_not_active`,
`task_not_found`, and `explicit_host_deny`.

Admission permits a host to consider a replay request. It does not execute the
replay, authorize a mutation, perform autonomous arbitration, or bypass task
authority.

## Architecture

```text
trusted host boundary
  |
  |  authority ID + explicit active selection + pinned task revision
  v
+------------------------------+
| agent-task-state CLI / SDK   |
|  validation -> admission     |
|       |                      |
|       +-> receipts + events   |
|       +-> typed bounded state |
+--------------+---------------+
               |
        file-lock boundary
          | events.ndjson
          | state.json cache
          v
      local .agent-task-state/

model boundary
  - proposes entry/action/replay input
  - receives visible receipts and denial explanations
  - cannot name an authority or task into existence
```

Trust boundaries:

- the host owns active-task selection and authority issuance;
- the SDK/CLI validates pinned task, status, authority, limits, and provenance;
- model output is untrusted input and is never an authorization source;
- the local filesystem is trusted only to the degree the host protects its
  directory and process environment.

## SDK integration

Use `Store::open`, construct `Task` and `Entry` values, and call `activate`,
`run`, `state`, `inspect_task`, or `admit_replay`. `Operation` makes lifecycle
and mutation intent explicit. Every non-activate operation carries the host
authority and task ID. Receipts and events are serializable.

The host should:

1. select and activate a task in its own control plane;
2. bind action requests to a task ID and current revision;
3. pass a host-only authority ID to the runtime;
4. map returned denial receipts to blocked work, not guessed retries;
5. present inspection output to the model without exposing state files or
   host credentials.

## Integration distinctions

Agent Task State is not Agent Experience, Replay, or Audit:

- Agent Experience is long-lived cross-task knowledge. Task State does not
  promote entries automatically or claim that local observations are reusable;
- Replay is an external execution mechanism. Task State only checks a pinned
  replay request for drift and explicit denial;
- Audit records broader operational evidence. This event ledger explains local
  task transitions and memory admission, but it is not a tamper-evident system
  of record;
- Tool verification belongs to a separate verifier. This runtime does not
  infer that a tool result is correct or a side effect succeeded.

## Limitations

- The local lock protects cooperating `agent-task-state` processes. It does not
  defend against a host process that edits or deletes files outside the API.
- Atomic file replacement and `sync_all` reduce loss windows, but the runtime is
  not a transactional database and the filesystem controls durability.
- Authority markers are not authentication. The trusted host must keep the
  authority source and state directory away from the model.
- Entry byte counts bound serialized values, not process memory or the complete
  persisted ledger.
- Redaction is host policy. The runtime can require a label and reject unlabeled
  sensitive retention, but it cannot inspect arbitrary values for secrets.
- Timestamps are caller assertions unless the host supplies a trusted time
  source. The CLI otherwise records Unix wall-clock seconds.
- Replay admission checks local task state; it does not detect duplicate
  external replay execution. The host needs an idempotency and execution log.
- The fixture is synthetic and offline. It does not establish live model
  quality, latency, or token savings.

## Validation

```text
cargo fmt --check
cargo clippy --all-targets --all-features --offline -- -D warnings
cargo test --offline
cargo run --example walkthrough
```

MIT licensed. See [`LICENSE`](LICENSE).
