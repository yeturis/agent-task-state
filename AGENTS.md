# Agent instructions

- This repository is an offline Rust SDK and CLI. Do not add required network
  services, credentials, or model calls.
- Keep task selection, host authority, replay admission, and model output as
  separate trust boundaries. Never derive mutation authority from model text.
- Preserve visible receipts and the append-only event ledger. A state snapshot
  is a cache over the ledger.
- Keep entry kinds, byte limits, deterministic eviction, and protected
  `active_constraint` behavior fail closed.
- Preserve provenance fields without copying raw sensitive input into them.
- Run `cargo fmt --check`, `cargo clippy --all-targets --all-features --offline --
  -D warnings`, `cargo test --offline`, and the deterministic walkthrough
  comparison before submitting changes.
- Do not commit generated `target` or `.agent-task-state` directories.
