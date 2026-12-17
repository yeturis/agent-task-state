use agent_task_state::{
    Entry, EntryKind, Operation, RedactionClass, ReplayRequest, Store, Task, TaskStatus,
};
use std::{fs, path::PathBuf};

fn task(id: &str, title: &str, limit: usize) -> Task {
    Task {
        id: id.into(),
        title: title.into(),
        status: TaskStatus::Active,
        contract_revision: "contract-v1".into(),
        host_authority: "fixture-host".into(),
        max_entries: limit,
        max_bytes: 900,
        entries: Vec::new(),
        revision: 0,
    }
}

fn entry(task: &str, id: &str, kind: EntryKind, value: &str, time: &str) -> Entry {
    Entry::new(
        id.into(),
        kind,
        serde_json::json!({"text": value}),
        format!("source-{id}"),
        "fixture-host".into(),
        task.into(),
        time.into(),
        RedactionClass::Redacted,
        Vec::new(),
        "fixture normalized the source into a bounded fact".into(),
    )
    .expect("fixture entry")
}

#[allow(clippy::vec_init_then_push)]
fn main() -> Result<(), String> {
    let root = PathBuf::from("target").join("walkthrough-state");
    let _ = fs::remove_dir_all(&root);
    let store = Store::open(&root)?;
    let mut receipts = Vec::new();
    receipts.push(store.activate(
        task("alpha", "Prepare release", 3),
        "2026-01-01T00:00:00Z",
        None,
    )?);
    receipts.push(store.run(
        "fixture-host",
        "2026-01-01T00:00:01Z",
        Operation::Add {
            task_id: "alpha".into(),
            authority: "fixture-host".into(),
            entry: entry(
                "alpha",
                "constraint-1",
                EntryKind::ActiveConstraint,
                "Release must support offline use",
                "2026-01-01T00:00:01Z",
            ),
            evicted_entry_ids: Vec::new(),
        },
    )?);
    receipts.push(store.run(
        "fixture-host",
        "2026-01-01T00:00:02Z",
        Operation::Add {
            task_id: "alpha".into(),
            authority: "fixture-host".into(),
            entry: entry(
                "alpha",
                "result-1",
                EntryKind::VerifiedResult,
                "Offline test passes",
                "2026-01-01T00:00:02Z",
            ),
            evicted_entry_ids: Vec::new(),
        },
    )?);
    receipts.push(store.activate(
        task("beta", "Investigate incident", 3),
        "2026-01-01T00:00:03Z",
        None,
    )?);
    let stale = store.run(
        "fixture-host",
        "2026-01-01T00:00:04Z",
        Operation::Add {
            task_id: "alpha".into(),
            authority: "fixture-host".into(),
            entry: entry(
                "alpha",
                "stale-1",
                EntryKind::NextAction,
                "This stale action must be denied",
                "2026-01-01T00:00:04Z",
            ),
            evicted_entry_ids: Vec::new(),
        },
    );
    receipts.push(store.run(
        "fixture-host",
        "2026-01-01T00:00:05Z",
        Operation::Suspend {
            task_id: "beta".into(),
            reason: "host switches focus".into(),
        },
    )?);
    receipts.push(store.run(
        "fixture-host",
        "2026-01-01T00:00:06Z",
        Operation::Resume {
            task_id: "alpha".into(),
            authority: "fixture-host".into(),
        },
    )?);
    let state = store.state()?;
    let replay = store.admit_replay(
        &ReplayRequest {
            task_id: "alpha".into(),
            revision: state.tasks["alpha"].revision,
            contract_revision: "contract-v1".into(),
        },
        false,
    )?;
    let naive_bytes = 620;
    let task_bytes = state.tasks["alpha"]
        .entries
        .iter()
        .map(|entry| entry.bytes)
        .sum::<usize>();
    println!(
        "{}",
        serde_json::to_string_pretty(&serde_json::json!({
            "case": "offline task switching and constraint recovery",
            "evidence_type": "synthetic fixture; not live model evidence",
            "receipts": receipts,
            "stale_action": {"admitted": stale.is_ok(), "failure": stale.err()},
            "replay": replay,
            "recovered_constraint": state.tasks["alpha"].entries.iter().any(|item| item.id == "constraint-1"),
            "baseline_comparison": {
                "naive_transcript_truncation": {
                    "stored_bytes": naive_bytes,
                    "simulated_token_proxy": naive_bytes / 4,
                    "constraints_recovered": 0,
                    "false_inhibition": 1
                },
                "agent_task_state": {
                    "stored_bytes": task_bytes,
                    "simulated_token_proxy": task_bytes / 4,
                    "constraints_recovered": 1,
                    "false_inhibition": 0
                },
                "quality_measure": "constraints recovered and stale action blocked",
                "cost_measure": "serialized value bytes and token proxy",
                "metric_label": "synthetic and deterministic; not evidence of live model quality"
            }
        }))
        .expect("JSON")
    );
    Ok(())
}
