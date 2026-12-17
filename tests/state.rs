use agent_task_state::{
    Entry, EntryKind, Operation, RedactionClass, ReplayRequest, Store, Task, TaskStatus,
};
use std::{
    path::PathBuf,
    sync::{
        Arc, Barrier,
        atomic::{AtomicU64, Ordering},
    },
    thread,
};

static NEXT: AtomicU64 = AtomicU64::new(1);

fn root(name: &str) -> PathBuf {
    let serial = NEXT.fetch_add(1, Ordering::Relaxed);
    PathBuf::from("target").join(format!(
        "state-tests-{name}-{}-{serial}",
        std::process::id()
    ))
}

fn task(id: &str, authority: &str, entries: usize, bytes: usize) -> Task {
    Task {
        id: id.into(),
        title: format!("Task {id}"),
        status: TaskStatus::Active,
        contract_revision: "contract-1".into(),
        host_authority: authority.into(),
        max_entries: entries,
        max_bytes: bytes,
        entries: Vec::new(),
        revision: 0,
    }
}

fn item(task_id: &str, id: &str, kind: EntryKind, value: &str) -> Entry {
    Entry::new(
        id.into(),
        kind,
        serde_json::json!({"text": value}),
        format!("source-{id}"),
        "test-host".into(),
        task_id.into(),
        "2026-01-01T00:00:00Z".into(),
        RedactionClass::Redacted,
        vec!["parent".into()],
        "redacted source transformed into a bounded value".into(),
    )
    .unwrap()
}

fn add(task: &str, entry: Entry) -> Operation {
    Operation::Add {
        task_id: task.into(),
        authority: "authority-a".into(),
        entry,
        evicted_entry_ids: Vec::new(),
    }
}

#[test]
fn lifecycle_switch_resume_and_stale_action_fail_closed() {
    let root = root("lifecycle");
    let store = Store::open(&root).unwrap();
    store
        .activate(task("a", "authority-a", 8, 500), "t1", None)
        .unwrap();
    store
        .activate(task("b", "authority-a", 8, 500), "t2", None)
        .unwrap();
    assert!(
        store
            .run(
                "authority-a",
                "t3",
                add("a", item("a", "stale", EntryKind::NextAction, "no"))
            )
            .is_err()
    );
    store
        .run(
            "authority-a",
            "t4",
            Operation::Suspend {
                task_id: "b".into(),
                reason: "switch".into(),
            },
        )
        .unwrap();
    store
        .run(
            "authority-a",
            "t5",
            Operation::Resume {
                task_id: "a".into(),
                authority: "authority-a".into(),
            },
        )
        .unwrap();
    let state = store.state().unwrap();
    assert_eq!(state.active_task.as_deref(), Some("a"));
    assert_eq!(state.tasks["a"].status, TaskStatus::Active);
}

#[test]
fn closed_and_superseded_tasks_never_mutate() {
    for status in ["closed", "superseded"] {
        let root = root(status);
        let store = Store::open(&root).unwrap();
        store
            .activate(task("a", "authority-a", 8, 500), "t1", None)
            .unwrap();
        let operation = if status == "closed" {
            Operation::Close {
                task_id: "a".into(),
                authority: "authority-a".into(),
            }
        } else {
            Operation::Supersede {
                task_id: "a".into(),
                successor: "b".into(),
                authority: "authority-a".into(),
            }
        };
        store.run("authority-a", "t2", operation).unwrap();
        assert!(
            store
                .run(
                    "authority-a",
                    "t3",
                    add("a", item("a", "late", EntryKind::VerifiedResult, "no"))
                )
                .is_err()
        );
    }
}

#[test]
fn activation_rejects_mismatched_authority_and_never_replays_initial_entries() {
    let store = Store::open(root("activation")).unwrap();
    let mut initial = task("a", "authority-a", 8, 500);
    initial
        .entries
        .push(item("a", "seed", EntryKind::NextAction, "not admitted"));
    assert!(
        store
            .run(
                "authority-b",
                "t1",
                Operation::Activate {
                    task: initial.clone()
                }
            )
            .is_err()
    );
    store.activate(initial, "t2", None).unwrap();
    let state = store.state().unwrap();
    assert!(state.tasks["a"].entries.is_empty());
    let events = store.events().unwrap();
    assert!(
        matches!(&events[0].operation, Operation::Activate { task } if task.entries.is_empty())
    );
    assert!(store.state().unwrap().tasks["a"].entries.is_empty());
}

#[test]
fn sdk_rejects_duplicate_ids_and_forged_buffer_bytes() {
    let store = Store::open(root("sdk-validation")).unwrap();
    store
        .activate(task("a", "authority-a", 8, 100), "t1", None)
        .unwrap();
    store
        .run(
            "authority-a",
            "t2",
            add("a", item("a", "same", EntryKind::NextAction, "first")),
        )
        .unwrap();
    assert!(
        store
            .run(
                "authority-a",
                "t3",
                add("a", item("a", "same", EntryKind::NextAction, "second"))
            )
            .is_err()
    );
    let mut forged = item("a", "forged", EntryKind::NextAction, "large");
    forged.bytes = 1;
    assert!(store.run("authority-a", "t4", add("a", forged)).is_err());
    assert_eq!(store.state().unwrap().tasks["a"].entries.len(), 1);
}

#[test]
fn suspended_tasks_require_explicit_resume_before_close_or_supersede() {
    for operation in [
        Operation::Close {
            task_id: "a".into(),
            authority: "authority-a".into(),
        },
        Operation::Supersede {
            task_id: "a".into(),
            successor: "b".into(),
            authority: "authority-a".into(),
        },
    ] {
        let store = Store::open(root("suspended-lifecycle")).unwrap();
        store
            .activate(task("a", "authority-a", 8, 500), "t1", None)
            .unwrap();
        store
            .activate(task("b", "authority-a", 8, 500), "t2", None)
            .unwrap();
        assert!(store.run("authority-a", "t3", operation).is_err());
        assert_eq!(
            store.state().unwrap().tasks["a"].status,
            TaskStatus::Suspended
        );
    }
}

#[test]
fn host_authority_and_pinned_task_both_gate_mutation() {
    let store = Store::open(root("authority")).unwrap();
    store
        .activate(task("a", "authority-a", 8, 500), "t1", None)
        .unwrap();
    let mut operation = add("a", item("a", "x", EntryKind::NextAction, "x"));
    if let Operation::Add { authority, .. } = &mut operation {
        *authority = "authority-other".into();
    }
    assert!(store.run("authority-other", "t2", operation).is_err());
    assert!(
        store
            .run(
                "authority-a",
                "t3",
                add("missing", item("missing", "x", EntryKind::NextAction, "x"))
            )
            .is_err()
    );
}

#[test]
fn contradictions_are_separate_preserved_entries() {
    let store = Store::open(root("conflict")).unwrap();
    store
        .activate(task("a", "authority-a", 8, 500), "t1", None)
        .unwrap();
    store
        .run(
            "authority-a",
            "t2",
            add(
                "a",
                item("a", "claim-yes", EntryKind::VerifiedResult, "cache exists"),
            ),
        )
        .unwrap();
    store
        .run(
            "authority-a",
            "t3",
            add(
                "a",
                item(
                    "a",
                    "claim-no",
                    EntryKind::RejectedHypothesis,
                    "cache exists",
                ),
            ),
        )
        .unwrap();
    let state = store.state().unwrap();
    assert_eq!(state.tasks["a"].entries.len(), 2);
}

#[test]
fn deterministic_eviction_has_visible_reason_and_preserves_constraint() {
    let store = Store::open(root("eviction")).unwrap();
    store
        .activate(task("a", "authority-a", 2, 1000), "t1", None)
        .unwrap();
    store
        .run(
            "authority-a",
            "t2",
            add(
                "a",
                item(
                    "a",
                    "constraint",
                    EntryKind::ActiveConstraint,
                    "must remain",
                ),
            ),
        )
        .unwrap();
    store
        .run(
            "authority-a",
            "t3",
            add(
                "a",
                item("a", "low", EntryKind::RejectedHypothesis, "discarded first"),
            ),
        )
        .unwrap();
    let receipt = store
        .run(
            "authority-a",
            "t4",
            add("a", item("a", "high", EntryKind::VerifiedResult, "kept")),
        )
        .unwrap();
    assert_eq!(receipt.evicted[0].entry_id, "low");
    assert!(receipt.evicted[0].reason.contains("lowest priority"));
    let state = store.state().unwrap();
    assert!(
        state.tasks["a"]
            .entries
            .iter()
            .any(|entry| entry.id == "constraint")
    );
}

#[test]
fn byte_bound_abstains_instead_of_evicting_constraints() {
    let store = Store::open(root("bound")).unwrap();
    store
        .activate(task("a", "authority-a", 3, 40), "t1", None)
        .unwrap();
    store
        .run(
            "authority-a",
            "t2",
            add(
                "a",
                item("a", "constraint", EntryKind::ActiveConstraint, "1234567890"),
            ),
        )
        .unwrap();
    let error = store
        .run(
            "authority-a",
            "t3",
            add(
                "a",
                item(
                    "a",
                    "constraint-2",
                    EntryKind::ActiveConstraint,
                    "1234567890",
                ),
            ),
        )
        .unwrap_err();
    assert!(error.contains("protected active constraints"));
    assert_eq!(store.state().unwrap().tasks["a"].entries.len(), 1);
}

#[test]
fn provenance_scope_and_sensitive_retention_are_enforced() {
    let store = Store::open(root("sensitive")).unwrap();
    store
        .activate(task("a", "authority-a", 5, 1000), "t1", None)
        .unwrap();
    let bad_scope = item("b", "scope", EntryKind::NextAction, "x");
    assert!(store.run("authority-a", "t2", add("a", bad_scope)).is_err());
    let mut sensitive = item(
        "a",
        "secret",
        EntryKind::VerifiedResult,
        "not-safe-by-default",
    );
    sensitive.provenance.redaction_class = RedactionClass::ExplicitSensitive;
    assert!(
        store
            .run("authority-a", "t3", add("a", sensitive.clone()))
            .is_err()
    );
    sensitive.value = serde_json::json!({
        "retention_label": "explicit-sensitive",
        "text": "host explicitly approved retention"
    });
    sensitive.bytes = serde_json::to_vec(&sensitive.value).unwrap().len();
    store.run("authority-a", "t4", add("a", sensitive)).unwrap();
}

#[test]
fn cross_task_inspection_requires_explicit_permission() {
    let store = Store::open(root("cross")).unwrap();
    store
        .activate(task("a", "authority-a", 5, 500), "t1", None)
        .unwrap();
    store
        .activate(task("b", "authority-a", 5, 500), "t2", None)
        .unwrap();
    assert!(store.inspect_task("a", Some("b"), false).is_err());
    assert!(store.inspect_task("a", Some("b"), true).is_ok());
}

#[test]
fn replay_requires_exact_pin_and_reports_drift() {
    let store = Store::open(root("replay")).unwrap();
    store
        .activate(task("a", "authority-a", 5, 500), "t1", None)
        .unwrap();
    let state = store.state().unwrap();
    let exact = store
        .admit_replay(
            &ReplayRequest {
                task_id: "a".into(),
                revision: state.tasks["a"].revision,
                contract_revision: "contract-1".into(),
            },
            false,
        )
        .unwrap();
    assert!(exact.admitted);
    let drift = store
        .admit_replay(
            &ReplayRequest {
                task_id: "a".into(),
                revision: 99,
                contract_revision: "old".into(),
            },
            false,
        )
        .unwrap();
    assert!(!drift.admitted);
    assert!(drift.drift.contains(&"task_revision_drift".into()));
    assert!(
        store
            .admit_replay(
                &ReplayRequest {
                    task_id: "a".into(),
                    revision: state.tasks["a"].revision,
                    contract_revision: "contract-1".into(),
                },
                true,
            )
            .unwrap()
            .drift
            .contains(&"explicit_host_deny".into())
    );
}

#[test]
fn concurrent_writes_compare_reload_and_recover_from_ledger() {
    let root = root("concurrency");
    let store = Store::open(&root).unwrap();
    store
        .activate(task("a", "authority-a", 40, 10_000), "t1", None)
        .unwrap();
    let barrier = Arc::new(Barrier::new(9));
    let mut joins = Vec::new();
    for index in 0..8 {
        let barrier = barrier.clone();
        let root = root.clone();
        joins.push(thread::spawn(move || {
            let store = Store::open(root).unwrap();
            barrier.wait();
            store.run(
                "authority-a",
                "concurrent",
                add(
                    "a",
                    item(
                        "a",
                        &format!("entry-{index}"),
                        EntryKind::NextAction,
                        "parallel",
                    ),
                ),
            )
        }));
    }
    barrier.wait();
    for join in joins {
        join.join().unwrap().unwrap();
    }
    assert_eq!(store.state().unwrap().tasks["a"].entries.len(), 8);
    std::fs::remove_file(root.join("state.json")).unwrap();
    let recovered = Store::open(&root).unwrap().state().unwrap();
    assert_eq!(recovered.tasks["a"].entries.len(), 8);
    assert_eq!(Store::open(root).unwrap().events().unwrap().len(), 9);
}

#[test]
fn rapid_switching_keeps_exactly_one_active_task() {
    let store = Store::open(root("rapid-switch")).unwrap();
    for index in 0..20 {
        let id = format!("task-{index}");
        store
            .activate(task(&id, "authority-a", 3, 500), "switch", None)
            .unwrap();
        let state = store.state().unwrap();
        assert_eq!(state.active_task.as_deref(), Some(id.as_str()));
        assert_eq!(
            state
                .tasks
                .values()
                .filter(|task| task.status == TaskStatus::Active)
                .count(),
            1
        );
    }
}

#[test]
fn sensitive_entry_eviction_is_visible_but_constraints_are_protected() {
    let store = Store::open(root("sensitive-eviction")).unwrap();
    store
        .activate(task("a", "authority-a", 2, 1000), "t1", None)
        .unwrap();
    let mut sensitive = item("a", "sensitive", EntryKind::RejectedHypothesis, "secret");
    sensitive.provenance.redaction_class = RedactionClass::ExplicitSensitive;
    sensitive.value = serde_json::json!({
        "retention_label": "explicit-sensitive",
        "text": "host-approved retained value"
    });
    sensitive.bytes = serde_json::to_vec(&sensitive.value).unwrap().len();
    store.run("authority-a", "t2", add("a", sensitive)).unwrap();
    store
        .run(
            "authority-a",
            "t3",
            add(
                "a",
                item("a", "constraint", EntryKind::ActiveConstraint, "keep"),
            ),
        )
        .unwrap();
    let receipt = store
        .run(
            "authority-a",
            "t4",
            add("a", item("a", "new", EntryKind::NextAction, "new")),
        )
        .unwrap();
    assert_eq!(receipt.evicted[0].entry_id, "sensitive");
    let state = store.state().unwrap();
    assert!(
        !state.tasks["a"]
            .entries
            .iter()
            .any(|entry| entry.id == "sensitive")
    );
    assert!(
        state.tasks["a"]
            .entries
            .iter()
            .any(|entry| entry.id == "constraint")
    );
}
