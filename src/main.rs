use agent_task_state::{
    Entry, EntryKind, Operation, RedactionClass, ReplayRequest, Store, Task, version,
};
use serde::Deserialize;
use std::{
    env,
    io::{self, Read},
    path::PathBuf,
    time::SystemTime,
};

fn main() {
    if let Err(error) = run() {
        eprintln!("{error}");
        std::process::exit(2);
    }
}

fn run() -> Result<(), String> {
    let args: Vec<String> = env::args().skip(1).collect();
    let command = args.first().map(String::as_str).unwrap_or("help");
    match command {
        "show" => show(args.get(1).map(String::as_str))?,
        "guide" => write_json(&guide())?,
        "doctor" => doctor(flag(&args, "--state"))?,
        "example" => example(args.get(1).map(String::as_str))?,
        "inspect" => inspect(&args)?,
        "init" => {
            let store = Store::open(state_dir(flag(&args, "--state")))?;
            write_json(&store.state()?)?;
        }
        "activate" => activate(&args)?,
        "suspend" => suspend(&args)?,
        "resume" => lifecycle(&args, "resume")?,
        "supersede" => lifecycle(&args, "supersede")?,
        "close" => lifecycle(&args, "close")?,
        "add" => add(&args)?,
        "remove" => remove(&args)?,
        "admit-replay" => admit_replay(&args)?,
        "events" => {
            let store = Store::open(state_dir(flag(&args, "--state")))?;
            write_json(&store.events()?)?;
        }
        "help" | "--help" | "-h" => write_json(&help())?,
        "version" => println!("{}", version()),
        _ => return Err(format!("unknown command {command:?}; use --help")),
    }
    Ok(())
}

fn activate(args: &[String]) -> Result<(), String> {
    let task_id = required(args, "--task")?;
    let title = flag(args, "--title").unwrap_or(task_id);
    let authority = authority()?;
    let store = Store::open(state_dir(flag(args, "--state")))?;
    let receipt = store.activate(
        Task {
            id: task_id.into(),
            title: title.into(),
            status: agent_task_state::TaskStatus::Active,
            contract_revision: flag(args, "--contract").unwrap_or("v1").into(),
            host_authority: authority,
            max_entries: parse_usize(flag(args, "--max-entries"), 20)?,
            max_bytes: parse_usize(flag(args, "--max-bytes"), 8_192)?,
            entries: Vec::new(),
            revision: 0,
        },
        &timestamp(flag(args, "--timestamp")),
        flag(args, "--suspend-reason"),
    )?;
    write_json(&receipt)
}

fn suspend(args: &[String]) -> Result<(), String> {
    execute(
        args,
        Operation::Suspend {
            task_id: required(args, "--task")?.into(),
            reason: required(args, "--reason")?.into(),
        },
    )
}

fn lifecycle(args: &[String], kind: &str) -> Result<(), String> {
    let task_id = required(args, "--task")?;
    let host_authority = authority()?;
    let operation = match kind {
        "resume" => Operation::Resume {
            task_id: task_id.into(),
            authority: host_authority,
        },
        "close" => Operation::Close {
            task_id: task_id.into(),
            authority: host_authority,
        },
        "supersede" => Operation::Supersede {
            task_id: task_id.into(),
            successor: required(args, "--successor")?.into(),
            authority: host_authority,
        },
        _ => unreachable!(),
    };
    execute(args, operation)
}

fn add(args: &[String]) -> Result<(), String> {
    let task_id = required(args, "--task")?;
    let authority_value = authority()?;
    let kind = parse_kind(required(args, "--kind")?)?;
    let value = match flag(args, "--value-file") {
        Some(path) => {
            let text = std::fs::read_to_string(path)
                .map_err(|e| format!("read value file {path:?}: {e}"))?;
            serde_json::from_str(&text).unwrap_or(serde_json::Value::String(text))
        }
        None => serde_json::Value::String(required(args, "--value")?.into()),
    };
    let redaction_class = match flag(args, "--redaction").unwrap_or("redacted") {
        "metadata-only" => RedactionClass::MetadataOnly,
        "redacted" => RedactionClass::Redacted,
        "explicit-sensitive" => RedactionClass::ExplicitSensitive,
        value => return Err(format!("unknown redaction class {value:?}")),
    };
    let parent_ids = flag(args, "--parents")
        .map(|parents| {
            parents
                .split(',')
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default();
    let timestamp = timestamp(flag(args, "--timestamp"));
    let entry = Entry::new(
        required(args, "--id")?.into(),
        kind,
        value,
        required(args, "--source-id")?.into(),
        required(args, "--producer")?.into(),
        task_id.into(),
        timestamp,
        redaction_class,
        parent_ids,
        flag(args, "--transformation")
            .unwrap_or("host-supplied bounded entry")
            .into(),
    )?;
    execute(
        args,
        Operation::Add {
            task_id: task_id.into(),
            authority: authority_value,
            entry,
            evicted_entry_ids: Vec::new(),
        },
    )
}

fn remove(args: &[String]) -> Result<(), String> {
    execute(
        args,
        Operation::Remove {
            task_id: required(args, "--task")?.into(),
            authority: authority()?,
            entry_id: required(args, "--id")?.into(),
            reason: required(args, "--reason")?.into(),
        },
    )
}

fn execute(args: &[String], operation: Operation) -> Result<(), String> {
    let store = Store::open(state_dir(flag(args, "--state")))?;
    let receipt = store.run(
        &authority()?,
        &timestamp(flag(args, "--timestamp")),
        operation,
    )?;
    write_json(&receipt)
}

fn inspect(args: &[String]) -> Result<(), String> {
    let store = Store::open(state_dir(flag(args, "--state")))?;
    write_json(&store.inspect_task(
        required(args, "--task")?,
        flag(args, "--requesting-task"),
        args.iter().any(|arg| arg == "--allow-cross-task"),
    )?)
}

fn admit_replay(args: &[String]) -> Result<(), String> {
    #[derive(Deserialize)]
    struct Envelope {
        replay: ReplayRequest,
    }
    let mut input = String::new();
    io::stdin()
        .read_to_string(&mut input)
        .map_err(|e| format!("read replay request: {e}"))?;
    let request: ReplayRequest = serde_json::from_str::<Envelope>(&input)
        .map(|envelope| envelope.replay)
        .or_else(|_| serde_json::from_str(&input))
        .map_err(|e| format!("invalid replay JSON: {e}"))?;
    let store = Store::open(state_dir(flag(args, "--state")))?;
    write_json(&store.admit_replay(&request, args.iter().any(|arg| arg == "--deny"))?)
}

fn doctor(state: Option<&str>) -> Result<(), String> {
    let root = state_dir(state);
    let store = Store::open(root.clone())?;
    let events = store.events()?;
    let state = store.state()?;
    let checks = [
        (
            "state_version",
            state.version == 1,
            format!("{}", state.version),
        ),
        (
            "active_task_consistency",
            match &state.active_task {
                Some(id) => state
                    .tasks
                    .get(id)
                    .is_some_and(|task| task.status == agent_task_state::TaskStatus::Active),
                None => true,
            },
            state.active_task.clone().unwrap_or_else(|| "none".into()),
        ),
        ("ledger_readable", true, format!("{} events", events.len())),
    ];
    let failures: Vec<_> = checks
        .iter()
        .filter(|(_, ok, _)| !ok)
        .map(|(name, _, detail)| serde_json::json!({"check":name,"detail":detail}))
        .collect();
    write_json(&serde_json::json!({
        "healthy": failures.is_empty(),
        "root": root.display().to_string(),
        "checks": checks.iter().map(|(name,ok,detail)| serde_json::json!({"check":name,"ok":ok,"detail":detail})).collect::<Vec<_>>(),
        "failures": failures,
        "hosted_services_required": false
    }))
}

fn show(state: Option<&str>) -> Result<(), String> {
    let store = Store::open(state_dir(state))?;
    let state = store.state()?;
    let tasks: Vec<_> = state
        .tasks
        .values()
        .map(|task| {
            serde_json::json!({
                "id": task.id,
                "title": task.title,
                "status": task.status,
                "revision": task.revision,
                "contract_revision": task.contract_revision,
                "entries": task.entries.len(),
                "bytes": task.entries.iter().map(|entry| entry.bytes).sum::<usize>(),
                "limits": {"entries":task.max_entries,"bytes":task.max_bytes}
            })
        })
        .collect();
    write_json(&serde_json::json!({
        "version": state.version,
        "active_task": state.active_task,
        "tasks": tasks,
        "next_revision": state.next_revision
    }))
}

fn example(topic: Option<&str>) -> Result<(), String> {
    if topic.is_some_and(|value| value != "walkthrough") {
        return Err("example accepts only optional 'walkthrough'".into());
    }
    let fixture = include_str!("../examples/recorded-output.json");
    print!("{fixture}");
    Ok(())
}

fn guide() -> serde_json::Value {
    serde_json::json!({
        "objective": "Bounded task-local working memory with explicit task switching and fail-closed admission.",
        "host_contract": [
            "Select the task explicitly; never derive it from model text.",
            "Supply AGENT_TASK_STATE_AUTHORITY from host-owned configuration.",
            "Pin every mutation to --task and inspect receipts/revisions.",
            "Use host policy for sensitive retention; provenance stores IDs and transformations, not raw input.",
            "Treat replay admission as a gate, not authority to mutate or arbitrate."
        ],
        "commands": help(),
        "entry_kinds": ["active_constraint","pending_question","verified_result","rejected_hypothesis","next_action"],
        "lifecycle": ["activate","suspend","resume","supersede","close"],
        "one_command": "cargo run --example walkthrough"
    })
}

fn help() -> serde_json::Value {
    serde_json::json!({
        "show": "Summarize visible tasks, state, revisions, and limits",
        "guide": "Return host integration and trust-boundary guidance",
        "doctor": "Check state version, active selection, and ledger readability",
        "example": "Print the checked-in deterministic offline recorded output",
        "inspect": "Inspect a pinned task; cross-task access requires --allow-cross-task",
        "activate": "Create and activate --task with host-owned authority",
        "suspend": "Suspend the active --task with an explicit --reason",
        "resume": "Resume a suspended --task as the active selection",
        "supersede": "Supersede --task in favor of --successor",
        "close": "Close --task; subsequent task actions fail closed",
        "add": "Add a typed bounded entry to the active pinned task",
        "remove": "Remove an entry from the active pinned task",
        "admit-replay": "Check stdin replay JSON against active task, revision, contract, and optional --deny",
        "events": "Print the append-only event ledger",
        "common": [
            "--state <directory>, default .agent-task-state",
            "AGENT_TASK_STATE_AUTHORITY=<host-secret-id>",
            "--timestamp is an optional host-supplied audit timestamp"
        ]
    })
}

fn state_dir(value: Option<&str>) -> PathBuf {
    value
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(".agent-task-state"))
}

fn authority() -> Result<String, String> {
    env::var("AGENT_TASK_STATE_AUTHORITY")
        .map_err(|_| "AGENT_TASK_STATE_AUTHORITY must be supplied by the host".into())
        .and_then(|value| {
            if value.trim().is_empty() {
                Err("AGENT_TASK_STATE_AUTHORITY must not be empty".into())
            } else {
                Ok(value)
            }
        })
}

fn timestamp(value: Option<&str>) -> String {
    value.map(str::to_owned).unwrap_or_else(|| {
        let seconds = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        format!("unix:{seconds}")
    })
}

fn parse_usize(value: Option<&str>, default: usize) -> Result<usize, String> {
    value
        .map(|item| {
            item.parse::<usize>()
                .map_err(|_| "invalid positive integer".into())
        })
        .unwrap_or(Ok(default))
}

fn parse_kind(value: &str) -> Result<EntryKind, String> {
    match value {
        "active_constraint" => Ok(EntryKind::ActiveConstraint),
        "pending_question" => Ok(EntryKind::PendingQuestion),
        "verified_result" => Ok(EntryKind::VerifiedResult),
        "rejected_hypothesis" => Ok(EntryKind::RejectedHypothesis),
        "next_action" => Ok(EntryKind::NextAction),
        _ => Err(format!("unknown entry kind {value:?}")),
    }
}

fn flag<'a>(args: &'a [String], name: &str) -> Option<&'a str> {
    args.iter()
        .position(|item| item == name)
        .and_then(|index| args.get(index + 1))
        .map(String::as_str)
}

fn required<'a>(args: &'a [String], name: &str) -> Result<&'a str, String> {
    flag(args, name).ok_or_else(|| format!("missing {name}"))
}

fn write_json<T: serde::Serialize>(value: &T) -> Result<(), String> {
    serde_json::to_writer_pretty(io::stdout(), value)
        .map_err(|e| format!("write JSON output: {e}"))?;
    println!();
    Ok(())
}
