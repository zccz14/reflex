use crate::adapter::{SourceHarness, convert_reader};
use crate::audit::{
    AuditConfig, DEFAULT_LOOKAHEAD_EVENTS, DEFAULT_MIN_SAMPLES, RuleVerdict, audit_tapes,
};
use crate::engine::{AsyncReflexWorker, run_ndjson_sidecar};
use crate::mine::{
    DEFAULT_MINE_MAX_CLUSTERS, DEFAULT_MINE_MIN_TAPES, DEFAULT_MINE_MIN_UNCOVERED_REPEATS,
    MineConfig, mine_tapes,
};
use crate::pack::{CompiledPack, ReflexPack};
use crate::protocol::{Event, schema_json};
use crate::replay::{LabeledTape, ReplayGate, TapeLabel, evaluate_corpus};
use crate::state::HiddenState;
use clap::{Parser, Subcommand};
use serde_json::json;
use std::fs::{self, File};
use std::io::{self, BufRead, BufReader, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::process::ExitCode;

#[derive(Debug, Parser)]
#[command(
    name = "reflex",
    version,
    about = "Conditioned reflex protocol and streaming runtime for AI agent threads"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Validate a declarative reflex pack and print its deterministic hash
    Validate {
        #[arg(long)]
        pack: PathBuf,
        #[arg(long)]
        json: bool,
    },
    /// Incrementally step hidden state over stdin Event JSONL and emit Hint JSONL
    Step {
        #[arg(long)]
        pack: PathBuf,
        #[arg(long)]
        state: Option<PathBuf>,
        #[arg(long)]
        poll_seq: Option<u64>,
    },
    /// Run a non-blocking NDJSON sidecar worker parallel to any ReAct loop
    Serve {
        #[arg(long)]
        pack: PathBuf,
        #[arg(long)]
        state: Option<PathBuf>,
    },
    /// Replay historical tapes offline to enforce zero-FP and lead-time promotion gates
    Replay {
        #[arg(long)]
        pack: PathBuf,
        #[arg(long = "clean")]
        clean: Vec<PathBuf>,
        #[arg(long = "pitfall")]
        pitfall: Vec<String>,
        #[arg(long, default_value_t = 0.0)]
        max_fp_rate: f64,
        #[arg(long, default_value_t = 0.5)]
        min_hit_rate: f64,
        #[arg(long)]
        json: bool,
    },
    /// Audit Treatment vs Shadow Holdout RCT tapes to produce causal P&L and pruning verdicts
    Audit {
        #[arg(long)]
        pack: PathBuf,
        #[arg(long = "tape", required = true)]
        tapes: Vec<PathBuf>,
        #[arg(long, default_value_t = DEFAULT_LOOKAHEAD_EVENTS)]
        lookahead: usize,
        #[arg(long, default_value_t = DEFAULT_MIN_SAMPLES)]
        min_samples: usize,
        #[arg(long)]
        json: bool,
    },
    /// Mine historical tapes for uncovered repeating error clusters to feed offline training
    Mine {
        #[arg(long)]
        pack: PathBuf,
        #[arg(long = "tape", required = true)]
        tapes: Vec<PathBuf>,
        #[arg(long, default_value_t = DEFAULT_MINE_MIN_TAPES)]
        min_tapes: usize,
        #[arg(long, default_value_t = DEFAULT_MINE_MIN_UNCOVERED_REPEATS)]
        min_repeats: usize,
        #[arg(long, default_value_t = DEFAULT_MINE_MAX_CLUSTERS)]
        max_clusters: usize,
        #[arg(long)]
        json: bool,
    },
    /// Convert harness-specific session logs into standard reflex/v0 tape JSONL
    Convert {
        #[arg(long = "from")]
        from: String,
        #[arg(long)]
        input: Option<PathBuf>,
        #[arg(long)]
        output: Option<PathBuf>,
    },
    /// Print the reflex/v0 protocol schema summary as JSON
    Schema,
}

pub fn run() -> ExitCode {
    let cli = Cli::parse();
    match dispatch(cli) {
        Ok(code) => code,
        Err(msg) => {
            eprintln!("reflex: {msg}");
            ExitCode::from(2)
        }
    }
}

fn dispatch(cli: Cli) -> Result<ExitCode, String> {
    match cli.command {
        Commands::Validate { pack, json } => cmd_validate(&pack, json),
        Commands::Step {
            pack,
            state,
            poll_seq,
        } => cmd_step(&pack, state.as_deref(), poll_seq),
        Commands::Serve { pack, state } => cmd_serve(&pack, state.as_deref()),
        Commands::Replay {
            pack,
            clean,
            pitfall,
            max_fp_rate,
            min_hit_rate,
            json,
        } => cmd_replay(&pack, &clean, &pitfall, max_fp_rate, min_hit_rate, json),
        Commands::Audit {
            pack,
            tapes,
            lookahead,
            min_samples,
            json,
        } => cmd_audit(&pack, &tapes, lookahead, min_samples, json),
        Commands::Mine {
            pack,
            tapes,
            min_tapes,
            min_repeats,
            max_clusters,
            json,
        } => cmd_mine(&pack, &tapes, min_tapes, min_repeats, max_clusters, json),
        Commands::Convert {
            from,
            input,
            output,
        } => cmd_convert(&from, input.as_deref(), output.as_deref()),
        Commands::Schema => {
            println!(
                "{}",
                serde_json::to_string_pretty(&schema_json()).map_err(|e| e.to_string())?
            );
            Ok(ExitCode::SUCCESS)
        }
    }
}

fn load_compiled_pack(path: &Path) -> Result<CompiledPack, String> {
    let raw = fs::read_to_string(path)
        .map_err(|e| format!("failed to read pack {}: {e}", path.display()))?;
    let pack: ReflexPack = serde_json::from_str(&raw)
        .map_err(|e| format!("failed to parse pack {}: {e}", path.display()))?;
    pack.compile().map_err(|e| e.to_string())
}

fn load_or_init_state(path: Option<&Path>, compiled: &CompiledPack) -> Result<HiddenState, String> {
    let Some(state_path) = path else {
        return Ok(HiddenState::init(compiled));
    };
    if !state_path.exists() {
        return Ok(HiddenState::init(compiled));
    }
    let bytes = fs::read(state_path)
        .map_err(|e| format!("failed to read state {}: {e}", state_path.display()))?;
    HiddenState::from_bytes(&bytes).map_err(|e| e.to_string())
}

fn write_state_atomic(path: &Path, state: &HiddenState) -> Result<(), String> {
    let bytes = state.to_bytes().map_err(|e| e.to_string())?;
    let tmp = path.with_extension("tmp");
    fs::write(&tmp, bytes)
        .map_err(|e| format!("failed to write temp state {}: {e}", tmp.display()))?;
    fs::rename(&tmp, path)
        .map_err(|e| format!("failed to commit state {}: {e}", path.display()))?;
    Ok(())
}

fn read_tape_events(path: &Path) -> Result<Vec<Event>, String> {
    let file =
        File::open(path).map_err(|e| format!("failed to open tape {}: {e}", path.display()))?;
    let reader = BufReader::new(file);
    let mut events = Vec::new();
    for (idx, line) in reader.lines().enumerate() {
        let raw = line.map_err(|e| format!("failed to read {}: {e}", path.display()))?;
        if raw.trim().is_empty() {
            continue;
        }
        let event: Event = serde_json::from_str(&raw)
            .map_err(|e| format!("invalid event at {}:{}: {e}", path.display(), idx + 1))?;
        events.push(event);
    }
    Ok(events)
}

fn cmd_validate(pack_path: &Path, as_json: bool) -> Result<ExitCode, String> {
    let compiled = load_compiled_pack(pack_path)?;
    if as_json {
        println!(
            "{}",
            serde_json::to_string_pretty(&json!({
                "valid": true,
                "pack_id": compiled.pack_id,
                "pack_hash": compiled.pack_hash,
                "rules": compiled.rules.len()
            }))
            .map_err(|e| e.to_string())?
        );
    } else {
        println!(
            "valid pack={} rules={} hash={}",
            compiled.pack_id,
            compiled.rules.len(),
            &compiled.pack_hash[..12]
        );
    }
    Ok(ExitCode::SUCCESS)
}

fn cmd_step(
    pack_path: &Path,
    state_path: Option<&Path>,
    poll_seq: Option<u64>,
) -> Result<ExitCode, String> {
    let compiled = load_compiled_pack(pack_path)?;
    let mut state = load_or_init_state(state_path, &compiled)?;
    let stdin = io::stdin();
    let stdout = io::stdout();
    let mut out = BufWriter::new(stdout.lock());

    for line in stdin.lock().lines() {
        let raw = line.map_err(|e| e.to_string())?;
        if raw.trim().is_empty() {
            continue;
        }
        let event: Event =
            serde_json::from_str(&raw).map_err(|e| format!("invalid event JSON: {e}"))?;
        let hint = state.step(&compiled, &event).map_err(|e| e.to_string())?;
        if poll_seq.is_none()
            && let Some(emitted) = hint
        {
            writeln!(
                out,
                "{}",
                serde_json::to_string(&emitted).map_err(|e| e.to_string())?
            )
            .map_err(|e| e.to_string())?;
        }
    }

    if let Some(seq) = poll_seq {
        let poll = state.poll_outbox(seq);
        writeln!(
            out,
            "{}",
            serde_json::to_string(&poll).map_err(|e| e.to_string())?
        )
        .map_err(|e| e.to_string())?;
    }

    out.flush().map_err(|e| e.to_string())?;
    if let Some(path) = state_path {
        write_state_atomic(path, &state)?;
    }
    Ok(ExitCode::SUCCESS)
}

fn cmd_serve(pack_path: &Path, state_path: Option<&Path>) -> Result<ExitCode, String> {
    let compiled = load_compiled_pack(pack_path)?;
    let initial = if state_path.is_some() {
        Some(load_or_init_state(state_path, &compiled)?)
    } else {
        None
    };
    let worker = AsyncReflexWorker::spawn(compiled, initial).map_err(|e| e.to_string())?;
    let stdin = io::stdin();
    let stdout = io::stdout();
    run_ndjson_sidecar(&worker, stdin.lock(), BufWriter::new(stdout.lock()))
        .map_err(|e| e.to_string())?;

    if let Some(path) = state_path {
        let bytes = worker.snapshot_state().map_err(|e| e.to_string())?;
        let state = HiddenState::from_bytes(&bytes).map_err(|e| e.to_string())?;
        write_state_atomic(path, &state)?;
    }
    Ok(ExitCode::SUCCESS)
}

fn parse_pitfall_spec(spec: &str) -> (PathBuf, Option<u64>) {
    if let Some((path, seq_str)) = spec.rsplit_once(':')
        && let Ok(seq) = seq_str.parse::<u64>()
    {
        return (PathBuf::from(path), Some(seq));
    }
    (PathBuf::from(spec), None)
}

fn cmd_replay(
    pack_path: &Path,
    clean_paths: &[PathBuf],
    pitfall_specs: &[String],
    max_fp_rate: f64,
    min_hit_rate: f64,
    as_json: bool,
) -> Result<ExitCode, String> {
    let compiled = load_compiled_pack(pack_path)?;
    let mut tapes = Vec::new();
    for path in clean_paths {
        let events = read_tape_events(path)?;
        tapes.push(LabeledTape {
            name: path.display().to_string(),
            label: TapeLabel::Clean,
            correction_seq: None,
            events,
        });
    }
    for spec in pitfall_specs {
        let (path, correction_seq) = parse_pitfall_spec(spec);
        let events = read_tape_events(&path)?;
        tapes.push(LabeledTape {
            name: path.display().to_string(),
            label: TapeLabel::Pitfall,
            correction_seq,
            events,
        });
    }

    let gate = ReplayGate {
        max_fp_rate,
        min_hit_rate,
    };
    let report = evaluate_corpus(&compiled, &tapes, &gate).map_err(|e| e.to_string())?;

    if as_json {
        println!(
            "{}",
            serde_json::to_string_pretty(&report).map_err(|e| e.to_string())?
        );
    } else {
        println!(
            "pack={} clean_fp={}/{} ({:.1}%) pitfall_hits={}/{} ({:.1}%) avg_lead={} gate={}",
            report.pack_id,
            report.clean_tapes_with_fp,
            report.clean_tapes,
            report.false_positive_rate * 100.0,
            report.pitfall_hits,
            report.pitfall_tapes,
            report.hit_rate * 100.0,
            report
                .avg_lead_steps
                .map(|v| format!("{v:.1}"))
                .unwrap_or_else(|| "n/a".to_string()),
            if report.gate_passed { "PASS" } else { "FAIL" }
        );
    }

    if report.gate_passed {
        Ok(ExitCode::SUCCESS)
    } else {
        Ok(ExitCode::from(1))
    }
}

fn cmd_convert(
    from: &str,
    input: Option<&Path>,
    output: Option<&Path>,
) -> Result<ExitCode, String> {
    let source = SourceHarness::parse(from).ok_or_else(|| {
        format!("unsupported harness `{from}` (supported: claude-code, cybion, codex)")
    })?;
    let events = match input {
        Some(path) => {
            let file =
                File::open(path).map_err(|e| format!("failed to open {}: {e}", path.display()))?;
            convert_reader(source, BufReader::new(file)).map_err(|e| e.to_string())?
        }
        None => {
            let stdin = io::stdin();
            convert_reader(source, stdin.lock()).map_err(|e| e.to_string())?
        }
    };

    let mut out: Box<dyn Write> = match output {
        Some(path) => {
            Box::new(BufWriter::new(File::create(path).map_err(|e| {
                format!("failed to create {}: {e}", path.display())
            })?))
        }
        None => Box::new(BufWriter::new(io::stdout().lock())),
    };
    for event in events {
        writeln!(
            out,
            "{}",
            serde_json::to_string(&event).map_err(|e| e.to_string())?
        )
        .map_err(|e| e.to_string())?;
    }
    out.flush().map_err(|e| e.to_string())?;
    Ok(ExitCode::SUCCESS)
}

fn fmt_pct(opt: Option<f64>) -> String {
    opt.map(|v| format!("{:.1}%", v * 100.0))
        .unwrap_or_else(|| "n/a".to_string())
}

fn verdict_label(verdict: RuleVerdict) -> &'static str {
    match verdict {
        RuleVerdict::KeepProven => "KEEP_PROVEN",
        RuleVerdict::PruneNoLift => "PRUNE_NO_LIFT",
        RuleVerdict::PruneHarmful => "PRUNE_HARMFUL",
        RuleVerdict::Collecting => "COLLECTING",
    }
}

fn cmd_audit(
    pack_path: &Path,
    tape_paths: &[PathBuf],
    lookahead_events: usize,
    min_samples: usize,
    as_json: bool,
) -> Result<ExitCode, String> {
    if min_samples == 0 {
        return Err("--min-samples must be >= 1".to_string());
    }
    let compiled = load_compiled_pack(pack_path)?;
    let mut tapes = Vec::with_capacity(tape_paths.len());
    for path in tape_paths {
        tapes.push(read_tape_events(path)?);
    }
    let config = AuditConfig {
        lookahead_events,
        min_samples,
    };
    let report = audit_tapes(&compiled, &tapes, &config).map_err(|e| e.to_string())?;

    if as_json {
        println!(
            "{}",
            serde_json::to_string_pretty(&report).map_err(|e| e.to_string())?
        );
    } else {
        println!(
            "pack={} tapes={} skipped_dupes={} skipped_pack={} skipped_unknown={} delivered={} shadow={} valid_t={} valid_s={} truncated={} dropped_stale={}",
            report.pack_id,
            report.tapes_analyzed,
            report.duplicate_tapes_skipped,
            report.mismatched_pack_tapes_skipped,
            report.unknown_rule_feedback_skipped,
            report.total_delivered,
            report.total_shadow_withheld,
            report.valid_treatment_n,
            report.valid_shadow_n,
            report.truncated_n,
            report.total_dropped_stale
        );
        println!(
            "repeat_rate: treatment={} shadow={} pooled_reduction={} stratified_reduction={} delayed_relapse={} net_prevented_repeats={:.1}",
            fmt_pct(report.treatment_repeat_rate),
            fmt_pct(report.shadow_repeat_rate),
            fmt_pct(report.repeat_rate_reduction),
            fmt_pct(report.stratified_repeat_reduction),
            fmt_pct(report.delayed_relapse_rate),
            report.estimated_prevented_repeats
        );
        println!(
            "receipts: break_out={} ignored={} delayed_relapse={} backfire={} truncated={} inconclusive={}",
            report.receipts.break_out,
            report.receipts.ignored,
            report.receipts.delayed_relapse,
            report.receipts.backfire,
            report.receipts.truncated,
            report.receipts.inconclusive
        );
        for rule in &report.rules {
            println!(
                "  rule={} delivered={}/{} shadow={}/{} trunc={} treat_rep={} shadow_rep={} lift={} fisher_p={} verdict={}",
                rule.rule_id,
                rule.valid_treatment_n,
                rule.delivered_n,
                rule.valid_shadow_n,
                rule.shadow_n,
                rule.truncated_n,
                fmt_pct(rule.treatment_repeat_rate),
                fmt_pct(rule.shadow_repeat_rate),
                fmt_pct(rule.causal_lift),
                rule.fisher_p_value
                    .map(|p| format!("{p:.4}"))
                    .unwrap_or_else(|| "n/a".to_string()),
                verdict_label(rule.verdict)
            );
        }
    }

    Ok(ExitCode::SUCCESS)
}

fn cmd_mine(
    pack_path: &Path,
    tape_paths: &[PathBuf],
    min_tapes: usize,
    min_repeats: usize,
    max_clusters: usize,
    as_json: bool,
) -> Result<ExitCode, String> {
    let compiled = load_compiled_pack(pack_path)?;
    let mut tapes = Vec::with_capacity(tape_paths.len());
    for path in tape_paths {
        tapes.push(read_tape_events(path)?);
    }
    let config = MineConfig {
        min_tapes,
        min_uncovered_repeats: min_repeats,
        max_clusters,
        ..MineConfig::default()
    };
    let report = mine_tapes(&compiled, &tapes, &config).map_err(|e| e.to_string())?;
    if as_json {
        println!(
            "{}",
            serde_json::to_string_pretty(&report).map_err(|e| e.to_string())?
        );
    } else {
        println!(
            "pack={} tapes={} errors={} uncovered_repeats={} clusters={}",
            report.pack_id,
            report.tapes_analyzed,
            report.total_errors,
            report.uncovered_repeat_events,
            report.clusters.len()
        );
        for cluster in &report.clusters {
            println!(
                "  cluster={} tool={} exit={} tapes={} uncovered_repeats={} sig={} err={}",
                cluster.cluster_id,
                cluster.tool,
                cluster.exit_code,
                cluster.affected_tapes,
                cluster.uncovered_repeats,
                cluster.error_sig,
                cluster.normalized_error
            );
        }
    }
    Ok(ExitCode::SUCCESS)
}
