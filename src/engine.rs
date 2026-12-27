use crate::pack::CompiledPack;
use crate::protocol::{Event, EventKind, Hint, HintFeedbackStatus};
use crate::state::{HiddenState, PollResult, StateError};
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;
use std::io::{BufRead, Write};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, SyncSender, TrySendError};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};

const WORKER_QUEUE_CAPACITY: usize = 512;

enum WorkerCommand {
    Step(Event),
    ReloadPack {
        pack: CompiledPack,
        replay_events: Vec<Event>,
        ack: SyncSender<Result<(), StateError>>,
    },
    Snapshot(SyncSender<Result<Vec<u8>, StateError>>),
    Shutdown,
}

pub struct AsyncReflexWorker {
    tx: Option<SyncSender<WorkerCommand>>,
    outbox: Arc<Mutex<VecDeque<(u64, Hint)>>>,
    accepted_epoch: Arc<AtomicU64>,
    seen_any_event: Arc<AtomicBool>,
    stop_flag: Arc<AtomicBool>,
    evicted_hints: Arc<AtomicU64>,
    dropped_events: Arc<AtomicU64>,
    handle: Option<JoinHandle<()>>,
}

impl AsyncReflexWorker {
    pub fn spawn(
        pack: CompiledPack,
        initial_state: Option<HiddenState>,
    ) -> Result<Self, StateError> {
        let mut state = match initial_state {
            Some(existing) => {
                if existing.pack_hash != pack.pack_hash {
                    return Err(StateError::PackHashMismatch {
                        expected: existing.pack_hash,
                        actual: pack.pack_hash,
                    });
                }
                existing
            }
            None => HiddenState::init(&pack),
        };

        let initial_epoch = state.session_epoch;
        let initial_seen = state.total_events > 0;
        let initial_evicted = state.evicted_hints;
        let initial_outbox: VecDeque<(u64, Hint)> = std::mem::take(&mut state.outbox)
            .into_iter()
            .map(|h| (initial_epoch, h))
            .collect();
        let outbox = Arc::new(Mutex::new(initial_outbox));
        let worker_outbox = Arc::clone(&outbox);
        let accepted_epoch = Arc::new(AtomicU64::new(initial_epoch));
        let worker_accepted_epoch = Arc::clone(&accepted_epoch);
        let seen_any_event = Arc::new(AtomicBool::new(initial_seen));
        let worker_seen_any = Arc::clone(&seen_any_event);
        let stop_flag = Arc::new(AtomicBool::new(false));
        let worker_stop = Arc::clone(&stop_flag);
        let evicted_hints = Arc::new(AtomicU64::new(initial_evicted));
        let worker_evicted = Arc::clone(&evicted_hints);
        let dropped_events = Arc::new(AtomicU64::new(0));
        let (tx, rx) = mpsc::sync_channel::<WorkerCommand>(WORKER_QUEUE_CAPACITY);

        let handle = thread::spawn(move || {
            let mut active_pack = pack;
            let mut hidden = state;
            while !worker_stop.load(Ordering::Acquire) {
                let Ok(cmd) = rx.recv() else {
                    break;
                };
                if worker_stop.load(Ordering::Acquire) {
                    break;
                }
                match cmd {
                    WorkerCommand::Step(event) => {
                        let is_session_reset = matches!(event.kind, EventKind::SessionStart { .. })
                            && hidden.session_events > 0;
                        if let Ok(maybe_hint) = hidden.step(&active_pack, &event) {
                            let current_epoch = hidden.session_epoch;
                            if is_session_reset && let Ok(mut guard) = worker_outbox.lock() {
                                guard.retain(|(ep, _)| *ep >= current_epoch);
                            }
                            if let Some(hint) = maybe_hint {
                                hidden.outbox.clear();
                                if let Ok(mut guard) = worker_outbox.lock() {
                                    if guard.len() >= crate::state::MAX_OUTBOX_HINTS
                                        && let Some((evicted_epoch, evicted)) = guard.pop_front()
                                    {
                                        if evicted_epoch == current_epoch {
                                            hidden.clear_in_flight_if_matches(
                                                &evicted.reflex_id,
                                                &evicted.hint_id,
                                            );
                                        }
                                        hidden.evicted_hints =
                                            hidden.evicted_hints.saturating_add(1);
                                        worker_evicted.fetch_add(1, Ordering::Relaxed);
                                    }
                                    guard.push_back((current_epoch, hint));
                                }
                            }
                        }
                    }
                    WorkerCommand::ReloadPack {
                        pack: next_pack,
                        replay_events,
                        ack,
                    } => {
                        let mut rebuilt = HiddenState::init(&next_pack);
                        let mut replay_result = Ok(());
                        for event in &replay_events {
                            if let Err(err) = rebuilt.step(&next_pack, event) {
                                replay_result = Err(err);
                                break;
                            }
                        }
                        if replay_result.is_ok() {
                            active_pack = next_pack;
                            let rebuilt_epoch = rebuilt.session_epoch;
                            let fresh_outbox: VecDeque<(u64, Hint)> =
                                std::mem::take(&mut rebuilt.outbox)
                                    .into_iter()
                                    .map(|h| (rebuilt_epoch, h))
                                    .collect();
                            worker_evicted.store(rebuilt.evicted_hints, Ordering::Relaxed);
                            worker_accepted_epoch.store(rebuilt_epoch, Ordering::Release);
                            worker_seen_any.store(rebuilt.total_events > 0, Ordering::Release);
                            hidden = rebuilt;
                            if let Ok(mut guard) = worker_outbox.lock() {
                                *guard = fresh_outbox;
                            }
                        }
                        let _ = ack.send(replay_result);
                    }
                    WorkerCommand::Snapshot(reply) => {
                        let mut copy = hidden.clone();
                        let current_epoch = hidden.session_epoch;
                        if let Ok(guard) = worker_outbox.lock() {
                            copy.outbox = guard
                                .iter()
                                .filter(|(ep, _)| *ep == current_epoch)
                                .map(|(_, h)| h.clone())
                                .collect();
                        }
                        let _ = reply.send(copy.to_bytes());
                    }
                    WorkerCommand::Shutdown => break,
                }
            }
        });

        Ok(Self {
            tx: Some(tx),
            outbox,
            accepted_epoch,
            seen_any_event,
            stop_flag,
            evicted_hints,
            dropped_events,
            handle: Some(handle),
        })
    }

    pub fn evicted_hints(&self) -> u64 {
        self.evicted_hints.load(Ordering::Relaxed)
    }

    pub fn dropped_events(&self) -> u64 {
        self.dropped_events.load(Ordering::Relaxed)
    }

    pub fn push_event(&self, event: Event) -> bool {
        let Some(tx) = self.tx.as_ref() else {
            self.dropped_events.fetch_add(1, Ordering::Relaxed);
            return false;
        };
        let is_session_start = matches!(event.kind, EventKind::SessionStart { .. });
        match tx.try_send(WorkerCommand::Step(event)) {
            Ok(()) => {
                if is_session_start {
                    if self.seen_any_event.swap(true, Ordering::AcqRel) {
                        self.accepted_epoch.fetch_add(1, Ordering::Release);
                    }
                } else {
                    self.seen_any_event.store(true, Ordering::Release);
                }
                true
            }
            Err(TrySendError::Full(_)) | Err(TrySendError::Disconnected(_)) => {
                self.dropped_events.fetch_add(1, Ordering::Relaxed);
                false
            }
        }
    }

    pub fn try_poll_hint(&self, current_seq: u64) -> PollResult {
        let Ok(mut guard) = self.outbox.try_lock() else {
            return PollResult {
                hint: None,
                dropped_stale: Vec::new(),
            };
        };
        let live_epoch = self.accepted_epoch.load(Ordering::Acquire);
        let mut dropped_stale = Vec::new();
        while let Some((ep, front)) = guard.pop_front() {
            if ep < live_epoch {
                continue;
            }
            if front.is_fresh_at(current_seq) {
                return PollResult {
                    hint: Some(front),
                    dropped_stale,
                };
            }
            dropped_stale.push(front);
        }
        PollResult {
            hint: None,
            dropped_stale,
        }
    }

    pub fn ack_feedback(
        &self,
        seq: u64,
        ts_ms: u64,
        hint: &Hint,
        status: HintFeedbackStatus,
    ) -> bool {
        let feedback = Event {
            seq,
            ts_ms,
            kind: EventKind::HintFeedback {
                hint_id: hint.hint_id.clone(),
                reflex_id: hint.reflex_id.clone(),
                status,
            },
        };
        self.push_event(feedback)
    }

    pub fn reload_pack(
        &self,
        pack: CompiledPack,
        replay_events: Vec<Event>,
    ) -> Result<(), StateError> {
        let tx = self
            .tx
            .as_ref()
            .ok_or_else(|| StateError::Serialization("reflex worker disconnected".to_string()))?;
        let (ack_tx, ack_rx) = mpsc::sync_channel(1);
        tx.send(WorkerCommand::ReloadPack {
            pack,
            replay_events,
            ack: ack_tx,
        })
        .map_err(|_| StateError::Serialization("reflex worker disconnected".to_string()))?;
        ack_rx
            .recv()
            .map_err(|_| StateError::Serialization("reflex worker reload failed".to_string()))?
    }

    pub fn snapshot_state(&self) -> Result<Vec<u8>, StateError> {
        let tx = self
            .tx
            .as_ref()
            .ok_or_else(|| StateError::Serialization("reflex worker disconnected".to_string()))?;
        let (reply_tx, reply_rx) = mpsc::sync_channel(1);
        tx.send(WorkerCommand::Snapshot(reply_tx))
            .map_err(|_| StateError::Serialization("reflex worker disconnected".to_string()))?;
        reply_rx
            .recv()
            .map_err(|_| StateError::Serialization("reflex worker snapshot failed".to_string()))?
    }
}

impl Drop for AsyncReflexWorker {
    fn drop(&mut self) {
        self.stop_flag.store(true, Ordering::Release);
        if let Some(tx) = self.tx.take() {
            let _ = tx.try_send(WorkerCommand::Shutdown);
            drop(tx);
        }
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum SidecarRequest {
    PushEvent { event: Event },
    PollHint { current_seq: u64 },
    Snapshot,
    Shutdown,
}

#[derive(Debug, Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum SidecarResponse {
    Accepted { accepted: bool },
    Poll { result: PollResult },
    Snapshot { state_json: serde_json::Value },
    Shutdown,
    Error { message: String },
}

pub fn run_ndjson_sidecar<R: BufRead, W: Write>(
    worker: &AsyncReflexWorker,
    reader: R,
    mut writer: W,
) -> std::io::Result<()> {
    for line in reader.lines() {
        let raw = line?;
        if raw.trim().is_empty() {
            continue;
        }
        let response = match serde_json::from_str::<SidecarRequest>(&raw) {
            Ok(SidecarRequest::PushEvent { event }) => SidecarResponse::Accepted {
                accepted: worker.push_event(event),
            },
            Ok(SidecarRequest::PollHint { current_seq }) => SidecarResponse::Poll {
                result: worker.try_poll_hint(current_seq),
            },
            Ok(SidecarRequest::Snapshot) => match worker.snapshot_state() {
                Ok(bytes) => match serde_json::from_slice(&bytes) {
                    Ok(state_json) => SidecarResponse::Snapshot { state_json },
                    Err(err) => SidecarResponse::Error {
                        message: err.to_string(),
                    },
                },
                Err(err) => SidecarResponse::Error {
                    message: err.to_string(),
                },
            },
            Ok(SidecarRequest::Shutdown) => {
                writeln!(
                    writer,
                    "{}",
                    serde_json::to_string(&SidecarResponse::Shutdown).unwrap_or_default()
                )?;
                writer.flush()?;
                break;
            }
            Err(err) => SidecarResponse::Error {
                message: format!("invalid request: {err}"),
            },
        };
        writeln!(
            writer,
            "{}",
            serde_json::to_string(&response).unwrap_or_default()
        )?;
        writer.flush()?;
    }
    Ok(())
}
