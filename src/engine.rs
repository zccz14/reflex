use crate::pack::CompiledPack;
use crate::protocol::{Event, EventKind, Hint, HintFeedbackStatus};
use crate::state::{HiddenState, PollResult, StateError};
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;
use std::io::{BufRead, Write};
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
    tx: SyncSender<WorkerCommand>,
    outbox: Arc<Mutex<VecDeque<Hint>>>,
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

        let outbox = Arc::new(Mutex::new(std::mem::take(&mut state.outbox)));
        let worker_outbox = Arc::clone(&outbox);
        let (tx, rx) = mpsc::sync_channel::<WorkerCommand>(WORKER_QUEUE_CAPACITY);

        let handle = thread::spawn(move || {
            let mut active_pack = pack;
            let mut hidden = state;
            while let Ok(cmd) = rx.recv() {
                match cmd {
                    WorkerCommand::Step(event) => {
                        if let Ok(Some(hint)) = hidden.step(&active_pack, &event) {
                            hidden.outbox.clear();
                            if let Ok(mut guard) = worker_outbox.lock() {
                                if guard.len() >= crate::state::MAX_OUTBOX_HINTS {
                                    guard.pop_front();
                                }
                                guard.push_back(hint);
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
                            let fresh_outbox = std::mem::take(&mut rebuilt.outbox);
                            hidden = rebuilt;
                            if let Ok(mut guard) = worker_outbox.lock() {
                                *guard = fresh_outbox;
                            }
                        }
                        let _ = ack.send(replay_result);
                    }
                    WorkerCommand::Snapshot(reply) => {
                        let mut copy = hidden.clone();
                        if let Ok(guard) = worker_outbox.lock() {
                            copy.outbox = guard.clone();
                        }
                        let _ = reply.send(copy.to_bytes());
                    }
                    WorkerCommand::Shutdown => break,
                }
            }
        });

        Ok(Self {
            tx,
            outbox,
            handle: Some(handle),
        })
    }

    pub fn push_event(&self, event: Event) -> bool {
        match self.tx.try_send(WorkerCommand::Step(event)) {
            Ok(()) => true,
            Err(TrySendError::Full(_)) | Err(TrySendError::Disconnected(_)) => false,
        }
    }

    pub fn try_poll_hint(&self, current_seq: u64) -> PollResult {
        let Ok(mut guard) = self.outbox.try_lock() else {
            return PollResult {
                hint: None,
                dropped_stale: Vec::new(),
            };
        };
        let mut dropped_stale = Vec::new();
        while let Some(front) = guard.pop_front() {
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
        let (ack_tx, ack_rx) = mpsc::sync_channel(1);
        self.tx
            .send(WorkerCommand::ReloadPack {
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
        let (reply_tx, reply_rx) = mpsc::sync_channel(1);
        self.tx
            .send(WorkerCommand::Snapshot(reply_tx))
            .map_err(|_| StateError::Serialization("reflex worker disconnected".to_string()))?;
        reply_rx
            .recv()
            .map_err(|_| StateError::Serialization("reflex worker snapshot failed".to_string()))?
    }
}

impl Drop for AsyncReflexWorker {
    fn drop(&mut self) {
        let _ = self.tx.try_send(WorkerCommand::Shutdown);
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
