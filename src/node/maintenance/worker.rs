//! Exactly one work item outstanding, including the handoff back to the actor.
//! Only the actor possesses the Engine. No callback, lock or RPC into it.
use super::ns;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use std::{io, sync::mpsc as sync, thread, time::Instant};
use titan::storage::{
    CheckpointCapture, CheckpointRetirement, PreparedCheckpoint, RetirementReport,
};
use tokio::sync::mpsc;

pub(super) enum Job {
    Build(CheckpointCapture),
    Retire(CheckpointRetirement),
}

pub(super) enum Output {
    Built(io::Result<Box<PreparedCheckpoint>>),
    Retired(RetirementReport),
}

pub(in crate::node) struct Completion {
    pub(super) id: u64,
    pub(super) start: u64,
    pub(super) end: u64,
    pub(super) output: Output,
}

impl Job {
    pub(super) fn execute(
        self,
        id: u64,
        origin: Instant,
        shutdown: Option<&AtomicBool>,
    ) -> Completion {
        let start = ns(origin);
        let output = match self {
            Self::Build(input) => Output::Built(input.build().map(Box::new)),
            Self::Retire(payload) => Output::Retired(match shutdown {
                Some(token) => payload.reclaim_with_shutdown(token),
                None => payload.reclaim(),
            }),
        };
        Completion {
            id,
            start,
            end: ns(origin),
            output,
        }
    }
}

pub(super) struct Worker {
    shutdown: Arc<AtomicBool>,
    commands: Option<sync::SyncSender<(u64, Box<Job>)>>,
    pub(super) replies: mpsc::Receiver<Completion>,
    join: Option<thread::JoinHandle<io::Result<()>>>,
    // Protocol failure: retain any undeliverable ownership through fail-stop,
    // instead of dropping a whole retired index in a running actor.
    stranded: Option<Box<Job>>,
}

impl Worker {
    pub(super) fn start(origin: Instant) -> io::Result<Self> {
        let (commands, inbox) = sync::sync_channel::<(u64, Box<Job>)>(1);
        let (out, replies) = mpsc::channel(1);
        let shutdown = Arc::new(AtomicBool::new(false));
        let stopping = shutdown.clone();
        let join = thread::Builder::new()
            .name("titan-engine-checkpoint".into())
            .spawn(move || {
                while let Ok((id, job)) = inbox.recv() {
                    let completion = job.execute(id, origin, Some(&stopping));
                    out.try_send(completion).map_err(|_| {
                        io::Error::other("checkpoint reply handoff invariant violated")
                    })?;
                }
                Ok(())
            })?;
        Ok(Self {
            shutdown,
            commands: Some(commands),
            replies,
            join: Some(join),
            stranded: None,
        })
    }

    pub(super) fn submit(&mut self, id: u64, job: Job) -> io::Result<()> {
        let job = Box::new(job);
        let failed = match &self.commands {
            Some(tx) => match tx.try_send((id, job)) {
                Ok(()) => return Ok(()),
                Err(
                    sync::TrySendError::Full((_, job)) | sync::TrySendError::Disconnected((_, job)),
                ) => job,
            },
            None => job,
        };
        self.stranded = Some(failed);
        Err(io::Error::other(
            "checkpoint job handoff invariant violated",
        ))
    }

    pub(super) fn stop(&mut self) -> io::Result<()> {
        // Caller already cancelled the capture; no waiting in the serving loop.
        // Leave the receiver alive for the final reply through the join.
        self.shutdown.store(true, Ordering::Release);
        self.commands.take();
        if let Some(join) = self.join.take() {
            join.join()
                .map_err(|_| io::Error::other("checkpoint worker panic"))??;
        }
        Ok(())
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        // Early-return/unwind fallback. Engine precedes this field in Node and
        // cancels its capture on drop. node.lock is deliberately dropped last.
        let _ = self.stop();
    }
}
