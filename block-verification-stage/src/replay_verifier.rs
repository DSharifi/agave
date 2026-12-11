use {
    crate::{
        messages::{BlockVerificationOutcome, BlockVerificationToReplayMessage},
        scheduler::SchedulerExitReason,
        stage::{
            Aborted, AllEntriesSubmitted, BlockVerificationSession, BlockVerificationStage,
            SchedulerShutdownError, Started,
        },
    },
    bytes::Bytes,
    crossbeam_channel::{RecvError, TryRecvError},
    solana_accounts_db::bank_id::BankId,
    solana_clock::Slot,
    solana_entry::entry::EntryView,
    solana_hash::Hash,
    solana_runtime::bank_forks::BankForks,
    std::{
        collections::HashMap,
        sync::{Condvar, Mutex, MutexGuard, RwLock},
    },
};

/// Verifies blocks for replay through a [`BlockVerificationStage`] shared by replay threads.
///
/// Routes each outcome to the block it belongs to, and never reuses the slot of a block whose
/// outcome has not been received.
#[derive(Debug)]
pub struct ReplayBlockVerifier {
    stage: BlockVerificationStage,
    blocks: Mutex<Blocks>,
    outcome_recorded: Condvar,
}

#[derive(Debug, Default)]
struct Blocks {
    active: HashMap<BankId, ActiveBlock>,
    is_receiving: bool,
}

#[derive(Debug)]
struct ActiveBlock {
    slot: Slot,
    state: BlockState,
}

#[derive(Debug)]
enum BlockState {
    Started(BlockVerificationSession<Started>),
    AllEntriesSubmitted(BlockVerificationSession<AllEntriesSubmitted>),
    Aborted(BlockVerificationSession<Aborted>),
    Finished(BlockVerificationOutcome),
}

impl Blocks {
    fn record(&mut self, message: BlockVerificationToReplayMessage) {
        let BlockVerificationToReplayMessage {
            bank_id,
            verification_status,
            ..
        } = message;
        let Some(block) = self.active.get_mut(&bank_id) else {
            return;
        };
        if matches!(block.state, BlockState::Aborted(_)) {
            self.active.remove(&bank_id);
        } else {
            block.state = BlockState::Finished(verification_status);
        }
    }

    fn take_finished(&mut self, bank_id: BankId) -> Option<BlockVerificationOutcome> {
        let is_finished = self
            .active
            .get(&bank_id)
            .is_some_and(|block| matches!(block.state, BlockState::Finished(_)));
        if !is_finished {
            return None;
        }
        match self.active.remove(&bank_id)?.state {
            BlockState::Finished(outcome) => Some(outcome),
            _ => None,
        }
    }
}

impl ReplayBlockVerifier {
    pub fn new(stage: BlockVerificationStage) -> Self {
        Self {
            stage,
            blocks: Mutex::default(),
            outcome_recorded: Condvar::new(),
        }
    }

    /// Submits the next entries of the block for `bank_id`, starting its verification on the
    /// first call.
    ///
    /// Before starting a block, aborts any other block of the same slot and waits for its outcome.
    /// Entries of a block that already has its outcome are dropped.
    pub fn submit_entries(
        &self,
        bank_id: BankId,
        slot: Slot,
        parent_bank_last_entry_hash: Hash,
        entry_views: impl IntoIterator<Item = EntryView<Bytes>>,
    ) -> Result<(), SchedulerShutdownError> {
        let mut blocks = self.lock_and_record_ready_outcomes();

        if !blocks.active.contains_key(&bank_id) {
            let bank_ids_of_slot = blocks
                .active
                .iter()
                .filter(|(_bank_id, block)| block.slot == slot)
                .map(|(bank_id, _block)| *bank_id)
                .collect::<Vec<_>>();
            for bank_id in bank_ids_of_slot {
                Self::abort_block(&mut blocks, bank_id)?;
            }
            ((), blocks) = self.wait_until(blocks, |blocks| {
                let slot_is_in_use = blocks.active.values().any(|block| block.slot == slot);
                (!slot_is_in_use).then_some(())
            })?;

            let session = self
                .stage
                .begin_block(bank_id, slot, parent_bank_last_entry_hash)?;
            blocks.active.insert(
                bank_id,
                ActiveBlock {
                    slot,
                    state: BlockState::Started(session),
                },
            );
        }

        let Some(BlockState::Started(session)) =
            blocks.active.get(&bank_id).map(|block| &block.state)
        else {
            return Ok(());
        };
        for entry_view in entry_views {
            session.submit_entry(entry_view)?;
        }
        Ok(())
    }

    /// Takes the outcome of the block for `bank_id` if it was already sent, which happens before
    /// [`Self::finish`] only when the block fails verification.
    pub fn take_outcome(&self, bank_id: BankId) -> Option<BlockVerificationOutcome> {
        self.lock_and_record_ready_outcomes().take_finished(bank_id)
    }

    /// Tells the stage that every entry of the block for `bank_id` was submitted, and waits for
    /// its outcome.
    ///
    /// Panics if no entries of the block were submitted.
    pub fn finish(
        &self,
        bank_id: BankId,
    ) -> Result<BlockVerificationOutcome, SchedulerShutdownError> {
        let mut blocks = self.lock_and_record_ready_outcomes();
        let ActiveBlock { slot, state } = blocks
            .active
            .remove(&bank_id)
            .expect("a block is finished only after its entries were submitted");
        let state = match state {
            BlockState::Started(session) => {
                BlockState::AllEntriesSubmitted(session.notify_all_entries_submitted()?)
            }
            BlockState::Finished(outcome) => return Ok(outcome),
            state @ (BlockState::AllEntriesSubmitted(_) | BlockState::Aborted(_)) => state,
        };
        blocks.active.insert(bank_id, ActiveBlock { slot, state });

        let (outcome, _blocks) = self.wait_until(blocks, |blocks| {
            if !blocks.active.contains_key(&bank_id) {
                return Some(BlockVerificationOutcome::Aborted);
            }
            blocks.take_finished(bank_id)
        })?;
        Ok(outcome)
    }

    /// Aborts verification of the block for `bank_id`, discarding its outcome.
    pub fn abort(&self, bank_id: BankId) -> Result<(), SchedulerShutdownError> {
        let mut blocks = self.lock_and_record_ready_outcomes();
        Self::abort_block(&mut blocks, bank_id)
    }

    /// Aborts verification of the blocks whose bank is no longer in `bank_forks`.
    pub fn abort_blocks_not_in(
        &self,
        bank_forks: &RwLock<BankForks>,
    ) -> Result<(), SchedulerShutdownError> {
        let mut blocks = self.lock_and_record_ready_outcomes();
        let removed_bank_ids = {
            let bank_forks = bank_forks.read().unwrap();
            blocks
                .active
                .iter()
                .filter(|(bank_id, block)| {
                    bank_forks
                        .get(block.slot)
                        .is_none_or(|bank| bank.bank_id() != **bank_id)
                })
                .map(|(bank_id, _block)| *bank_id)
                .collect::<Vec<_>>()
        };
        for bank_id in removed_bank_ids {
            Self::abort_block(&mut blocks, bank_id)?;
        }
        Ok(())
    }

    /// Waits for the scheduler thread to exit.
    pub fn join(self) -> Result<(), SchedulerExitReason> {
        self.stage.join()
    }

    fn abort_block(blocks: &mut Blocks, bank_id: BankId) -> Result<(), SchedulerShutdownError> {
        let Some(ActiveBlock { slot, state }) = blocks.active.remove(&bank_id) else {
            return Ok(());
        };
        let state = match state {
            BlockState::Started(session) => {
                BlockState::Aborted(session.abort_block_verification()?)
            }
            BlockState::AllEntriesSubmitted(session) => {
                BlockState::Aborted(session.abort_block_verification()?)
            }
            BlockState::Aborted(session) => BlockState::Aborted(session),
            BlockState::Finished(_) => return Ok(()),
        };
        blocks.active.insert(bank_id, ActiveBlock { slot, state });
        Ok(())
    }

    fn lock_and_record_ready_outcomes(&self) -> MutexGuard<'_, Blocks> {
        let mut blocks = self.blocks.lock().unwrap();
        // The receiving thread is woken only by the next outcome, so it must be the one to get it
        if blocks.is_receiving {
            return blocks;
        }
        loop {
            match self.stage.scheduler_message_receiver().try_recv() {
                Ok(message) => blocks.record(message),
                Err(TryRecvError::Empty | TryRecvError::Disconnected) => return blocks,
            }
        }
    }

    fn wait_until<'a, T>(
        &'a self,
        mut blocks: MutexGuard<'a, Blocks>,
        mut done: impl FnMut(&mut Blocks) -> Option<T>,
    ) -> Result<(T, MutexGuard<'a, Blocks>), SchedulerShutdownError> {
        loop {
            if let Some(value) = done(&mut blocks) {
                return Ok((value, blocks));
            }

            if blocks.is_receiving {
                blocks = self.outcome_recorded.wait(blocks).unwrap();
                continue;
            }

            blocks.is_receiving = true;
            drop(blocks);
            let message = self.stage.scheduler_message_receiver().recv();
            blocks = self.blocks.lock().unwrap();
            blocks.is_receiving = false;
            self.outcome_recorded.notify_all();

            let message = message.map_err(|_: RecvError| SchedulerShutdownError)?;
            blocks.record(message);
        }
    }
}
