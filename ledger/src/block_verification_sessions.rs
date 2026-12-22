use {
    block_verification_stage::{
        messages::{BlockVerificationOutcome, BlockVerificationToReplayMessage},
        stage::{
            Aborted, AllEntriesSubmitted, BlockVerificationSession, BlockVerificationStage,
            SchedulerShutdownError, Started,
        },
    },
    crossbeam_channel::{Receiver, RecvError},
    solana_accounts_db::bank_id::BankId,
    solana_clock::Slot,
    solana_hash::Hash,
    solana_runtime::bank_forks::BankForks,
    std::{collections::HashMap, fmt::Debug, sync::RwLock},
};

#[derive(Debug)]
enum SessionInProgress {
    Started(BlockVerificationSession<Started>),
    AllEntriesSubmitted(BlockVerificationSession<AllEntriesSubmitted>),
    Aborted(BlockVerificationSession<Aborted>),
}

impl SessionInProgress {
    fn slot(&self) -> Slot {
        match self {
            Self::Started(session) => session.slot(),
            Self::AllEntriesSubmitted(session) => session.slot(),
            Self::Aborted(session) => session.slot(),
        }
    }
}

#[derive(Debug)]
pub struct BlockVerificationSessions {
    stage: BlockVerificationStage,
    sessions_in_progress: HashMap<BankId, SessionInProgress>,
    outcomes_not_taken: HashMap<BankId, BlockVerificationToReplayMessage>,
}

impl BlockVerificationSessions {
    pub fn new(stage: BlockVerificationStage) -> Self {
        Self {
            stage,
            sessions_in_progress: HashMap::new(),
            outcomes_not_taken: HashMap::new(),
        }
    }

    /// Begins verifying the block if it is new, which aborts any other block of the same slot.
    ///
    /// Returns `None` if the block no longer takes entries: all of them were submitted, the block
    /// was aborted, or it already has its outcome.
    pub fn get_or_begin_session(
        &mut self,
        bank_id: BankId,
        slot: Slot,
        parent_bank_last_entry_hash: Hash,
    ) -> Result<Option<&BlockVerificationSession<Started>>, SchedulerShutdownError> {
        let is_new_block = !self.sessions_in_progress.contains_key(&bank_id)
            && !self.outcomes_not_taken.contains_key(&bank_id);
        if is_new_block {
            self.abort_slot_and_wait(slot)?;
            let session = self
                .stage
                .begin_block(bank_id, slot, parent_bank_last_entry_hash)?;
            self.sessions_in_progress
                .insert(bank_id, SessionInProgress::Started(session));
        }

        match self.sessions_in_progress.get(&bank_id) {
            Some(SessionInProgress::Started(session)) => Ok(Some(session)),
            Some(SessionInProgress::AllEntriesSubmitted(_) | SessionInProgress::Aborted(_))
            | None => Ok(None),
        }
    }

    pub fn notify_all_entries_submitted(
        &mut self,
        bank_id: BankId,
    ) -> Result<(), SchedulerShutdownError> {
        let session = match self.sessions_in_progress.remove(&bank_id) {
            Some(SessionInProgress::Started(session)) => {
                SessionInProgress::AllEntriesSubmitted(session.notify_all_entries_submitted()?)
            }
            Some(session) => session,
            None => return Ok(()),
        };
        self.sessions_in_progress.insert(bank_id, session);
        Ok(())
    }

    pub fn take_outcome(&mut self, bank_id: BankId) -> Option<BlockVerificationOutcome> {
        self.outcomes_not_taken
            .remove(&bank_id)
            .map(|message| message.verification_status)
    }

    pub fn wait_for_outcome(
        &mut self,
        bank_id: BankId,
    ) -> Result<BlockVerificationOutcome, SchedulerShutdownError> {
        loop {
            if let Some(outcome) = self.take_outcome(bank_id) {
                return Ok(outcome);
            }
            if !self.sessions_in_progress.contains_key(&bank_id) {
                return Ok(BlockVerificationOutcome::Aborted);
            }
            self.record_next_outcome()?;
        }
    }

    pub fn abort(&mut self, bank_id: BankId) -> Result<(), SchedulerShutdownError> {
        self.outcomes_not_taken.remove(&bank_id);

        let session = match self.sessions_in_progress.remove(&bank_id) {
            Some(SessionInProgress::Started(session)) => session.abort_block_verification()?,
            Some(SessionInProgress::AllEntriesSubmitted(session)) => {
                session.abort_block_verification()?
            }
            Some(SessionInProgress::Aborted(session)) => session,
            None => return Ok(()),
        };
        self.sessions_in_progress
            .insert(bank_id, SessionInProgress::Aborted(session));
        Ok(())
    }

    pub fn abort_blocks_not_in(
        &mut self,
        bank_forks: &RwLock<BankForks>,
    ) -> Result<(), SchedulerShutdownError> {
        let slots_in_progress = self
            .sessions_in_progress
            .iter()
            .map(|(&bank_id, session)| (bank_id, session.slot()));
        let slots_with_outcome = self
            .outcomes_not_taken
            .iter()
            .map(|(&bank_id, message)| (bank_id, message.slot));
        let removed_bank_ids: Vec<BankId> = {
            let bank_forks = bank_forks.read().unwrap();
            slots_in_progress
                .chain(slots_with_outcome)
                .filter(|&(bank_id, slot)| {
                    bank_forks
                        .get(slot)
                        .is_none_or(|bank| bank.bank_id() != bank_id)
                })
                .map(|(bank_id, _slot)| bank_id)
                .collect()
        };

        for bank_id in removed_bank_ids {
            self.abort(bank_id)?;
        }
        Ok(())
    }

    pub fn outcome_receiver(&self) -> &Receiver<BlockVerificationToReplayMessage> {
        self.stage.scheduler_message_receiver()
    }

    pub fn record_outcome(&mut self, message: BlockVerificationToReplayMessage) {
        match self.sessions_in_progress.remove(&message.bank_id) {
            Some(SessionInProgress::Started(_) | SessionInProgress::AllEntriesSubmitted(_)) => {
                self.outcomes_not_taken.insert(message.bank_id, message);
            }
            Some(SessionInProgress::Aborted(_)) | None => {}
        }
    }

    pub fn join(self) -> Result<(), impl Debug> {
        self.stage.join()
    }

    pub fn abort_slot_and_wait(&mut self, slot: Slot) -> Result<(), SchedulerShutdownError> {
        self.outcomes_not_taken
            .retain(|_bank_id, message| message.slot != slot);

        let bank_ids_in_progress: Vec<BankId> = self
            .sessions_in_progress
            .iter()
            .filter(|(_bank_id, session)| session.slot() == slot)
            .map(|(&bank_id, _session)| bank_id)
            .collect();
        for bank_id in bank_ids_in_progress {
            self.abort(bank_id)?;
            while self.sessions_in_progress.contains_key(&bank_id) {
                self.record_next_outcome()?;
            }
        }
        Ok(())
    }

    pub fn record_ready_outcomes(&mut self) {
        while let Ok(message) = self.stage.scheduler_message_receiver().try_recv() {
            self.record_outcome(message);
        }
    }

    fn record_next_outcome(&mut self) -> Result<(), SchedulerShutdownError> {
        let message = self
            .stage
            .scheduler_message_receiver()
            .recv()
            .map_err(|_: RecvError| SchedulerShutdownError)?;
        self.record_outcome(message);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        block_verification_stage::{
            SchedulerConfig, TransactionExecutionContext, messages::VerificationFailureReason,
            run_scheduler,
        },
        solana_entry::entry::{entry_views_for_tests, next_entry},
        solana_leader_schedule::SlotLeader,
        solana_runtime::{
            bank::Bank, block_component_processor::footer::VerifiedFooterCertificates,
            genesis_utils::create_genesis_config,
        },
        std::{assert_matches, sync::Arc, thread},
    };

    const SLOT: Slot = 1;
    const PARENT_BANK_LAST_ENTRY_HASH: Hash = Hash::new_from_array([2; _]);

    fn new_sessions_with_bank_at_slot()
    -> (BlockVerificationSessions, Arc<RwLock<BankForks>>, Arc<Bank>) {
        let genesis_config = create_genesis_config(1).genesis_config;
        let (root_bank, bank_forks) = Bank::new_with_bank_forks_for_tests(&genesis_config);
        let bank = Bank::new_from_parent_with_bank_forks(
            &bank_forks,
            root_bank,
            SlotLeader::default(),
            SLOT,
        );
        let stage = run_scheduler(
            SchedulerConfig::default(),
            Arc::default(),
            bank_forks.clone(),
            TransactionExecutionContext::default(),
        );
        (BlockVerificationSessions::new(stage), bank_forks, bank)
    }

    fn replace_bank_at_slot(bank_forks: &RwLock<BankForks>, bank: &Arc<Bank>) -> Arc<Bank> {
        let parent = bank.parent().unwrap();
        bank_forks.write().unwrap().remove(bank.slot()).unwrap();
        Bank::new_from_parent_with_bank_forks(
            bank_forks,
            parent,
            SlotLeader::default(),
            bank.slot(),
        )
    }

    fn begin(sessions: &mut BlockVerificationSessions, bank: &Bank) {
        let session = sessions
            .get_or_begin_session(bank.bank_id(), bank.slot(), PARENT_BANK_LAST_ENTRY_HASH)
            .unwrap();
        assert!(session.is_some());
    }

    #[test]
    fn outcome_of_a_submitted_block_is_taken_once() {
        let (mut sessions, _bank_forks, bank) = new_sessions_with_bank_at_slot();
        let bank_id = bank.bank_id();

        begin(&mut sessions, &bank);
        sessions.notify_all_entries_submitted(bank_id).unwrap();
        assert_eq!(
            sessions.wait_for_outcome(bank_id),
            Ok(BlockVerificationOutcome::Verified(
                VerifiedFooterCertificates::default()
            ))
        );
        assert_eq!(sessions.take_outcome(bank_id), None);
    }

    #[test]
    fn outcome_wakes_replay_after_it_worked_on_another_block() {
        const OTHER_SLOT: Slot = SLOT + 1;
        let (mut sessions, bank_forks, bank) = new_sessions_with_bank_at_slot();
        let other_bank = Bank::new_from_parent_with_bank_forks(
            &bank_forks,
            bank.clone(),
            SlotLeader::default(),
            OTHER_SLOT,
        );

        begin(&mut sessions, &bank);
        sessions
            .notify_all_entries_submitted(bank.bank_id())
            .unwrap();
        while sessions.outcome_receiver().is_empty() {
            thread::yield_now();
        }

        begin(&mut sessions, &other_bank);
        assert_eq!(sessions.take_outcome(other_bank.bank_id()), None);
        sessions.abort(other_bank.bank_id()).unwrap();
        let message = sessions
            .outcome_receiver()
            .try_recv()
            .expect("replay waits on the receiver for outcomes that are not recorded yet");
        assert_eq!(message.bank_id, bank.bank_id());
    }

    #[test]
    fn block_that_failed_verification_takes_no_more_entries() {
        let (mut sessions, _bank_forks, bank) = new_sessions_with_bank_at_slot();
        let bank_id = bank.bank_id();
        let entry_not_following_the_parent = next_entry(&Hash::default(), 1, vec![]);

        let session = sessions
            .get_or_begin_session(bank_id, SLOT, PARENT_BANK_LAST_ENTRY_HASH)
            .unwrap()
            .unwrap();
        for entry_view in entry_views_for_tests(vec![entry_not_following_the_parent]) {
            session.submit_entry(entry_view).unwrap();
        }
        let message = sessions.outcome_receiver().recv().unwrap();
        sessions.record_outcome(message);

        assert_matches!(
            sessions.get_or_begin_session(bank_id, SLOT, PARENT_BANK_LAST_ENTRY_HASH),
            Ok(None)
        );
        sessions.notify_all_entries_submitted(bank_id).unwrap();
        assert_eq!(
            sessions.take_outcome(bank_id),
            Some(BlockVerificationOutcome::VerificationFailed(
                VerificationFailureReason::InvalidEntryHash
            ))
        );
    }

    #[test]
    fn block_replacing_another_of_the_same_slot_has_its_own_outcome() {
        let (mut sessions, bank_forks, bank) = new_sessions_with_bank_at_slot();

        begin(&mut sessions, &bank);
        let new_bank = replace_bank_at_slot(&bank_forks, &bank);
        begin(&mut sessions, &new_bank);
        sessions
            .notify_all_entries_submitted(new_bank.bank_id())
            .unwrap();

        assert_matches!(
            sessions.wait_for_outcome(new_bank.bank_id()),
            Ok(BlockVerificationOutcome::Verified(_))
        );
        assert_eq!(sessions.take_outcome(bank.bank_id()), None);
    }

    #[test]
    fn blocks_whose_bank_left_bank_forks_are_aborted() {
        let (mut sessions, bank_forks, bank) = new_sessions_with_bank_at_slot();
        let bank_id = bank.bank_id();

        begin(&mut sessions, &bank);
        sessions.abort_blocks_not_in(&bank_forks).unwrap();
        begin(&mut sessions, &bank);

        bank_forks.write().unwrap().remove(SLOT).unwrap();
        sessions.abort_blocks_not_in(&bank_forks).unwrap();
        assert_eq!(
            sessions.wait_for_outcome(bank_id),
            Ok(BlockVerificationOutcome::Aborted)
        );
    }
}
