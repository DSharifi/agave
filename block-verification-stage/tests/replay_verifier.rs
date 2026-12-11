use {
    crate::helpers::{
        BANK_ID, BOGUS_HASH, PARENT_BANK_LAST_ENTRY_HASH, RECV_TIMEOUT, SLOT,
        TEST_SCHEDULER_CONFIG, TestBank,
    },
    block_verification_stage::{
        ReplayBlockVerifier, TransactionExecutionContext,
        messages::{BlockVerificationOutcome, VerificationFailureReason},
        run_scheduler,
    },
    solana_accounts_db::bank_id::BankId,
    solana_clock::Slot,
    solana_leader_schedule::SlotLeader,
    solana_runtime::bank::Bank,
    std::{
        assert_matches,
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
        thread,
        time::Instant,
    },
};

pub mod helpers;

const NUM_ENTRIES: usize = 6;
const NUM_SIGNATURES: u8 = 1;

fn start_verifier(test_bank: &TestBank) -> (Arc<AtomicBool>, ReplayBlockVerifier) {
    let shutdown_flag = Arc::new(AtomicBool::new(false));
    let stage = run_scheduler(
        TEST_SCHEDULER_CONFIG,
        shutdown_flag.clone(),
        test_bank.bank_forks(),
        TransactionExecutionContext::default(),
    );
    (shutdown_flag, ReplayBlockVerifier::new(stage))
}

fn shut_down(shutdown_flag: &AtomicBool, verifier: ReplayBlockVerifier) {
    shutdown_flag.store(true, Ordering::Relaxed);
    assert_matches!(verifier.join(), Ok(()));
}

fn insert_bank_from_root(test_bank: &TestBank, slot: Slot) -> BankId {
    let bank_forks = test_bank.bank_forks();
    let root_bank = bank_forks.read().unwrap().root_bank();
    Bank::new_from_parent_with_bank_forks(&bank_forks, root_bank, SlotLeader::default(), slot)
        .bank_id()
}

#[test]
fn block_submitted_in_several_batches_passes_verification() {
    let test_bank = TestBank::new();
    let (shutdown_flag, verifier) = start_verifier(&test_bank);

    let mut first_batch =
        test_bank.entry_views_for_chain(PARENT_BANK_LAST_ENTRY_HASH, NUM_ENTRIES, NUM_SIGNATURES);
    let second_batch = first_batch.split_off(NUM_ENTRIES / 2);
    verifier
        .submit_entries(BANK_ID, SLOT, PARENT_BANK_LAST_ENTRY_HASH, first_batch)
        .unwrap();
    verifier
        .submit_entries(BANK_ID, SLOT, PARENT_BANK_LAST_ENTRY_HASH, second_batch)
        .unwrap();

    assert_eq!(
        verifier.finish(BANK_ID),
        Ok(BlockVerificationOutcome::Verified)
    );

    shut_down(&shutdown_flag, verifier);
}

#[test]
fn failed_block_outcome_can_be_taken_before_finishing_the_block() {
    let test_bank = TestBank::new();
    let (shutdown_flag, verifier) = start_verifier(&test_bank);

    let entry_views_not_chained_to_parent =
        test_bank.entry_views_for_chain(BOGUS_HASH, NUM_ENTRIES, NUM_SIGNATURES);
    verifier
        .submit_entries(
            BANK_ID,
            SLOT,
            PARENT_BANK_LAST_ENTRY_HASH,
            entry_views_not_chained_to_parent,
        )
        .unwrap();

    let deadline = Instant::now() + RECV_TIMEOUT;
    let outcome = loop {
        if let Some(outcome) = verifier.take_outcome(BANK_ID) {
            break outcome;
        }
        assert!(Instant::now() < deadline, "no outcome for the failed block");
        thread::yield_now();
    };
    assert_eq!(
        outcome,
        BlockVerificationOutcome::VerificationFailed(VerificationFailureReason::InvalidEntryHash)
    );

    shut_down(&shutdown_flag, verifier);
}

#[test]
fn block_of_a_replaced_bank_is_aborted_when_its_slot_is_verified_again() {
    let test_bank = TestBank::new();
    let (shutdown_flag, verifier) = start_verifier(&test_bank);

    let replaced_bank_entry_views =
        test_bank.entry_views_for_chain(PARENT_BANK_LAST_ENTRY_HASH, NUM_ENTRIES, NUM_SIGNATURES);
    verifier
        .submit_entries(
            BANK_ID,
            SLOT,
            PARENT_BANK_LAST_ENTRY_HASH,
            replaced_bank_entry_views,
        )
        .unwrap();

    test_bank.bank_forks().write().unwrap().remove(SLOT);
    let replacement_bank_id = insert_bank_from_root(&test_bank, SLOT);
    let replacement_bank_entry_views =
        test_bank.entry_views_for_chain(PARENT_BANK_LAST_ENTRY_HASH, NUM_ENTRIES, NUM_SIGNATURES);
    verifier
        .submit_entries(
            replacement_bank_id,
            SLOT,
            PARENT_BANK_LAST_ENTRY_HASH,
            replacement_bank_entry_views,
        )
        .unwrap();

    assert_eq!(
        verifier.finish(replacement_bank_id),
        Ok(BlockVerificationOutcome::Verified)
    );

    shut_down(&shutdown_flag, verifier);
}

#[test]
fn aborting_blocks_not_in_bank_forks_releases_their_slots() {
    let test_bank = TestBank::new();
    let (shutdown_flag, verifier) = start_verifier(&test_bank);

    let removed_bank_entry_views =
        test_bank.entry_views_for_chain(PARENT_BANK_LAST_ENTRY_HASH, NUM_ENTRIES, NUM_SIGNATURES);
    verifier
        .submit_entries(
            BANK_ID,
            SLOT,
            PARENT_BANK_LAST_ENTRY_HASH,
            removed_bank_entry_views,
        )
        .unwrap();
    test_bank.bank_forks().write().unwrap().remove(SLOT);
    verifier
        .abort_blocks_not_in(&test_bank.bank_forks().read().unwrap())
        .unwrap();
    assert_eq!(verifier.take_outcome(BANK_ID), None);

    let new_bank_id = insert_bank_from_root(&test_bank, SLOT);
    verifier
        .submit_entries(new_bank_id, SLOT, PARENT_BANK_LAST_ENTRY_HASH, [])
        .unwrap();
    assert_eq!(
        verifier.finish(new_bank_id),
        Ok(BlockVerificationOutcome::Verified)
    );

    shut_down(&shutdown_flag, verifier);
}

#[test]
fn blocks_finished_concurrently_each_get_their_own_outcome() {
    let test_bank = TestBank::new();
    let (shutdown_flag, verifier) = start_verifier(&test_bank);
    let other_slot = SLOT + 1;
    let other_bank_id = insert_bank_from_root(&test_bank, other_slot);

    let bank_ids_and_slots = [(BANK_ID, SLOT), (other_bank_id, other_slot)];
    for (bank_id, slot) in bank_ids_and_slots {
        let entry_views = test_bank.entry_views_for_chain(
            PARENT_BANK_LAST_ENTRY_HASH,
            NUM_ENTRIES,
            NUM_SIGNATURES,
        );
        verifier
            .submit_entries(bank_id, slot, PARENT_BANK_LAST_ENTRY_HASH, entry_views)
            .unwrap();
    }

    let shared_verifier = &verifier;
    let outcomes = thread::scope(|scope| {
        let handles = bank_ids_and_slots
            .map(|(bank_id, _slot)| scope.spawn(move || shared_verifier.finish(bank_id)));
        handles.map(|handle| handle.join().unwrap())
    });
    assert_eq!(
        outcomes,
        [
            Ok(BlockVerificationOutcome::Verified),
            Ok(BlockVerificationOutcome::Verified)
        ]
    );

    shut_down(&shutdown_flag, verifier);
}
