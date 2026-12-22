use {
    agave_bls_cert_verify::cert_verify::test_create_base2_unverified_certificate,
    agave_votor_messages::{
        certificate::{CertSignature, CertificateType},
        consensus_message::Block,
    },
    block_verification_stage::{
        BlockVerificationStage, SchedulerConfig,
        messages::{BlockVerificationOutcome, BlockVerificationToReplayMessage},
        stage::{BlockVerificationSession, Started},
    },
    bytes::Bytes,
    solana_account::AccountSharedData,
    solana_accounts_db::bank_id::BankId,
    solana_clock::Slot,
    solana_entry::{
        block_component::{BlockFinalizationCert, VotesAggregate},
        entry::{EntryView, entry_views_for_tests, next_entry_mut},
    },
    solana_hash::Hash,
    solana_keypair::Keypair,
    solana_leader_schedule::SlotLeader,
    solana_runtime::{
        bank::Bank,
        bank_forks::BankForks,
        block_component_processor::footer::{
            UnverifiedFooterCertificate, VerifiedFooterCertificates,
        },
        genesis_utils::{ValidatorVoteKeypairs, create_genesis_config_with_vote_accounts},
    },
    solana_signer::Signer,
    solana_system_interface::program as system_program,
    solana_system_transaction as system_transaction,
    solana_transaction::Transaction,
    std::{
        num::NonZeroUsize,
        sync::{Arc, RwLock},
        time::Duration,
    },
};

pub const TEST_SCHEDULER_CONFIG: SchedulerConfig = SchedulerConfig {
    // Room for every message a test sends, so sending never waits on the scheduler.
    replay_to_block_verification_channel_size: 1024,
    block_verification_to_replay_channel_size: 10,
    num_entry_hash_workers: NonZeroUsize::new(2).unwrap(),
    max_entry_hash_verifications_in_flight: NonZeroUsize::new(64).unwrap(),
    num_signature_workers: NonZeroUsize::new(2).unwrap(),
    num_spare_signature_workers: 2,
    signature_lag_for_spare_workers: 4,
    max_signature_verifications_in_flight: NonZeroUsize::new(16).unwrap(),
    max_signatures_per_verification_request: NonZeroUsize::new(4).unwrap(),
    num_transaction_check_workers: NonZeroUsize::new(2).unwrap(),
    max_transaction_checks_in_flight: NonZeroUsize::new(16).unwrap(),
    num_transaction_execution_workers: NonZeroUsize::new(2).unwrap(),
    max_transaction_executions_in_flight_per_worker: NonZeroUsize::new(8).unwrap(),
    max_transactions_scanned_per_dispatch: NonZeroUsize::new(128).unwrap(),
    num_footer_certificate_workers: NonZeroUsize::new(2).unwrap(),
    max_footer_certificate_verifications_in_flight: NonZeroUsize::new(2).unwrap(),
};
pub const BOGUS_HASH: Hash = Hash::new_from_array([1; _]);
pub const PARENT_BANK_LAST_ENTRY_HASH: Hash = Hash::new_from_array([2; _]);
/// The bank id of the first bank created from a root bank.
pub const BANK_ID: BankId = BankId::new(1);
pub const SLOT: Slot = 120;
pub const RECV_TIMEOUT: Duration = Duration::from_secs(5);
pub const NUM_HASHES_PER_ENTRY: u64 = 1; // alpenglow only allows for 1 hash per entry

/// The lamports [`TestBank::payer`] has in genesis.
pub const PAYER_LAMPORTS: u64 = 1_000_000_000;
const VALIDATOR_STAKE: u64 = 1_000_000_000;
const FINALIZED_SLOT_IN_GENESIS_EPOCH: Slot = 1;

/// Bank forks with the bank at `SLOT`, a funded payer and a blockhash for its transactions, and the
/// validator with all the stake.
pub struct TestBank {
    bank_forks: Arc<RwLock<BankForks>>,
    payer: Keypair,
    validator: ValidatorVoteKeypairs,
    recent_blockhash: Hash,
}

impl TestBank {
    pub fn new() -> Self {
        let payer = Keypair::new();
        let validator = ValidatorVoteKeypairs::new_rand();
        let mut genesis_config =
            create_genesis_config_with_vote_accounts(1, &[&validator], vec![VALIDATOR_STAKE])
                .genesis_config;
        genesis_config.add_account(
            payer.pubkey(),
            AccountSharedData::new(PAYER_LAMPORTS, 0, &system_program::id()),
        );
        let (root_bank, bank_forks) = Bank::new_with_bank_forks_for_tests(&genesis_config);
        // The root bank lacks the slot hashes sysvar that address lookup tables are resolved with.
        let bank = Bank::new_from_parent_with_bank_forks(
            &bank_forks,
            root_bank,
            SlotLeader::default(),
            SLOT,
        );
        assert_eq!(bank.bank_id(), BANK_ID);
        Self {
            bank_forks,
            payer,
            validator,
            recent_blockhash: bank.last_blockhash(),
        }
    }

    pub fn bank_forks(&self) -> Arc<RwLock<BankForks>> {
        self.bank_forks.clone()
    }

    pub fn payer(&self) -> &Keypair {
        &self.payer
    }

    pub fn recent_blockhash(&self) -> Hash {
        self.recent_blockhash
    }

    pub fn bank(&self) -> Arc<Bank> {
        self.bank_forks
            .read()
            .unwrap()
            .get(SLOT)
            .expect("the bank at `SLOT` is never removed from bank forks")
    }

    /// Returns a [`transfer`] from the payer that the bank can execute.
    pub fn transfer(&self, recipient: &Keypair, num_signatures: u8) -> Transaction {
        transfer(
            &self.payer,
            recipient,
            num_signatures,
            self.recent_blockhash,
        )
    }

    pub fn finalization_certificate(&self, shred_version: u16) -> UnverifiedFooterCertificate {
        let block = Block::new_unique(FINALIZED_SLOT_IN_GENESIS_EPOCH);
        let certificate = test_create_base2_unverified_certificate(
            std::slice::from_ref(&self.validator.bls_keypair),
            shred_version,
            CertificateType::FinalizeFast(block),
            &[0],
        );
        UnverifiedFooterCertificate::Finalization(BlockFinalizationCert {
            slot: block.slot,
            block_id: block.block_id,
            final_aggregate: VotesAggregate::from_cert_signature(CertSignature {
                signature: certificate.signature,
                bitmap: certificate.bitmap,
            }),
            notar_aggregate: None,
        })
    }

    /// Returns a chain of `num_entries` entries following `start_hash`, alternating between ticks
    /// and entries with a transfer from the payer with `num_signatures` signatures. Each transfer
    /// goes to a new recipient, so no two are the same.
    pub fn entry_views_for_chain(
        &self,
        start_hash: Hash,
        num_entries: usize,
        num_signatures: u8,
    ) -> Vec<EntryView<Bytes>> {
        let mut hash = start_hash;
        let entries = (0..num_entries)
            .map(|index| {
                let transactions = if index.is_multiple_of(2) {
                    vec![]
                } else {
                    vec![self.transfer(&Keypair::new(), num_signatures)]
                };
                next_entry_mut(&mut hash, NUM_HASHES_PER_ENTRY, transactions)
            })
            .collect();
        entry_views_for_tests(entries)
    }
}

/// Replaces the signatures of `transaction` with those of `signers` over its message.
pub fn sign(transaction: &mut Transaction, signers: &[&Keypair]) {
    let message = transaction.message_data();
    transaction.signatures = signers
        .iter()
        .map(|signer| signer.sign_message(&message))
        .collect();
}

/// Returns a transfer from `payer` to `recipient`, signed by the payer, and by the recipient too
/// with two signatures. Its static account keys are the payer, the recipient and the system
/// program.
pub fn transfer(
    payer: &Keypair,
    recipient: &Keypair,
    num_signatures: u8,
    recent_blockhash: Hash,
) -> Transaction {
    let mut transaction =
        system_transaction::transfer(payer, &recipient.pubkey(), 1, recent_blockhash);
    transaction.message.header.num_required_signatures = num_signatures;
    sign(
        &mut transaction,
        &[payer, recipient][..usize::from(num_signatures)],
    );
    transaction
}

pub fn verified() -> BlockVerificationOutcome {
    BlockVerificationOutcome::Verified(VerifiedFooterCertificates::default())
}

pub fn submit_entries(
    session: &BlockVerificationSession<Started>,
    entry_views: Vec<EntryView<Bytes>>,
) {
    for entry_view in entry_views {
        session.submit_entry(entry_view).unwrap();
    }
}

pub fn recv_outcome(stage: &BlockVerificationStage) -> BlockVerificationToReplayMessage {
    stage
        .scheduler_message_receiver()
        .recv_timeout(RECV_TIMEOUT)
        .unwrap()
}
