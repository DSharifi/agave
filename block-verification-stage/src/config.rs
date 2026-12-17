use std::{num::NonZeroUsize, thread};

const DEFAULT_REPLAY_TO_BLOCK_VERIFICATION_CHANNEL_SIZE: usize = 2048;
const DEFAULT_BLOCK_VERIFICATION_TO_REPLAY_CHANNEL_SIZE: usize = 2048;
const DEFAULT_NUM_ENTRY_HASH_WORKERS: NonZeroUsize = NonZeroUsize::new(1).unwrap();
const DEFAULT_MAX_ENTRY_HASH_VERIFICATIONS_IN_FLIGHT: NonZeroUsize =
    NonZeroUsize::new(4096).unwrap();
const DEFAULT_MAX_SIGNATURE_VERIFICATIONS_IN_FLIGHT: NonZeroUsize = NonZeroUsize::new(512).unwrap();
const DEFAULT_MAX_SIGNATURES_PER_VERIFICATION_REQUEST: NonZeroUsize = NonZeroUsize::new(8).unwrap();
const DEFAULT_NUM_TRANSACTION_CHECK_WORKERS: NonZeroUsize = NonZeroUsize::new(2).unwrap();
const DEFAULT_MAX_TRANSACTION_CHECKS_IN_FLIGHT: NonZeroUsize = NonZeroUsize::new(512).unwrap();
const CPUS_PER_SIGNATURE_AND_EXECUTION_WORKER: usize = 4;
const DEFAULT_SIGNATURE_LAG_FOR_SPARE_WORKERS: usize = 1024;
const DEFAULT_MAX_TRANSACTION_EXECUTIONS_IN_FLIGHT_PER_WORKER: NonZeroUsize =
    NonZeroUsize::new(16).unwrap();
const DEFAULT_NUM_FOOTER_CHECK_WORKERS: NonZeroUsize = NonZeroUsize::new(4).unwrap();
const DEFAULT_MAX_FOOTER_CHECKS_IN_FLIGHT: NonZeroUsize = NonZeroUsize::new(64).unwrap();

#[derive(Debug, Clone)]
pub struct SchedulerConfig {
    pub replay_to_block_verification_channel_size: usize,
    pub block_verification_to_replay_channel_size: usize,
    pub num_entry_hash_workers: NonZeroUsize,
    pub max_entry_hash_verifications_in_flight: NonZeroUsize,
    pub num_signature_workers: NonZeroUsize,
    pub num_spare_signature_workers: usize,
    pub signature_lag_for_spare_workers: usize,
    pub max_signature_verifications_in_flight: NonZeroUsize,
    pub max_signatures_per_verification_request: NonZeroUsize,
    pub num_transaction_check_workers: NonZeroUsize,
    pub max_transaction_checks_in_flight: NonZeroUsize,
    pub num_transaction_execution_workers: NonZeroUsize,
    pub max_transaction_executions_in_flight_per_worker: NonZeroUsize,
    pub num_footer_check_workers: NonZeroUsize,
    pub max_footer_checks_in_flight: NonZeroUsize,
}

impl Default for SchedulerConfig {
    fn default() -> Self {
        let num_cpus = thread::available_parallelism().map_or(1, NonZeroUsize::get);
        let num_signature_and_execution_workers =
            NonZeroUsize::new(num_cpus / CPUS_PER_SIGNATURE_AND_EXECUTION_WORKER)
                .unwrap_or(NonZeroUsize::MIN);
        let max_num_signature_workers = num_cpus.saturating_mul(2) / 3;
        Self {
            replay_to_block_verification_channel_size:
                DEFAULT_REPLAY_TO_BLOCK_VERIFICATION_CHANNEL_SIZE,
            block_verification_to_replay_channel_size:
                DEFAULT_BLOCK_VERIFICATION_TO_REPLAY_CHANNEL_SIZE,
            num_entry_hash_workers: DEFAULT_NUM_ENTRY_HASH_WORKERS,
            max_entry_hash_verifications_in_flight: DEFAULT_MAX_ENTRY_HASH_VERIFICATIONS_IN_FLIGHT,
            num_signature_workers: num_signature_and_execution_workers,
            num_spare_signature_workers: max_num_signature_workers
                .saturating_sub(num_signature_and_execution_workers.get()),
            signature_lag_for_spare_workers: DEFAULT_SIGNATURE_LAG_FOR_SPARE_WORKERS,
            max_signature_verifications_in_flight: DEFAULT_MAX_SIGNATURE_VERIFICATIONS_IN_FLIGHT,
            max_signatures_per_verification_request:
                DEFAULT_MAX_SIGNATURES_PER_VERIFICATION_REQUEST,
            num_transaction_check_workers: DEFAULT_NUM_TRANSACTION_CHECK_WORKERS,
            max_transaction_checks_in_flight: DEFAULT_MAX_TRANSACTION_CHECKS_IN_FLIGHT,
            num_transaction_execution_workers: num_signature_and_execution_workers,
            max_transaction_executions_in_flight_per_worker:
                DEFAULT_MAX_TRANSACTION_EXECUTIONS_IN_FLIGHT_PER_WORKER,
            num_footer_check_workers: DEFAULT_NUM_FOOTER_CHECK_WORKERS,
            max_footer_checks_in_flight: DEFAULT_MAX_FOOTER_CHECKS_IN_FLIGHT,
        }
    }
}
