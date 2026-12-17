use {
    crate::{
        messages::worker::{
            TransactionExecutionError, TransactionExecutionRequest, TransactionExecutionResponse,
        },
        utils::find_bank,
    },
    solana_accounts_db::bank_id::BankId,
    solana_runtime::{
        bank::{Bank, TransactionStatusUpdate},
        bank_forks::BankForks,
        prioritization_fee_cache::PrioritizationFeeCache,
        transaction_execution::{
            TransactionBatchWithIndexes, TransactionStatusSender, check_block_cost_limits,
            execute_batch_with_deferred_status_updates,
        },
        vote_sender_types::ReplayVoteSendType,
    },
    solana_runtime_transaction::runtime_transaction::ReplayTransaction,
    solana_svm_timings::ExecuteTimings,
    std::sync::{Arc, RwLock},
};

pub(crate) const THREAD_NAME_PREFIX: &str = "solBlkVerExec";

#[derive(Clone, Debug, Default)]
pub struct TransactionExecutionContext {
    pub transaction_status_sender: Option<TransactionStatusSender>,
    pub log_messages_bytes_limit: Option<usize>,
    pub prioritization_fee_cache: Option<Arc<PrioritizationFeeCache>>,
}

/// Executes and commits the transaction in the bank of the block, and adds its cost to the cost of
/// the block. The status cache update of the transaction, if committed, is returned instead of
/// applied. The status cache updates of earlier transactions given with it are applied.
pub(crate) fn execute_transaction(
    bank_forks: &RwLock<BankForks>,
    context: &TransactionExecutionContext,
    bank_id: BankId,
    TransactionExecutionRequest {
        slot,
        transaction_index,
        worker_index,
        transaction,
        already_processed,
        status_updates_to_apply,
    }: TransactionExecutionRequest,
) -> TransactionExecutionResponse {
    let mut execute_timings = ExecuteTimings::default();
    // A bank that is not in bank forks was removed, and its statuses cleared.
    let Some(bank) = find_bank(bank_forks, slot, bank_id) else {
        return TransactionExecutionResponse {
            transaction_index,
            worker_index,
            result: Err(TransactionExecutionError::BankNotFound),
            execute_timings,
            status_update: None,
        };
    };
    let (result, status_update) = execute(
        &bank,
        context,
        transaction_index,
        &transaction,
        already_processed,
        &mut execute_timings,
    );
    if !status_updates_to_apply.is_empty() {
        let _applied = bank.apply_transaction_status_updates(&status_updates_to_apply);
    }
    TransactionExecutionResponse {
        transaction_index,
        worker_index,
        result,
        execute_timings,
        status_update,
    }
}

fn execute(
    bank: &Arc<Bank>,
    context: &TransactionExecutionContext,
    transaction_index: usize,
    transaction: &ReplayTransaction,
    already_processed: bool,
    execute_timings: &mut ExecuteTimings,
) -> (
    Result<(), TransactionExecutionError>,
    Option<TransactionStatusUpdate>,
) {
    let batch = TransactionBatchWithIndexes {
        batch: bank.prepare_unlocked_batch_from_single_tx(transaction),
        transaction_indexes: vec![transaction_index],
    };
    let (costs, mut status_updates) = execute_batch_with_deferred_status_updates(
        &batch,
        bank,
        context.transaction_status_sender.as_ref(),
        None,
        ReplayVoteSendType::Executed {
            replay_bank_id: bank.bank_id(),
            replay_slot: bank.slot(),
        },
        execute_timings,
        context.log_messages_bytes_limit,
        context.prioritization_fee_cache.as_deref(),
        |_| already_processed,
    );
    let status_update = status_updates.pop();
    let costs = match costs {
        Ok(costs) => costs,
        Err(err) => {
            return (
                Err(TransactionExecutionError::ExecutionFailed(err)),
                status_update,
            );
        }
    };
    let [cost] = costs.as_slice() else {
        unreachable!("a batch of one transaction has one cost");
    };

    let result = check_block_cost_limits(
        &mut bank.write_cost_tracker().unwrap(),
        transaction,
        cost.tracked_cost(),
    )
    .map_err(TransactionExecutionError::ExecutionFailed);
    (result, status_update)
}
