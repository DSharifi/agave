use {
    super::{Bank, BankStatusCache},
    crate::status_cache::StatusCacheKey,
    ahash::AHashSet,
    solana_clock::Slot,
    solana_hash::Hash,
    solana_runtime_transaction::transaction_with_meta::TransactionWithMeta,
    solana_signature::Signature,
    solana_svm::transaction_processing_result::TransactionProcessingResult,
    solana_transaction_error::TransactionResult,
    std::mem,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TransactionStatusUpdate {
    recent_blockhash: Hash,
    message_hash: Option<Hash>,
    signature: Option<Signature>,
    status: TransactionResult<()>,
}

#[derive(Clone, Copy, Debug)]
pub struct TransactionStatusLookup {
    is_processed: bool,
    message_hash_key: StatusCacheKey,
    signature_key: StatusCacheKey,
}

#[derive(Debug, Default)]
pub struct DeferredStatusUpdates {
    status_cache_keys: AHashSet<StatusCacheKey>,
    pending: Vec<TransactionStatusUpdate>,
}

impl DeferredStatusUpdates {
    pub fn is_processed(&self, lookup: &TransactionStatusLookup) -> bool {
        lookup.is_processed || self.status_cache_keys.contains(&lookup.message_hash_key)
    }

    pub fn push(
        &mut self,
        lookup: &TransactionStatusLookup,
        status_update: TransactionStatusUpdate,
    ) {
        if status_update.message_hash.is_some() {
            self.status_cache_keys.insert(lookup.message_hash_key);
        }
        if status_update.signature.is_some() {
            self.status_cache_keys.insert(lookup.signature_key);
        }
        self.pending.push(status_update);
    }

    pub fn num_pending(&self) -> usize {
        self.pending.len()
    }

    pub fn take_pending(&mut self) -> Vec<TransactionStatusUpdate> {
        mem::take(&mut self.pending)
    }
}

impl TransactionStatusUpdate {
    pub(super) fn apply(&self, status_cache: &mut BankStatusCache, slot: Slot) {
        if let Some(message_hash) = &self.message_hash {
            status_cache.insert(
                &self.recent_blockhash,
                message_hash,
                slot,
                self.status.clone(),
            );
        }
        if let Some(signature) = &self.signature {
            status_cache.insert(&self.recent_blockhash, signature, slot, self.status.clone());
        }
    }
}

impl Bank {
    pub fn look_up_transaction_status(
        &self,
        transaction: &impl TransactionWithMeta,
    ) -> TransactionStatusLookup {
        let recent_blockhash = transaction.recent_blockhash();
        let status_cache = self.status_cache.read().unwrap();
        TransactionStatusLookup {
            is_processed: self
                .get_processed_slot(transaction, &status_cache)
                .is_some(),
            message_hash_key: status_cache
                .status_cache_key(recent_blockhash, transaction.message_hash()),
            signature_key: status_cache.status_cache_key(recent_blockhash, transaction.signature()),
        }
    }

    pub fn apply_transaction_status_updates(
        &self,
        status_updates: &[TransactionStatusUpdate],
    ) -> bool {
        let Some(_execution_guard) = self.try_enter_transaction_execution() else {
            return false;
        };
        assert!(
            !self.freeze_started(),
            "apply_transaction_status_updates() working on a bank that is already frozen or is \
             undergoing freezing!"
        );
        let mut status_cache = self.status_cache.write().unwrap();
        for status_update in status_updates {
            status_update.apply(&mut status_cache, self.slot());
        }
        true
    }

    pub(super) fn transaction_status_updates<'a>(
        &self,
        sanitized_txs: &'a [impl TransactionWithMeta],
        processing_results: &'a [TransactionProcessingResult],
    ) -> impl Iterator<Item = TransactionStatusUpdate> + 'a {
        assert_eq!(sanitized_txs.len(), processing_results.len());
        let store_signature = self.store_transaction_signatures_in_status_cache;
        sanitized_txs
            .iter()
            .zip(processing_results)
            .filter_map(move |(tx, processing_result)| {
                let processed_tx = processing_result.as_ref().ok()?;
                Some(TransactionStatusUpdate {
                    recent_blockhash: *tx.recent_blockhash(),
                    // If this is a blockhash transaction, add the message hash to the status
                    // cache to ensure that this message won't be processed again with a different
                    // signature. Nonce transactions are protected from replay via the durable
                    // nonce mechanic. This exclusion is necessary to support SIMD-0297 (nonce
                    // relaxation).
                    message_hash: processed_tx
                        .nonce_address()
                        .is_none()
                        .then(|| *tx.message_hash()),
                    // Add the transaction signature to the status cache so that transaction status
                    // can be queried by transaction signature over RPC.
                    signature: store_signature.then(|| *tx.signature()),
                    status: processed_tx.status(),
                })
            })
    }
}
