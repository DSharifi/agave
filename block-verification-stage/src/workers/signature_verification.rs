use {
    crate::messages::worker::{SignatureVerificationRequest, SignatureVerificationResponse},
    agave_transaction_view::transaction_view::UnsanitizedTransactionView,
    bytes::Bytes,
};

pub(crate) const THREAD_NAME_PREFIX: &str = "solBlkVerSig";

/// Verifies each signature of every transaction against the static account key of its signer.
pub(crate) fn verify_signatures(
    SignatureVerificationRequest { transactions }: SignatureVerificationRequest,
) -> SignatureVerificationResponse {
    let is_signed_by_every_signer = |transaction: &UnsanitizedTransactionView<Bytes>| {
        let signatures = transaction.signatures();
        let static_account_keys = transaction.static_account_keys();
        let num_required_signatures = usize::from(transaction.num_required_signatures());

        let has_a_signature_for_every_signer = signatures.len() == num_required_signatures;
        let every_signer_has_a_static_account_key =
            static_account_keys.len() >= num_required_signatures;

        let message = transaction.message_data();
        let every_signer_signed_the_message = || {
            signatures
                .iter()
                .zip(static_account_keys)
                .all(|(signature, signer)| signature.verify(signer.as_ref(), message))
        };

        // The signatures are only verified once their number is known to be right.
        has_a_signature_for_every_signer
            && every_signer_has_a_static_account_key
            && every_signer_signed_the_message()
    };

    SignatureVerificationResponse {
        num_transactions: transactions.len(),
        num_signatures: transactions
            .iter()
            .map(|transaction| transaction.signatures().len())
            .sum(),
        verified: transactions.iter().all(is_signed_by_every_signer),
    }
}
