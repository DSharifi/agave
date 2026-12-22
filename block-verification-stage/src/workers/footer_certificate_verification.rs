use {
    crate::messages::worker::{
        FooterCertificateVerificationError, FooterCertificateVerificationRequest,
    },
    solana_accounts_db::bank_id::BankId,
    solana_runtime::{
        bank_forks::BankForks, block_component_processor::footer::VerifiedFooterCertificate,
    },
    std::sync::RwLock,
};

pub(crate) const THREAD_NAME_PREFIX: &str = "solBlkVerFtr";

pub(crate) fn verify_footer_certificate(
    bank_forks: &RwLock<BankForks>,
    bank_id: BankId,
    FooterCertificateVerificationRequest {
        slot,
        shred_version,
        certificate,
    }: FooterCertificateVerificationRequest,
) -> Result<VerifiedFooterCertificate, FooterCertificateVerificationError> {
    let bank = bank_forks
        .read()
        .unwrap()
        .get(slot)
        .filter(|bank| bank.bank_id() == bank_id)
        .ok_or(FooterCertificateVerificationError::BankNotFound)?;

    certificate
        .verify(&bank, shred_version)
        .map_err(FooterCertificateVerificationError::InvalidCertificate)
}
