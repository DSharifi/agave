use {
    super::{BlockComponentProcessor, BlockComponentProcessorError},
    crate::{
        bank::Bank,
        validated_block_finalization::{
            BlockFinalizationCertError, ValidatedBlockFinalizationCert,
        },
        validated_reward_certificate::{Error as ValidatedRewardCertError, ValidatedRewardCert},
    },
    agave_votor_messages::{
        certificate::Certificate,
        reward_certificate::{NotarRewardCertificate, SkipRewardCertificate},
    },
    crossbeam_channel::{Sender, TrySendError},
    log::warn,
    smallvec::SmallVec,
    solana_entry::block_component::BlockFinalizationCert,
    solana_hash::Hash,
    solana_pubkey::Pubkey,
    std::iter,
    thiserror::Error,
};

#[derive(Debug)]
pub struct UnverifiedBlockFooter {
    pub bank_update: FooterBankUpdate,
    pub certificates: Vec<UnverifiedFooterCertificate>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UnverifiedFooterCertificate {
    Reward {
        skip_reward_cert: Option<SkipRewardCertificate>,
        notar_reward_cert: Option<NotarRewardCertificate>,
    },
    Finalization(BlockFinalizationCert),
}

impl UnverifiedFooterCertificate {
    pub fn verify(
        self,
        bank: &Bank,
        shred_version: u16,
    ) -> Result<VerifiedFooterCertificate, FooterCertificateError> {
        match self {
            Self::Reward {
                skip_reward_cert,
                notar_reward_cert,
            } => {
                let reward_cert = ValidatedRewardCert::try_new(
                    bank,
                    shred_version,
                    &skip_reward_cert,
                    &notar_reward_cert,
                )?;
                Ok(VerifiedFooterCertificate::Reward(reward_cert))
            }
            Self::Finalization(finalization_cert) => {
                let finalization_cert = ValidatedBlockFinalizationCert::try_from_footer(
                    finalization_cert,
                    bank,
                    shred_version,
                )?;
                Ok(VerifiedFooterCertificate::Finalization(Box::new(
                    finalization_cert,
                )))
            }
        }
    }
}

#[derive(Debug, PartialEq, Eq, Error)]
pub enum FooterCertificateError {
    #[error("invalid reward certs {0}")]
    InvalidRewardCerts(#[from] ValidatedRewardCertError),
    #[error("FinalizationCertificate was invalid or failed to verify {0}")]
    InvalidFinalizationCertificate(#[from] BlockFinalizationCertError),
}

impl From<FooterCertificateError> for BlockComponentProcessorError {
    fn from(error: FooterCertificateError) -> Self {
        match error {
            FooterCertificateError::InvalidRewardCerts(error) => Self::InvalidRewardCerts(error),
            FooterCertificateError::InvalidFinalizationCertificate(error) => {
                Self::InvalidFinalizationCertificate(error)
            }
        }
    }
}

#[derive(Debug)]
pub enum VerifiedFooterCertificate {
    Reward(Option<ValidatedRewardCert>),
    Finalization(Box<ValidatedBlockFinalizationCert>),
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct VerifiedFooterCertificates {
    reward_cert: Option<ValidatedRewardCert>,
    finalization_cert: Option<Box<ValidatedBlockFinalizationCert>>,
}

impl VerifiedFooterCertificates {
    pub fn insert(&mut self, certificate: VerifiedFooterCertificate) {
        match certificate {
            VerifiedFooterCertificate::Reward(reward_cert) => self.reward_cert = reward_cert,
            VerifiedFooterCertificate::Finalization(finalization_cert) => {
                self.finalization_cert = Some(finalization_cert)
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FooterBankUpdate {
    pub(super) block_producer_time_nanos: i64,
    pub(super) bank_hash: Hash,
}

impl FooterBankUpdate {
    /// Every transaction of the block must have been executed before its footer is applied.
    pub fn apply(
        self,
        bank: &Bank,
        certificates: VerifiedFooterCertificates,
        my_pubkey: &Pubkey,
        finalization_cert_sender: Option<&Sender<SmallVec<[Certificate; 2]>>>,
    ) -> Result<(), BlockComponentProcessorError> {
        let Self {
            block_producer_time_nanos,
            bank_hash,
        } = self;
        let VerifiedFooterCertificates {
            reward_cert,
            finalization_cert,
        } = certificates;

        let vote_rewards_input = finalization_cert
            .as_ref()
            .map(|finalization_cert| finalization_cert.vote_rewards_input());
        BlockComponentProcessor::update_bank_with_footer_fields(
            bank,
            block_producer_time_nanos,
            Some(bank_hash),
            reward_cert,
            vote_rewards_input,
        )?;

        if let Some(finalization_cert) = finalization_cert
            && let Some(finalization_cert_sender) = finalization_cert_sender
        {
            let (_signers, finalize_cert, notarize_cert) = finalization_cert.into_parts();
            let certs = iter::once(finalize_cert).chain(notarize_cert).collect();
            let channel_name = "finalization_cert_sender";
            match finalization_cert_sender.try_send(certs) {
                Ok(()) => (),
                Err(TrySendError::Full(_)) => {
                    warn!("{my_pubkey}: channel \"{channel_name}\" is full, dropping msg")
                }
                Err(TrySendError::Disconnected(_)) => {
                    warn!("{my_pubkey}: channel \"{channel_name}\" disconnected")
                }
            }
        }

        Ok(())
    }
}
