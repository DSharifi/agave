use {
    solana_accounts_db::bank_id::BankId,
    solana_clock::Slot,
    solana_runtime::{bank::Bank, bank_forks::BankForks},
    std::sync::{
        Arc, RwLock,
        atomic::{AtomicBool, Ordering},
    },
};

pub(crate) struct ShutdownOnDrop(Arc<AtomicBool>);

impl Drop for ShutdownOnDrop {
    fn drop(&mut self) {
        self.shutdown();
    }
}

impl From<Arc<AtomicBool>> for ShutdownOnDrop {
    fn from(value: Arc<AtomicBool>) -> Self {
        Self(value)
    }
}

impl ShutdownOnDrop {
    pub(crate) fn signal(&self) -> &Arc<AtomicBool> {
        &self.0
    }

    pub(crate) fn shutdown(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

pub(crate) fn find_bank(
    bank_forks: &RwLock<BankForks>,
    slot: Slot,
    bank_id: BankId,
) -> Option<Arc<Bank>> {
    bank_forks
        .read()
        .unwrap()
        .get(slot)
        .filter(|bank| bank.bank_id() == bank_id)
}
