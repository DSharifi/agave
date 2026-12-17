use {
    ahash::AHashMap,
    solana_pubkey::Pubkey,
    std::{cmp::Reverse, collections::BinaryHeap, mem},
};

#[derive(Default)]
pub(super) struct DependencyTracker {
    transactions: Vec<TrackedTransaction>,
    account_users: AHashMap<Pubkey, AccountUsers>,
    ready_transactions: BinaryHeap<Reverse<usize>>,
}

struct TrackedTransaction {
    completed: bool,
    num_pending_predecessors: usize,
    successors: Vec<usize>,
}

#[derive(Default)]
struct AccountUsers {
    last_writer: Option<usize>,
    readers_since_last_write: Vec<usize>,
}

impl DependencyTracker {
    pub(super) fn num_registered(&self) -> usize {
        self.transactions.len()
    }

    pub(super) fn register<'a>(&mut self, accounts: impl IntoIterator<Item = (&'a Pubkey, bool)>) {
        let transaction_index = self.transactions.len();
        let mut num_pending_predecessors: usize = 0;
        let mut add_predecessor = |predecessor_index: usize| {
            let predecessor = self.transactions.get_mut(predecessor_index).expect(
                "the predecessors are earlier transactions, as checked transactions have unique \
                 accounts",
            );
            let already_a_successor = predecessor.successors.last() == Some(&transaction_index);
            if predecessor.completed || already_a_successor {
                return;
            }
            predecessor.successors.push(transaction_index);
            num_pending_predecessors = num_pending_predecessors
                .checked_add(1)
                .expect("the predecessors of a transaction are bounded by its accounts");
        };

        for (account, is_writable) in accounts {
            let users = self.account_users.entry(*account).or_default();
            if !is_writable {
                if let Some(last_writer) = users.last_writer {
                    add_predecessor(last_writer);
                }
                users.readers_since_last_write.push(transaction_index);
                continue;
            }

            // The readers since the last write wait for the last writer, so waiting for them
            // covers it.
            if users.readers_since_last_write.is_empty()
                && let Some(last_writer) = users.last_writer
            {
                add_predecessor(last_writer);
            }
            for reader in users.readers_since_last_write.drain(..) {
                add_predecessor(reader);
            }
            users.last_writer = Some(transaction_index);
        }

        self.transactions.push(TrackedTransaction {
            completed: false,
            num_pending_predecessors,
            successors: Vec::new(),
        });
        if num_pending_predecessors == 0 {
            self.ready_transactions.push(Reverse(transaction_index));
        }
    }

    pub(super) fn has_successors(&self, transaction_index: usize) -> bool {
        self.transactions
            .get(transaction_index)
            .is_some_and(|transaction| !transaction.successors.is_empty())
    }

    pub(super) fn pop_ready(&mut self) -> Option<usize> {
        self.ready_transactions
            .pop()
            .map(|Reverse(transaction_index)| transaction_index)
    }

    pub(super) fn complete(&mut self, transaction_index: usize) {
        let transaction = self
            .transactions
            .get_mut(transaction_index)
            .expect("only registered transactions are executed");
        transaction.completed = true;
        let successors = mem::take(&mut transaction.successors);

        for successor_index in successors {
            let successor = self
                .transactions
                .get_mut(successor_index)
                .expect("the successors of a transaction are registered");
            successor.num_pending_predecessors = successor
                .num_pending_predecessors
                .checked_sub(1)
                .expect("each predecessor of a transaction is counted once and completes once");
            if successor.num_pending_predecessors == 0 {
                self.ready_transactions.push(Reverse(successor_index));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use {super::*, std::iter, test_case::test_case};

    const A: Pubkey = Pubkey::new_from_array([1; 32]);
    const B: Pubkey = Pubkey::new_from_array([2; 32]);
    const C: Pubkey = Pubkey::new_from_array([3; 32]);

    struct TransactionAccounts {
        writes: &'static [Pubkey],
        reads: &'static [Pubkey],
    }

    fn register(tracker: &mut DependencyTracker, accounts: &TransactionAccounts) {
        let writes = accounts.writes.iter().map(|account| (account, true));
        let reads = accounts.reads.iter().map(|account| (account, false));
        tracker.register(writes.chain(reads));
    }

    fn pop_all_ready(tracker: &mut DependencyTracker) -> Vec<usize> {
        iter::from_fn(|| tracker.pop_ready()).collect()
    }

    #[test_case(
        &[
            TransactionAccounts { writes: &[A], reads: &[] },
            TransactionAccounts { writes: &[B], reads: &[] },
            TransactionAccounts { writes: &[], reads: &[C] },
        ],
        &[0, 1, 2],
        &[(0, &[]), (1, &[]), (2, &[])];
        "transactions without conflict are ready at once"
    )]
    #[test_case(
        &[
            TransactionAccounts { writes: &[A], reads: &[] },
            TransactionAccounts { writes: &[A], reads: &[] },
        ],
        &[0],
        &[(0, &[1]), (1, &[])];
        "transaction writing an account an earlier one writes waits for it"
    )]
    #[test_case(
        &[
            TransactionAccounts { writes: &[A], reads: &[] },
            TransactionAccounts { writes: &[], reads: &[A] },
        ],
        &[0],
        &[(0, &[1]), (1, &[])];
        "transaction reading an account an earlier one writes waits for it"
    )]
    #[test_case(
        &[
            TransactionAccounts { writes: &[], reads: &[A] },
            TransactionAccounts { writes: &[A], reads: &[] },
        ],
        &[0],
        &[(0, &[1]), (1, &[])];
        "transaction writing an account an earlier one reads waits for it"
    )]
    #[test_case(
        &[
            TransactionAccounts { writes: &[], reads: &[A] },
            TransactionAccounts { writes: &[], reads: &[A] },
            TransactionAccounts { writes: &[A], reads: &[] },
        ],
        &[0, 1],
        &[(0, &[]), (1, &[2]), (2, &[])];
        "transaction writing an account waits for every earlier reader of it"
    )]
    #[test_case(
        &[
            TransactionAccounts { writes: &[A], reads: &[] },
            TransactionAccounts { writes: &[], reads: &[A] },
            TransactionAccounts { writes: &[], reads: &[A] },
            TransactionAccounts { writes: &[A], reads: &[] },
        ],
        &[0],
        &[(0, &[1, 2]), (2, &[]), (1, &[3]), (3, &[])];
        "transactions reading an account an earlier one writes are ready together once it completed"
    )]
    #[test_case(
        &[
            TransactionAccounts { writes: &[A, B], reads: &[C] },
            TransactionAccounts { writes: &[A, B], reads: &[C] },
        ],
        &[0],
        &[(0, &[1]), (1, &[])];
        "transaction conflicting with an earlier one on several accounts waits for it once"
    )]
    #[test_case(
        &[
            TransactionAccounts { writes: &[A], reads: &[] },
            TransactionAccounts { writes: &[B], reads: &[] },
            TransactionAccounts { writes: &[A], reads: &[B] },
            TransactionAccounts { writes: &[C], reads: &[] },
        ],
        &[0, 1, 3],
        &[(1, &[]), (0, &[2]), (3, &[]), (2, &[])];
        "transaction waits for every earlier one it conflicts with"
    )]
    fn transaction_is_ready_once_the_earlier_ones_it_conflicts_with_completed(
        accounts_per_transaction: &[TransactionAccounts],
        expected_ready_once_registered: &[usize],
        completed_and_expected_ready: &[(usize, &[usize])],
    ) {
        let mut tracker = DependencyTracker::default();
        for accounts in accounts_per_transaction {
            register(&mut tracker, accounts);
        }
        assert_eq!(pop_all_ready(&mut tracker), expected_ready_once_registered);

        for &(completed_transaction_index, expected_ready) in completed_and_expected_ready {
            tracker.complete(completed_transaction_index);
            assert_eq!(
                pop_all_ready(&mut tracker),
                expected_ready,
                "ready once transaction {completed_transaction_index} completed"
            );
        }
    }

    #[test]
    fn transaction_registered_after_earlier_conflicting_ones_completed_does_not_wait_for_them() {
        let mut tracker = DependencyTracker::default();
        register(
            &mut tracker,
            &TransactionAccounts {
                writes: &[A],
                reads: &[],
            },
        );
        register(
            &mut tracker,
            &TransactionAccounts {
                writes: &[],
                reads: &[B],
            },
        );
        assert_eq!(pop_all_ready(&mut tracker), [0, 1]);
        tracker.complete(0);

        register(
            &mut tracker,
            &TransactionAccounts {
                writes: &[A, B],
                reads: &[],
            },
        );
        assert!(
            pop_all_ready(&mut tracker).is_empty(),
            "the reader of B has not completed"
        );
        tracker.complete(1);
        assert_eq!(pop_all_ready(&mut tracker), [2]);
    }
}
