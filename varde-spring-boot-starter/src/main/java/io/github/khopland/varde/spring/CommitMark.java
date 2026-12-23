package io.github.khopland.varde.spring;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.Ordered;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/**
 * Tells whether the current Spring transaction has committed. Spring still calls it active while its after-commit callbacks
 * run, but nothing commits what they write in it. The mark hears of the commit before any other callback, if it was made
 * before the commit.
 */
final class CommitMark implements TransactionSynchronization {

    private static final Logger log = LoggerFactory.getLogger(CommitMark.class);

    private boolean committed;
    private boolean joined;

    private CommitMark() {}

    /** The mark of the current transaction, whose synchronization must be active. It gets one now if it has none. */
    static CommitMark current() {
        for (TransactionSynchronization synchronization : TransactionSynchronizationManager.getSynchronizations()) {
            if (synchronization instanceof CommitMark mark) {
                return mark;
            }
        }
        CommitMark mark = new CommitMark();
        TransactionSynchronizationManager.registerSynchronization(mark);
        return mark;
    }

    /** Returns whether there is still a commit to come, for a write that joins the transaction in that case. */
    boolean join() {
        joined |= !committed;
        return !committed;
    }

    @Override
    public int getOrder() {
        return Ordered.HIGHEST_PRECEDENCE;
    }

    @Override
    public void afterCommit() {
        committed = true;
    }

    @Override
    public void afterCompletion(int status) {
        if (joined && !committed && status == STATUS_COMMITTED) {
            log.error("Varde was called from an after-commit callback of a Spring transaction and took it for one that is still"
                + " open, so what it wrote may be lost. Call SpringTransactionBinding.watch(transactionManager) for a"
                + " transaction manager that is not a Spring bean");
        }
    }
}
