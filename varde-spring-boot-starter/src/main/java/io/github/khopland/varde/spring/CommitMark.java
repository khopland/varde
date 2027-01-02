package io.github.khopland.varde.spring;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.Ordered;
import org.springframework.jdbc.datasource.ConnectionHolder;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/**
 * Tells whether the current Spring transaction has committed. Spring still calls it active while its after-commit callbacks
 * run, but nothing commits what they write in it. The mark hears of the commit before any other callback, if it was made
 * before the commit.
 *
 * <p>It also tells which transaction a connection belongs to. When a transaction of another manager begins inside one, Spring
 * sets the callbacks of the outer one aside, but leaves its connection bound. What is written on that connection commits with
 * the outer one, and must not wait for the callbacks of the inner one.
 */
final class CommitMark implements TransactionSynchronization {

    private static final Logger log = LoggerFactory.getLogger(CommitMark.class);

    /** The mark is bound to the thread under this while its transaction lasts, also while another one runs inside it. */
    private record Owned(ConnectionHolder connection) {}

    private final List<Owned> owned = new ArrayList<>(1);
    /** What was registered for this transaction while another one ran inside it. */
    private final List<TransactionSynchronization> registeredInside = new ArrayList<>(0);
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

    /** The mark of the transaction that the connection belongs to. Without a known one, that is the current transaction. */
    static CommitMark of(ConnectionHolder connection) {
        if (TransactionSynchronizationManager.getResource(new Owned(connection)) instanceof CommitMark mark) {
            return mark;
        }
        CommitMark mark = current();
        mark.own(connection);
        return mark;
    }

    private void own(ConnectionHolder connection) {
        Owned key = new Owned(connection);
        TransactionSynchronizationManager.bindResource(key, this);
        owned.add(key);
    }

    /** At the start of the transaction: takes the connections that are bound now and belong to no other. */
    void ownConnections() {
        for (Map.Entry<Object, Object> bound : Map.copyOf(TransactionSynchronizationManager.getResourceMap()).entrySet()) {
            if (bound.getKey() instanceof DataSource && bound.getValue() instanceof ConnectionHolder connection) {
                of(connection);
            }
        }
    }

    /** The callbacks of this transaction. Spring only knows those of the innermost one. */
    List<TransactionSynchronization> callbacks() {
        return isInnermost() ? TransactionSynchronizationManager.getSynchronizations() : registeredInside;
    }

    void register(TransactionSynchronization callback) {
        if (isInnermost()) {
            TransactionSynchronizationManager.registerSynchronization(callback);
        } else {
            registeredInside.add(callback);
        }
    }

    private boolean isInnermost() {
        return TransactionSynchronizationManager.getSynchronizations().contains(this);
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
    public void savepoint(Object savepoint) {
        registeredInside.forEach(s -> s.savepoint(savepoint));
    }

    @Override
    public void savepointRollback(Object savepoint) {
        registeredInside.forEach(s -> s.savepointRollback(savepoint));
    }

    @Override
    public void afterCommit() {
        committed = true;
        forEachInside(TransactionSynchronization::afterCommit);
    }

    /** An exception would keep the callbacks of the application from running. */
    private void forEachInside(Consumer<TransactionSynchronization> callback) {
        for (TransactionSynchronization synchronization : registeredInside) {
            try {
                callback.accept(synchronization);
            } catch (RuntimeException e) {
                log.warn("An action after the end of a Spring transaction failed", e);
            }
        }
    }

    @Override
    public void afterCompletion(int status) {
        owned.forEach(TransactionSynchronizationManager::unbindResourceIfPossible);
        owned.clear();
        forEachInside(s -> s.afterCompletion(status));
        if (joined && !committed && status == STATUS_COMMITTED) {
            log.error("Varde was called from an after-commit callback of a Spring transaction and took it for one that is still"
                + " open, so what it wrote may be lost. Call SpringTransactionBinding.watch(transactionManager) for a"
                + " transaction manager that is not a Spring bean");
        }
    }
}
