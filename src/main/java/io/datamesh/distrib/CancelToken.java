package io.datamesh.distrib;

import java.util.concurrent.CancellationException;

/** Cooperative cancellation signal handed to every attempt. Workers check it between units of work. */
public final class CancelToken {

    private volatile boolean cancelled;

    public void cancel() {
        cancelled = true;
    }

    public boolean isCancelled() {
        return cancelled || Thread.currentThread().isInterrupted();
    }

    public void throwIfCancelled() {
        if (isCancelled()) {
            throw new CancellationException("cancelled");
        }
    }
}
