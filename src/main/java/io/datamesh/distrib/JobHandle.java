package io.datamesh.distrib;

import java.util.concurrent.CompletableFuture;

/** Handle to a running job: observe progress, wait for the result, or cancel. */
public interface JobHandle<R> {

    CompletableFuture<JobResult<R>> result();

    Progress progress();

    /** Stops launching fragments and interrupts running ones. The result reports CANCELLED. */
    void cancel();
}
