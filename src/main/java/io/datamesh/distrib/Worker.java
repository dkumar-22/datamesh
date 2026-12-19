package io.datamesh.distrib;

/**
 * Executes one fragment of a job. Today's implementations run in-process; the interface is the seam where
 * a remote worker (an HTTP or gRPC client) would plug in, because everything the coordinator does
 * (timeouts, retries, reassignment, health) already treats a worker as something that can fail or hang.
 */
public interface Worker<R> {

    String name();

    R execute(int fragment, CancelToken cancel) throws Exception;
}
