package io.datamesh.distrib;

/** Point-in-time counts. {@code pending} includes fragments waiting for a retry delay. */
public record Progress(int total, int completed, int failed, int inFlight, int pending) {}
