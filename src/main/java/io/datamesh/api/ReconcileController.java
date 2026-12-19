package io.datamesh.api;

import io.datamesh.reconcile.ReconcileReport;
import io.datamesh.reconcile.ReconcileService;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Compares the materialised copy of one table with its upstream. Blocks until finished: a run is a bounded
 * number of bucket scans. Run it at a quiet moment or repeat it after a delay, because changes in flight
 * look like divergence.
 */
@RestController
@RequestMapping("/api/reconcile")
public class ReconcileController {

    public record ReconcileRequest(String sourceId, String table, Integer buckets) {}

    private final ReconcileService reconciler;

    public ReconcileController(ReconcileService reconciler) {
        this.reconciler = reconciler;
    }

    @PostMapping
    public ReconcileReport run(@RequestBody ReconcileRequest request) throws Exception {
        if (request.sourceId() == null || request.table() == null) {
            throw new IllegalArgumentException("sourceId and table are required");
        }
        return reconciler.reconcile(request.sourceId(), request.table(), request.buckets());
    }
}
