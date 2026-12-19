package io.datamesh.replay;

import java.util.List;
import java.util.Map;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Operator endpoint. Production note: this must sit behind authentication and authorisation (it can
 * make a consumer group reprocess days of data); the Milestone 1 demo has no security layer.
 */
@RestController
@RequestMapping("/api/admin/replay")
public class ReplayController {

    public record ReplayRequest(String group, List<String> topics, ReplayService.Mode mode, Long timestampMs) {}

    private final ReplayService replay;

    public ReplayController(ReplayService replay) {
        this.replay = replay;
    }

    @PostMapping
    public Map<String, Long> rewind(@RequestBody ReplayRequest request) {
        if (request.group() == null || request.group().isBlank()) {
            throw new IllegalArgumentException("group is required");
        }
        if (request.mode() == null) {
            throw new IllegalArgumentException("mode is required (EARLIEST or TIMESTAMP)");
        }
        return replay.rewind(request.group(), request.topics(), request.mode(), request.timestampMs());
    }
}
