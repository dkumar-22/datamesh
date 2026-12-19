package io.datamesh.api;

import io.datamesh.connector.SourceDefinition;
import io.datamesh.connector.SourceService;
import io.datamesh.connector.SourceView;
import java.net.URI;
import java.util.List;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Control-plane API for CDC sources.
 *
 * <p>Registration is idempotent (PUT-style semantics behind a POST): submitting the same definition
 * again updates the connector in place.
 */
@RestController
@RequestMapping("/api/sources")
public class SourceController {

    private final SourceService sources;

    public SourceController(SourceService sources) {
        this.sources = sources;
    }

    @PostMapping
    public ResponseEntity<SourceView> register(@RequestBody SourceDefinition definition) {
        SourceView view = sources.register(definition);
        return ResponseEntity.created(URI.create("/api/sources/" + definition.id())).body(view);
    }

    @GetMapping
    public List<SourceView> list() {
        return sources.list();
    }

    @GetMapping("/{id}")
    public SourceView get(@PathVariable String id) {
        return sources.get(SourceDefinition.requireValidId(id));
    }

    @PostMapping("/{id}/restart")
    public ResponseEntity<Void> restart(@PathVariable String id) {
        sources.restart(SourceDefinition.requireValidId(id));
        return ResponseEntity.accepted().build();
    }

    @PostMapping("/{id}/pause")
    public ResponseEntity<Void> pause(@PathVariable String id) {
        sources.pause(SourceDefinition.requireValidId(id));
        return ResponseEntity.accepted().build();
    }

    @PostMapping("/{id}/resume")
    public ResponseEntity<Void> resume(@PathVariable String id) {
        sources.resume(SourceDefinition.requireValidId(id));
        return ResponseEntity.accepted().build();
    }

    @DeleteMapping("/{id}")
    public ResponseEntity<Void> delete(@PathVariable String id) {
        sources.delete(SourceDefinition.requireValidId(id));
        return ResponseEntity.noContent().build();
    }
}
