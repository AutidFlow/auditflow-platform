package com.auditflow.ingestion.api;

import com.auditflow.ingestion.intake.Source;
import com.auditflow.ingestion.security.IngestTokenFilter;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestAttribute;
import org.springframework.web.bind.annotation.RestController;

/** Collector preflight. The filter verifies all three binding assertions before any log is read. */
@RestController
class EnrollmentController {

    @GetMapping("/api/v1/source/verify")
    ResponseEntity<Void> verify(@RequestAttribute(IngestTokenFilter.SOURCE_ATTRIBUTE) Source source) {
        return source.mysqlInstance() == null ? ResponseEntity.status(403).build()
                : ResponseEntity.noContent().header("Cache-Control", "no-store").build();
    }
}
