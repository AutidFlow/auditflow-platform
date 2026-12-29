package com.auditflow.ingestion.api;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/** What the endpoints do is in {@code IngestionApiTest}, over HTTP. This is what no HTTP request can show. */
class EventIngestionControllerTest {

    /** Whoever finds a way around the token filter must have found nothing, and not the open mode. */
    @ParameterizedTest
    @ValueSource(strings = {"/api/v1/events", "/api/v1/events/batch"})
    void aRequestTheTokenFilterDidNotSeeIsRefused(String path) throws Exception {
        MockMvcBuilders.standaloneSetup(new EventIngestionController(null, null, null)).build()
                .perform(post(path).contentType(MediaType.APPLICATION_JSON).content("{}"))
                .andExpect(status().isBadRequest());
    }
}
