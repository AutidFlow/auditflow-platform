package com.auditflow.common.web;

import org.apache.catalina.connector.Connector;
import org.apache.catalina.connector.CoyoteAdapter;
import org.apache.catalina.connector.Request;
import org.apache.catalina.connector.Response;
import org.apache.catalina.valves.ValveBase;
import org.apache.coyote.InputBuffer;
import org.apache.tomcat.util.net.ApplicationBufferHandler;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;

class RequestThreadsTest {

    /** Tomcat then refuses the request itself and does not read its path. A failure here would turn the 503 into a 500. */
    @Test
    void aRequestThatArrivesWhileTheServerStopsKeepsItsAnswer() throws Exception {
        var received = new org.apache.coyote.Request();
        var answer = new org.apache.coyote.Response();
        received.setResponse(answer);
        received.setInputBuffer(new InputBuffer() {
            @Override
            public int doRead(ApplicationBufferHandler handler) {
                return -1;
            }

            @Override
            public int available() {
                return 0;
            }
        });
        answer.setStatus(503);
        var request = new Request(new Connector(), received);
        var response = new Response(answer);
        request.setResponse(response);
        response.setRequest(request);
        received.setNote(CoyoteAdapter.ADAPTER_NOTES, request);
        assertThat(request.getDecodedRequestURI()).isNull();
        var passedOn = new AtomicBoolean();
        var threads = new RequestThreads(200, 100, 20, Duration.ofSeconds(20));
        threads.setNext(new ValveBase(true) {
            @Override
            public void invoke(Request same, Response its) {
                passedOn.set(true);
            }
        });

        threads.invoke(request, response);

        assertThat(passedOn).isTrue();
        assertThat(response.getStatus()).isEqualTo(503);
    }
}
