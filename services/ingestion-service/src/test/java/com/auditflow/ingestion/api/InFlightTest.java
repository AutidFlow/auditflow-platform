package com.auditflow.ingestion.api;

import com.auditflow.ingestion.api.InFlight.Slot;
import com.auditflow.ingestion.intake.RefusedException;
import com.auditflow.ingestion.intake.RefusedException.Reason;
import com.auditflow.ingestion.intake.Source;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

class InFlightTest {

    private static final Source ACME = new Source("acme");
    private static final Source GLOBEX = new Source("globex");

    @Test
    void oneSourceNeverGetsEverythingSoTheOthersAreStillServed() {
        InFlight inFlight = inFlight(8);
        List<Slot> slots = fill(inFlight, ACME);

        assertThat(slots).hasSize(6);
        slots.addAll(fill(inFlight, GLOBEX));
        assertThat(slots).hasSize(8);
    }

    @Test
    void whatARequestHeldIsFreeAgainWhenItIsAnswered() throws IOException {
        InFlight inFlight = inFlight(8);
        for (int i = 0; i < 100; i++) {
            try (Slot slot = inFlight.enter(ACME)) {
                byte[] sent = new byte[5 * InFlight.PERMIT_BYTES + 1];
                assertThat(slot.read(new ByteArrayInputStream(sent), sent.length).readAllBytes()).isEqualTo(sent);
            }
            // and when it was refused half way
            try (Slot slot = inFlight.enter(ACME)) {
                assertRefused(Reason.NOT_STORED, () -> slot.read(endless(), Integer.MAX_VALUE));
            }
        }

        assertThat(fill(inFlight, ACME)).hasSize(6);
        assertThat(fill(inFlight, GLOBEX)).hasSize(2);
    }

    /** Otherwise 150 batches of 4 MB would fit where 150 single events do. */
    @Test
    void aLargeBodyTakesTheRoomOfManySmallOnes() {
        InFlight inFlight = inFlight(8);
        Slot large = inFlight.enter(ACME);
        large.read(new ByteArrayInputStream(new byte[4 * InFlight.PERMIT_BYTES]), Integer.MAX_VALUE);

        assertThat(fill(inFlight, ACME)).hasSize(2);
    }

    @Test
    void aBodyIsReadNoFurtherThanItMayBeLong() throws IOException {
        Slot slot = inFlight(100).enter(ACME);
        InputStream body = new ByteArrayInputStream(new byte[1024 * 1024]);

        assertRefused(Reason.TOO_LARGE, () -> slot.read(body, 128 * 1024));
        assertThat(body.available()).isEqualTo(1024 * 1024 - 3 * InFlight.PERMIT_BYTES);
        assertThat(slot.read(new ByteArrayInputStream(new byte[128 * 1024]), 128 * 1024).readAllBytes()).hasSize(128 * 1024);
    }

    @Test
    void aSenderThatIsCutOffIsNotAnErrorOfOurs() {
        InputStream cutOff = new InputStream() {
            @Override
            public int read() throws IOException {
                throw new IOException("connection reset by 10.0.0.7");
            }
        };

        assertRefused(Reason.MALFORMED, () -> inFlight(8).enter(ACME).read(cutOff, 1024));
    }

    @Test
    void aBoundThatLeavesNoThreadForTheProbesIsRefusedAtStartup() {
        assertThatIllegalArgumentException().isThrownBy(() -> inFlight(200))
                .withMessageContaining("server.tomcat.threads.max");
        assertThatIllegalArgumentException().isThrownBy(() -> inFlight(0));
    }

    /** One byte at a time is progress to Tomcat, for days. */
    @Test
    void aBodyThatTricklesInHasToEndToo() {
        InFlight inFlight = new InFlight(8, 200, Duration.ofMillis(50));
        assertRefused(Reason.NOT_STORED, () -> inFlight.enter(ACME).read(new InputStream() {
            @Override
            public int read() {
                return ' ';
            }

            @Override
            public int read(byte[] into, int from, int length) throws IOException {
                try {
                    Thread.sleep(5);
                } catch (InterruptedException e) {
                    throw new IOException(e);
                }
                return super.read(into, from, 1);
            }
        }, 1024));
    }

    private static InFlight inFlight(int max) {
        return new InFlight(max, 200, Duration.ofSeconds(20));
    }

    private static List<Slot> fill(InFlight inFlight, Source source) {
        List<Slot> slots = new ArrayList<>();
        assertRefused(Reason.NOT_STORED, () -> {
            while (true) {
                slots.add(inFlight.enter(source));
            }
        });
        return slots;
    }

    private static void assertRefused(Reason reason, Runnable request) {
        assertThatExceptionOfType(RefusedException.class).isThrownBy(request::run)
                .satisfies(e -> assertThat(e.reason()).isEqualTo(reason));
    }

    private static InputStream endless() {
        return new InputStream() {
            @Override
            public int read() {
                return ' ';
            }
        };
    }
}
