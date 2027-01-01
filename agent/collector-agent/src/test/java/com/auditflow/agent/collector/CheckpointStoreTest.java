package com.auditflow.agent.collector;

import com.auditflow.agent.SourceBinding;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;

class CheckpointStoreTest {

    private static final Instant WHEN = Instant.parse("2026-01-02T03:04:05.123456Z");
    private static final SourceBinding SOURCE = new SourceBinding("one", "orders", "00000000-0000-0000-0000-000000000001");

    @TempDir
    Path dir;

    private CheckpointStore store() {
        return new CheckpointStore(dir.resolve("agent.checkpoint"), SOURCE);
    }

    private Checkpoint saved(long position) {
        return new Checkpoint(position, "mysql-" + position, WHEN, new LogState(true, "TABLE", WHEN, WHEN,
                new Traces(new Traces.Trace(null, false), new Traces.Trace(WHEN, true))), WHEN,
                Map.of(42L, new OpenLogin("mysql-login", WHEN, false, true)));
    }

    @Test
    void aFileFromBeforeOpenLoginsWereKeptIsStillGood() throws Exception {
        store().save(saved(3));
        Path file = dir.resolve("agent.checkpoint");
        String old = Files.readString(file).replaceFirst(",\"openLogins\":\\{.*?\\}\\}", "");
        assertThat(old).doesNotContain("openLogins");
        Files.writeString(file, old);
        assertThat(store().load()).contains(new Checkpoint(3, "mysql-3", WHEN, new LogState(true, "TABLE", WHEN, WHEN,
                new Traces(new Traces.Trace(null, false), new Traces.Trace(WHEN, true))), WHEN, Map.of()));
    }

    @Test
    void savesOnlyTheLastDeliveredPositionIncludingMicroseconds() {
        assertThat(store().load()).isEmpty();
        store().save(saved(1));
        store().save(saved(2));
        assertThat(store().load()).contains(saved(2));
    }

    @Test
    void aCheckpointOfTheLastReleaseKeepsItsPosition() throws Exception {
        Files.writeString(dir.resolve("agent.checkpoint"), """
                {"binding":{"customer":"one","source":"orders","instance":"00000000-0000-0000-0000-000000000001"},
                 "cursor":{"position":3,"lastRow":"mysql-3","since":"2026-01-02T03:04:05.123456Z",
                           "log":{"recording":true,"settings":"TABLE","changedAt":null}}}
                """);
        assertThat(store().load()).hasValueSatisfying(saved -> {
            assertThat(saved.position()).isEqualTo(3);
            assertThat(saved.lastRow()).isEqualTo("mysql-3");
            assertThat(saved.since()).isEqualTo(WHEN);
            assertThat(saved.log().recording()).isTrue();
            assertThat(saved.log().traces()).as("nobody looked for any").isNull();
            assertThat(saved.log().startedAt()).as("not known to have watched restarts").isNull();
        });
    }

    @Test
    void previousClockNeedsExplicitReconciliation() throws Exception {
        Files.writeString(dir.resolve("agent.checkpoint"), """
                {"since":"2026-01-02T03:04:05.123456Z","sinceThreadId":42,"seenAtBoundary":["mysql-a"]}
                """);
        assertThatIllegalStateException().isThrownBy(store()::load);
    }

    @Test
    void partialAndCorruptFilesAreNeverTrusted() throws Exception {
        Path file = dir.resolve("agent.checkpoint");
        Files.writeString(file, "{not json");
        assertThatIllegalStateException().isThrownBy(store()::load);
        Files.writeString(file, "{\"since\":\"2026-01-02T03:04:05Z\",\"seenAtBoundary\":[]}");
        assertThatIllegalStateException().isThrownBy(store()::load);
        Files.writeString(file, "{\"since\":\"2026-01-02T03:04:05Z\",\"position\":9}");
        assertThatIllegalStateException().isThrownBy(store()::load);
    }

    @Test
    void aDamagedOpenLoginIsNeverTrusted() throws Exception {
        store().save(saved(3));
        Path file = dir.resolve("agent.checkpoint");
        String good = Files.readString(file);
        for (String part : new String[] {"\"eventId\":\"mysql-login\",", "\"time\":\"" + WHEN + "\",", "\"unnamed\":false,"}) {
            assertThat(good).contains(part);
            Files.writeString(file, good.replace(part, ""));
            assertThatIllegalStateException().as(part).isThrownBy(store()::load);
        }
    }

    @Test
    void aLeftoverTempFileIsNeverTrustedOrOverwritten() throws Exception {
        Path tmp = dir.resolve("agent.checkpoint.tmp");
        Files.writeString(tmp, "not a checkpoint");
        assertThat(store().load()).isEmpty();
        store().save(saved(7));
        assertThat(store().load()).contains(saved(7));
        assertThat(Files.readString(tmp)).isEqualTo("not a checkpoint");
    }

    @Test
    void aSaveIntoAMissingDirectoryCreatesIt() {
        CheckpointStore nested = new CheckpointStore(dir.resolve("a/b/agent.checkpoint"), SOURCE);
        nested.save(saved(9));
        assertThat(nested.load()).contains(saved(9));
    }

    @Test
    void anUnwritableLocationStopsProgress() {
        CheckpointStore unwritable = new CheckpointStore(dir, SOURCE);
        assertThatIllegalStateException().isThrownBy(() -> unwritable.save(saved(1)));
        assertThatIllegalStateException().isThrownBy(unwritable::load);
    }

    @Test
    void aDisabledCheckpointNeverTouchesDisk() {
        CheckpointStore disabled = new CheckpointStore(null, SOURCE);
        disabled.save(saved(1));
        assertThat(disabled.load()).isEmpty();
        assertThat(dir).isEmptyDirectory();
    }
}
