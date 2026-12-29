package com.auditflow.ingestion.security;

import com.auditflow.ingestion.intake.Source;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;

@ExtendWith(OutputCaptureExtension.class)
class TenantTokensTest {

    private static final String LONG = "0123456789abcdef0123456789abcdef";

    @Test
    void eachTokenBelongsToItsOwnTenant() {
        TenantTokens tokens = TenantTokens.parse("resistance=tok-a, acme = tok-b ,", false);

        assertThat(tokens.resolve("tok-a")).contains(new Source("resistance"));
        assertThat(tokens.resolve("tok-b")).contains(new Source("acme"));
    }

    @Test
    void whileATokenIsReplacedTheOldAndTheNewOneBothWork() {
        TenantTokens tokens = TenantTokens.parse("acme=old,acme=new", false);

        assertThat(tokens.resolve("old")).contains(new Source("acme"));
        assertThat(tokens.resolve("new")).contains(new Source("acme"));
    }

    @Test
    void aTokenThatIsNotOursIsNobodys() {
        TenantTokens tokens = TenantTokens.parse("resistance=tok-a", false);

        assertThat(tokens.resolve(null)).isEmpty();
        for (String guess : new String[]{"", "tok-b", "tok-", "tok-a ", "TOK-A", "resistance", "resistance=tok-a"}) {
            assertThat(tokens.resolve(guess)).as(guess).isEmpty();
        }
    }

    @Test
    void onlyTheFirstEqualsSignSeparatesSoBase64TokensSurvive() {
        assertThat(TenantTokens.parse("acme=YWJjZGVmZw==", false).resolve("YWJjZGVmZw==")).contains(new Source("acme"));
    }

    @Test
    void twoTenantsWithOneTokenDoNotStart() {
        assertThatIllegalStateException().isThrownBy(() -> TenantTokens.parse("acme=s3cret,globex=s3cret", false))
                .withMessageStartingWith("acme and globex have the same token")
                .withMessageNotContaining("s3cret");
    }

    /** The last one has its halves swapped: what stands in the tenant's place is the token. */
    @ParameterizedTest
    @ValueSource(strings = {"s3cret", "=s3cret", " =s3cret", "s3cret=", "../s3cret=x", "s3cret/+/s3cret=acme"})
    void aMalformedEntryDoesNotStartAndIsNotRepeated(String entry) {
        assertThatIllegalStateException().isThrownBy(() -> TenantTokens.parse("acme=tok-a," + entry, true))
                .withMessageStartingWith("entry 2 of audit.ingestion.tokens")
                .withMessageNotContaining("s3cret");
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "  ", ",", " , "})
    void noTokensStartsOnlyWhenThatWasAskedFor(String spec) {
        assertThat(TenantTokens.parse(spec, true).resolve(null)).contains(Source.ANYONE);
        assertThatIllegalStateException().isThrownBy(() -> TenantTokens.parse(spec, false))
                .withMessageContaining("AUDIT_INGESTION_TOKENS")
                .withMessageContaining("tenant=token");
    }

    @Test
    void aTokenShortEnoughToGuessIsWarnedAboutButNotShown(CapturedOutput output) {
        TenantTokens.parse("acme=" + LONG + ",globex=s3cret", false);

        assertThat(output.toString()).contains("The ingestion token of globex has fewer than 32 characters")
                .doesNotContain("token of acme")
                .doesNotContain("s3cret")
                .doesNotContain(LONG);
    }
}
