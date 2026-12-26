package com.auditflow.gateway.security;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.runner.WebApplicationContextRunner;

import static org.assertj.core.api.Assertions.assertThat;

/** Which of the two modes may run where; what each of them does is in the tests next to this one. */
class SecurityConfigTest {

    private final WebApplicationContextRunner gateway =
            new WebApplicationContextRunner().withUserConfiguration(SecurityConfig.class);

    @Test
    void missingOrInvalidConfigurationNeverOpensAccess() {
        gateway.run(context -> assertThat(context).hasFailed());
        for (String mode : new String[]{"false", "flase", "yes", "0", ""}) {
            gateway.withPropertyValues("audit.auth.enabled=" + mode).run(context -> assertThat(context).hasFailed());
        }
        for (String profiles : new String[]{"aws", "locla", "dev", "local,aws", "guest,aws", "guest,local", "guest,unknown"}) {
            gateway.withPropertyValues("spring.profiles.active=" + profiles, "audit.auth.enabled=false")
                    .run(context -> assertThat(context).hasFailed());
        }
        gateway.withPropertyValues("spring.profiles.default=local", "audit.auth.enabled=false")
                .run(context -> assertThat(context).hasFailed());
    }

    @Test
    void openModeStartsOnADevelopersMachine() {
        for (String profile : new String[]{"local", "guest"}) {
            gateway.withPropertyValues("spring.profiles.active=" + profile, "audit.auth.enabled=false")
                    .run(context -> assertThat(context).hasNotFailed());
        }
    }
}
