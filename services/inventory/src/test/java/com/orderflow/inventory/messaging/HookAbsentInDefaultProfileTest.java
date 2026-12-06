package com.orderflow.inventory.messaging;

import static org.assertj.core.api.Assertions.assertThat;

import com.orderflow.inventory.messaging.in.AfterCommitHook;
import com.orderflow.inventory.messaging.in.FailAfterCommitHook;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import org.springframework.core.env.Environment;

/**
 * Even with the property switched ON, the after-commit hook does not exist outside the test
 * profile: production can never be told to crash itself.
 */
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.NONE,
        properties = {"inventory.test.fail-after-commit=true", "inventory.test.fail-between-send-and-mark=true",
            "inventory.test.fail-event-ids=00000000-0000-4000-8000-000000000001"})
class HookAbsentInDefaultProfileTest {

    @Autowired ApplicationContext context;
    @Autowired Environment env;

    @Test
    void noAfterCommitHookBeanInTheDefaultProfile() {
        assertThat(env.getActiveProfiles()).isEmpty();
        assertThat(env.getProperty("inventory.test.fail-after-commit")).isEqualTo("true");
        assertThat(context.getBeanNamesForType(FailAfterCommitHook.class)).isEmpty();
        assertThat(context.getBeanNamesForType(AfterCommitHook.class)).isEmpty();
    }

    @Test
    void noRelayFailBetweenSendAndMarkHookInTheDefaultProfile() {
        assertThat(env.getProperty("inventory.test.fail-between-send-and-mark")).isEqualTo("true");
        assertThat(context.getBeanNamesForType(com.orderflow.inventory.messaging.out.FailBetweenSendAndMarkHook.class)).isEmpty();
        assertThat(context.getBeanNamesForType(com.orderflow.inventory.messaging.out.AfterSendHook.class)).isEmpty();
    }

    /** Task 28: the permanent-failure hook cannot be switched on in production either. */
    @Test
    void noFailEventHookInTheDefaultProfile() {
        assertThat(env.getProperty("inventory.test.fail-event-ids")).isNotBlank();
        assertThat(context.getBeanNamesForType(com.orderflow.inventory.messaging.in.FailEventHook.class)).isEmpty();
    }
}
