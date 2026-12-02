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
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE, properties = "inventory.test.fail-after-commit=true")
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
}
