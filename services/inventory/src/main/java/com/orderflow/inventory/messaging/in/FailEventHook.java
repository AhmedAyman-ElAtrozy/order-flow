package com.orderflow.inventory.messaging.in;

import java.util.Arrays;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

/**
 * TEST PROFILE ONLY (Task 28): records whose eventId is listed in
 * {@code inventory.test.fail-event-ids} fail PERMANENTLY before the handler runs, so the bounded
 * retries and the DLQ can be tested with a valid envelope. The bean does not exist in the default
 * profile ({@code HookAbsentInDefaultProfileTest}).
 */
@Component
@Profile("test")
@ConditionalOnProperty(name = "inventory.test.fail-event-ids")
public class FailEventHook {

    private final Set<String> ids;

    public FailEventHook(@Value("${inventory.test.fail-event-ids}") String ids) {
        this.ids = Arrays.stream(ids.split(",")).map(String::trim).filter(s -> !s.isEmpty())
                .collect(Collectors.toCollection(ConcurrentHashMap::newKeySet));
    }

    /** "The cause is removed": this eventId no longer fails (replay tests). */
    public void heal(String eventId) {
        ids.remove(eventId);
    }

    public void check(String eventId) {
        if (ids.contains(eventId)) {
            throw new IllegalStateException("TEST HOOK: permanent failure for eventId " + eventId);
        }
    }
}
