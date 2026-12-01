package com.orderflow.inventory;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Validates produced envelopes against contracts/schemas by running the SAME validator as
 * {@code .\scripts\dev.ps1 contracts} ({@code node scripts/validate-contracts.mjs --event}),
 * exactly like the Orchestrator's contracttest (ADR-020, ADR-028). One validator for every
 * language means one interpretation of the schemas.
 *
 * <p>Needs node and scripts/node_modules (dev.ps1 test-inventory installs them). If they are
 * missing the test FAILS: a contract check that silently skips proves nothing.
 */
public final class ContractValidator {

    private ContractValidator() {}

    public static Path repoRoot() {
        // Surefire runs with the module directory (services/inventory) as the working directory.
        return Path.of("").toAbsolutePath().getParent().getParent();
    }

    /** Fails unless every payload PASSES its event schema. Returns the validator output. */
    public static String validate(List<String> payloads) throws IOException, InterruptedException {
        Path root = repoRoot();
        Path script = root.resolve("scripts").resolve("validate-contracts.mjs");
        assertThat(root.resolve("scripts").resolve("node_modules").resolve("ajv"))
                .as("scripts/node_modules missing: run .\\scripts\\dev.ps1 test-inventory (it runs npm ci in scripts/)")
                .exists();
        assertThat(payloads).isNotEmpty();

        Path dir = Files.createTempDirectory("inventory-events");
        List<String> cmd = new ArrayList<>(List.of("node", script.toString(), "--event"));
        for (int i = 0; i < payloads.size(); i++) {
            Path f = dir.resolve("event-" + i + ".json");
            Files.writeString(f, payloads.get(i), StandardCharsets.UTF_8);
            cmd.add(f.toString());
        }
        Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
        String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertThat(p.waitFor(60, TimeUnit.SECONDS)).as("validator finished").isTrue();
        assertThat(p.exitValue()).as("produced events do not match contracts/:%n%s", out).isZero();
        return out;
    }
}
