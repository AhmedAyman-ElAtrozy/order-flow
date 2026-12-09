// node --test scripts/release/maven-consistency.test.mjs
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { checkMavenConsistency, DOCKERFILE_PATH, WRAPPER_PATH } from './maven-consistency.mjs';

const ROOT = resolve(dirname(fileURLToPath(import.meta.url)), '..', '..');
const DIGEST = 'sha256:' + '99e61abc'.padEnd(64, '0');
const props = (v) => `wrapperVersion=3.3.4\ndistributionType=only-script\ndistributionUrl=https://repo.maven.apache.org/maven2/org/apache/maven/apache-maven/${v}/apache-maven-${v}-bin.zip\n`;
const dockerfile = (tag) => `# syntax=docker/dockerfile:1\n\n# ${tag ? `maven:${tag}` : 'a Maven image'} (Ubuntu noble).\nFROM maven@${DIGEST} AS build\nWORKDIR /src\n`;

test('the repository itself is consistent', () => {
  const r = checkMavenConsistency(readFileSync(join(ROOT, WRAPPER_PATH), 'utf8'), readFileSync(join(ROOT, DOCKERFILE_PATH), 'utf8'));
  assert.equal(r.ok, true, r.problems.join('; '));
  assert.equal(r.wrapper, r.image.version);
});

test('same Maven in the wrapper and the image tag passes', () => {
  const r = checkMavenConsistency(props('3.9.16'), dockerfile('3.9.16-eclipse-temurin-21'));
  assert.equal(r.ok, true);
  assert.equal(r.image.digest, DIGEST);
});

test('a planted mismatch fails: wrapper bumped alone (as Dependabot #41 did)', () => {
  const r = checkMavenConsistency(props('3.10.2'), dockerfile('3.9.16-eclipse-temurin-21'));
  assert.equal(r.ok, false);
  assert.match(r.problems.join(), /wrapper Maven 3\.10\.2 != image Maven 3\.9\.16/);
});

test('a planted mismatch fails: image tag moved alone', () => {
  const r = checkMavenConsistency(props('3.9.16'), dockerfile('3.9.17-eclipse-temurin-21'));
  assert.equal(r.ok, false);
});

test('an image without a readable tag in its comment fails', () => {
  const r = checkMavenConsistency(props('3.9.16'), dockerfile(null));
  assert.equal(r.ok, false);
  assert.match(r.problems.join(), /no readable maven:<version>/);
});

test('a wrapper without a Maven distributionUrl fails', () => {
  const r = checkMavenConsistency('wrapperVersion=3.3.4\n', dockerfile('3.9.16-eclipse-temurin-21'));
  assert.equal(r.ok, false);
});
