#!/usr/bin/env node
// v1.0.1 (ADR-054): the Maven of the wrapper and the Maven of the pinned image must be the same.
//
//   node scripts/release/maven-consistency.mjs                     # offline check (release-check R6)
//   node scripts/release/maven-consistency.mjs --resolve-digest    # also: the tag resolves to the pinned digest (CI)
//
// The wrapper's version comes from distributionUrl in services/inventory/.mvn/wrapper/maven-wrapper.properties.
// The image's version comes from the readable tag in the comment right above `FROM maven@sha256:...`
// in services/inventory/Dockerfile (the image is pinned by digest; the tag is in the comment).
// With --resolve-digest, `docker buildx imagetools inspect maven:<tag>` must return the pinned
// digest, so the comment cannot claim one Maven while the digest is another image (#62).
import { execFileSync } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

export const WRAPPER_PATH = 'services/inventory/.mvn/wrapper/maven-wrapper.properties';
export const DOCKERFILE_PATH = 'services/inventory/Dockerfile';

/** Maven version in the wrapper's distributionUrl, or null. */
export function wrapperMavenVersion(propertiesText) {
  const m = /^\s*distributionUrl\s*=.*\/apache-maven\/(\d+\.\d+\.\d+)\/apache-maven-\1-bin\.(zip|tar\.gz)\s*$/m.exec(propertiesText);
  return m ? m[1] : null;
}

/** The pinned Maven image: { digest, tag, version } from the FROM line and the comment block above it. */
export function pinnedMavenImage(dockerfileText) {
  const lines = dockerfileText.replace(/\r\n/g, '\n').split('\n');
  const i = lines.findIndex((l) => /^FROM\s+maven@sha256:[0-9a-f]{64}(\s|$)/.test(l));
  if (i < 0) return null;
  const digest = /maven@(sha256:[0-9a-f]{64})/.exec(lines[i])[1];
  let tag = null;
  for (let j = i - 1; j >= 0 && /^#/.test(lines[j]); j--) {
    const m = /\bmaven:((\d+\.\d+\.\d+)-[A-Za-z0-9._-]+)/.exec(lines[j]);
    if (m) tag = m[1];
  }
  const version = tag ? /^(\d+\.\d+\.\d+)/.exec(tag)[1] : null;
  return { digest, tag, version };
}

/** { ok, problems, wrapper, image } for the two file texts. */
export function checkMavenConsistency(propertiesText, dockerfileText) {
  const problems = [];
  const wrapper = wrapperMavenVersion(propertiesText);
  const image = pinnedMavenImage(dockerfileText);
  if (!wrapper) problems.push(`no Maven version in ${WRAPPER_PATH} (distributionUrl)`);
  if (!image) problems.push(`no FROM maven@sha256:<digest> line in ${DOCKERFILE_PATH}`);
  else if (!image.tag) problems.push(`no readable maven:<version>-... tag in the comment above the FROM maven line of ${DOCKERFILE_PATH}`);
  if (wrapper && image && image.version && wrapper !== image.version) {
    problems.push(`wrapper Maven ${wrapper} != image Maven ${image.version} (maven:${image.tag}); bump both together (ADR-054)`);
  }
  return { ok: problems.length === 0, problems, wrapper, image };
}

const isMain = process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url);
if (isMain) {
  const ROOT = resolve(dirname(fileURLToPath(import.meta.url)), '..', '..');
  const r = checkMavenConsistency(readFileSync(join(ROOT, WRAPPER_PATH), 'utf8'), readFileSync(join(ROOT, DOCKERFILE_PATH), 'utf8'));
  if (r.ok && process.argv.includes('--resolve-digest')) {
    const out = execFileSync('docker', ['buildx', 'imagetools', 'inspect', `maven:${r.image.tag}`], { encoding: 'utf8' });
    const resolved = /^Digest:\s+(sha256:[0-9a-f]{64})/m.exec(out);
    if (!resolved) r.problems.push(`could not read the digest of maven:${r.image.tag}`);
    else if (resolved[1] !== r.image.digest) r.problems.push(`maven:${r.image.tag} resolves to ${resolved[1].slice(0, 19)}..., the Dockerfile pins ${r.image.digest.slice(0, 19)}... (a different image)`);
    else console.log(`maven:${r.image.tag} resolves to the pinned digest ${r.image.digest.slice(0, 19)}...`);
    r.ok = r.problems.length === 0;
  }
  console.log(r.ok
    ? `maven-consistency: PASS (wrapper ${r.wrapper} = image maven:${r.image.tag})`
    : `maven-consistency: FAIL: ${r.problems.join('; ')}`);
  process.exit(r.ok ? 0 : 1);
}
