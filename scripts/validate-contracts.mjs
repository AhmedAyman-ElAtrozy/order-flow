#!/usr/bin/env node
// Validates contracts/samples against contracts/schemas (JSON Schema 2020-12).
//
//   samples/valid/*.json    must PASS their event schema, or be SKIPPED
//                           (valid envelope, unknown type or version).
//   samples/invalid/*.json  must be REJECTED (not JSON, bad envelope, or
//                           bad event). A SKIP here is a failure.
//
// The check mirrors what a consumer does: envelope first, then pick the
// schema by (type, version). Unknown (type, version) = skip, never an error.
// Every event schema must have at least one valid sample.
//
// Exit code: 0 when all expectations hold, 1 otherwise.
// Usage: node scripts/validate-contracts.mjs   (run `npm ci` in scripts/ first)
//        node scripts/validate-contracts.mjs --event <file.json> ...   (produced events)

import { readFileSync, readdirSync } from 'node:fs';
import { join, dirname, basename } from 'node:path';
import { fileURLToPath } from 'node:url';
import Ajv2020 from 'ajv/dist/2020.js';
import addFormats from 'ajv-formats';

const root = join(dirname(fileURLToPath(import.meta.url)), '..');
const schemasDir = join(root, 'contracts', 'schemas');
const samplesDir = join(root, 'contracts', 'samples');

const jsonFiles = (dir) =>
  readdirSync(dir).filter((f) => f.endsWith('.json')).sort().map((f) => join(dir, f));
const readJson = (file) => JSON.parse(readFileSync(file, 'utf8'));

// strict: unknown keywords or bad schemas are compile errors, not silent passes.
const ajv = new Ajv2020({ allErrors: true, strict: true });
addFormats(ajv); // without this, "format": "uuid" / "date-time" is not checked at all

const common = readJson(join(schemasDir, 'common.schema.json'));
const envelope = readJson(join(schemasDir, 'envelope.schema.json'));
ajv.addSchema(common);
ajv.addSchema(envelope);

const eventSchemas = jsonFiles(join(schemasDir, 'events')).map(readJson);
for (const s of eventSchemas) ajv.addSchema(s);

const validateEnvelope = ajv.getSchema(envelope.$id);

// (type, version) -> validator, read from each schema's const values.
const byTypeVersion = new Map();
for (const s of eventSchemas) {
  const type = s.properties?.type?.const;
  const version = s.properties?.version?.const;
  if (typeof type !== 'string' || !Number.isInteger(version)) {
    console.error(`SCHEMA ERROR ${s.$id}: properties.type.const and properties.version.const are required`);
    process.exit(1);
  }
  const key = `${type}@${version}`;
  if (byTypeVersion.has(key)) {
    console.error(`SCHEMA ERROR duplicate schema for ${type} v${version}`);
    process.exit(1);
  }
  byTypeVersion.set(key, { type, version, validate: ajv.getSchema(s.$id) });
}

function formatErrors(errors, max = 3) {
  const lines = errors.slice(0, max).map((e) => {
    const where = e.instancePath || '/';
    const extra =
      e.params?.unevaluatedProperty ?? e.params?.additionalProperty ?? e.params?.allowedValue ?? e.params?.allowedValues;
    return `${where} ${e.message}${extra !== undefined ? ` (${JSON.stringify(extra)})` : ''}`;
  });
  if (errors.length > max) lines.push(`... ${errors.length - max} more`);
  return lines.join('; ');
}

// Returns { outcome: 'PASS' | 'SKIP' | 'REJECT', label, detail }.
function check(file) {
  let event;
  try {
    event = readJson(file);
  } catch (err) {
    return { outcome: 'REJECT', label: 'not JSON', detail: err.message.split('\n')[0] };
  }
  if (!validateEnvelope(event)) {
    return { outcome: 'REJECT', label: 'envelope', detail: formatErrors(validateEnvelope.errors) };
  }
  const label = `${event.type} v${event.version}`;
  const entry = byTypeVersion.get(`${event.type}@${event.version}`);
  if (!entry) {
    return { outcome: 'SKIP', label, detail: 'unknown (type, version): consumer commits offset, writes nothing' };
  }
  entry.seen = true;
  if (!entry.validate(event)) {
    return { outcome: 'REJECT', label, detail: formatErrors(entry.validate.errors) };
  }
  return { outcome: 'PASS', label, detail: '' };
}

// --event mode: validate events a service actually produced (Task 06 test
// and scripts/demo-outbox.ps1). Each file must PASS a known event schema; an
// unknown type is a FAIL here, because a producer must only emit known events.
//   node scripts/validate-contracts.mjs --event produced.json [more.json ...]
//   node scripts/validate-contracts.mjs --event-list paths.txt
// --event-list reads the paths (one per line) from a file: the same check, in
// one process, for thousands of events whose paths do not fit on one command
// line (scripts/lib/invariants.ps1, I3).
const eventFlag = process.argv.indexOf('--event');
const listFlag = process.argv.indexOf('--event-list');
if (eventFlag > 0 || listFlag > 0) {
  let files;
  if (listFlag > 0) {
    const listFile = process.argv[listFlag + 1];
    if (!listFile) {
      console.error('usage: node scripts/validate-contracts.mjs --event-list <paths.txt>');
      process.exit(1);
    }
    files = readFileSync(listFile, 'utf8').replace(/^﻿/, '').split(/\r?\n/).map((l) => l.trim()).filter(Boolean);
  } else {
    files = process.argv.slice(eventFlag + 1);
  }
  if (files.length === 0) {
    console.error('usage: node scripts/validate-contracts.mjs --event <file.json> ... | --event-list <paths.txt>');
    process.exit(1);
  }
  let bad = 0;
  for (const file of files) {
    const r = check(file);
    const ok = r.outcome === 'PASS';
    if (!ok) bad++;
    console.log(`  ${ok ? 'PASS' : `FAIL(${r.outcome})`}  ${basename(file)}  ${r.label}${r.detail ? `: ${r.detail}` : ''}`);
  }
  process.exit(bad === 0 ? 0 : 1);
}

const pad = (s, n) => (s.length >= n ? s : s + ' '.repeat(n - s.length));
let failures = 0;
const counts = { pass: 0, skip: 0, rejected: 0 };

console.log(`Schemas: envelope + ${eventSchemas.length} event schemas (${[...byTypeVersion.values()].map((e) => `${e.type} v${e.version}`).join(', ')})`);

console.log('\nValid samples (expect PASS, or SKIP for unknown type/version):');
const validFiles = jsonFiles(join(samplesDir, 'valid'));
for (const file of validFiles) {
  const r = check(file);
  const ok = r.outcome === 'PASS' || r.outcome === 'SKIP';
  if (!ok) failures++;
  if (r.outcome === 'PASS') counts.pass++;
  if (r.outcome === 'SKIP') counts.skip++;
  const tag = ok ? r.outcome : 'FAIL';
  console.log(`  ${pad(tag, 9)} ${pad(basename(file), 46)} ${r.label}${r.detail ? `: ${r.detail}` : ''}`);
}

// Coverage is measured on valid samples only: an event type with only
// invalid samples proves nothing about what a correct event looks like.
const uncovered = [...byTypeVersion.values()].filter((e) => !e.seen);

console.log('\nInvalid samples (expect REJECTED):');
const invalidFiles = jsonFiles(join(samplesDir, 'invalid'));
for (const file of invalidFiles) {
  const r = check(file);
  const ok = r.outcome === 'REJECT';
  if (ok) counts.rejected++;
  else failures++;
  const tag = ok ? 'REJECTED' : `FAIL(${r.outcome})`;
  console.log(`  ${pad(tag, 9)} ${pad(basename(file), 46)} ${r.label}${r.detail ? `: ${r.detail}` : ''}`);
}

console.log('\nCoverage (every event schema has a passing valid sample):');
if (uncovered.length === 0) {
  console.log('  OK');
} else {
  failures += uncovered.length;
  for (const e of uncovered) console.log(`  FAIL      no valid sample for ${e.type} v${e.version}`);
}
if (validFiles.length === 0 || invalidFiles.length === 0) {
  failures++;
  console.log('  FAIL      samples/valid and samples/invalid must both be non-empty');
}

console.log(
  `\nResult: ${counts.pass} passed, ${counts.skip} skipped, ${counts.rejected}/${invalidFiles.length} invalid rejected, ${failures} failure(s)`
);
process.exit(failures === 0 ? 0 : 1);
