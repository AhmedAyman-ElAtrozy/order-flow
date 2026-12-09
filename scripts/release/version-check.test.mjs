// node --test scripts/release/version-check.test.mjs
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { checkVersions } from './version-check.mjs';

const OLD = 'docs/release/RELEASE_NOTES.md';
const NEW = 'docs/release/RELEASE_NOTES_v1.0.1.md';
const cfg = { current: '1.0.1', notes: { [OLD]: '1.0.0', [NEW]: '1.0.1' }, mustName: [NEW, 'docs/release/LIMITATIONS.md'] };
const docs = (over = {}) => Object.entries({
  [OLD]: '# OrderFlow v1.0.0\nThe first release.',
  [NEW]: '# OrderFlow v1.0.1\nChanges since v1.0.0.',
  'docs/release/LIMITATIONS.md': '# OrderFlow v1.0.1: known limitations',
  'README.md': 'OrderFlow v1.0.1 is the current release.',
  ...over,
}).map(([path, text]) => ({ path, text }));

test('v1.0.1 current, v1.0.0 still valid in its own notes: passes', () => {
  const r = checkVersions(docs(), cfg);
  assert.equal(r.ok, true, r.problems.join('; '));
  assert.equal(r.mentions, 4);
});

test('a planted old version outside the old notes fails', () => {
  const r = checkVersions(docs({ 'README.md': 'OrderFlow v1.0.0 is the current release.' }), cfg);
  assert.equal(r.ok, false);
  assert.match(r.problems.join(), /README\.md: "OrderFlow v1\.0\.0", expected v1\.0\.1/);
});

test('a planted new version inside the v1.0.0 notes fails (the old notes stay the record)', () => {
  const r = checkVersions(docs({ [OLD]: '# OrderFlow v1.0.1\nrewritten' }), cfg);
  assert.equal(r.ok, false);
  assert.match(r.problems.join(), /RELEASE_NOTES\.md: "OrderFlow v1\.0\.1", expected v1\.0\.0/);
});

test('a planted inconsistent version in the current notes fails', () => {
  const r = checkVersions(docs({ [NEW]: '# OrderFlow v1.0.2\nnot yet' }), cfg);
  assert.equal(r.ok, false);
});

test('a release doc that does not name the current version fails', () => {
  const r = checkVersions(docs({ 'docs/release/LIMITATIONS.md': '# Known limitations' }), cfg);
  assert.equal(r.ok, false);
  assert.match(r.problems.join(), /LIMITATIONS\.md: does not name v1\.0\.1/);
});

test('a missing notes file for the current version fails', () => {
  const r = checkVersions(docs().filter((d) => d.path !== NEW), cfg);
  assert.equal(r.ok, false);
  assert.match(r.problems.join(), /notes file for v1\.0\.1 not found/);
});

test('a notes file above the current version fails', () => {
  const r = checkVersions(docs(), { ...cfg, notes: { ...cfg.notes, [NEW]: '1.0.2' } });
  assert.equal(r.ok, false);
});
