// node --test scripts/release/pinned-links.test.mjs
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { resolve, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';
import { checkPinnedLinks, REPO_URL } from './pinned-links.mjs';

const ROOT = resolve(dirname(fileURLToPath(import.meta.url)), '..', '..');
const md = (...links) => links.map((l, i) => `[l${i}](${l})`).join('\n');

test('pinned links to existing files and folders pass', () => {
  const r = checkPinnedLinks(md(
    `${REPO_URL}/blob/v1.0.0/docs/runbook.md#8-recovery-limits`,
    `${REPO_URL}/blob/v1.0.0/README.md`,
    `${REPO_URL}/tree/v1.0.0/docs/release/raw/faults/`,
    'https://example.org/elsewhere',
  ), ROOT);
  assert.deepEqual(r.problems, []);
  assert.equal(r.pinned, 3);
});

test('a planted wrong path fails', () => {
  const r = checkPinnedLinks(md(`${REPO_URL}/blob/v1.0.0/docs/release/no-such-file.md`), ROOT);
  assert.equal(r.problems.length, 1);
  assert.match(r.problems[0], /does not exist in the repository/);
});

test('relative, unpinned and wrong-kind links fail', () => {
  const r = checkPinnedLinks(md(
    'regression-report.md',
    `${REPO_URL}/blob/main/docs/runbook.md`,
    `${REPO_URL}/blob/v1.0.0/docs/release/raw/faults`,
    `${REPO_URL}/tree/v1.0.0/docs/runbook.md`,
  ), ROOT);
  assert.equal(r.problems.length, 4);
  assert.match(r.problems[0], /relative link/);
  assert.match(r.problems[1], /not pinned/);
  assert.match(r.problems[2], /blob link to a folder/);
  assert.match(r.problems[3], /tree link to a file/);
});
