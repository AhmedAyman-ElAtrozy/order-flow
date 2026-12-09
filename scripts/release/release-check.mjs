#!/usr/bin/env node
// Task 36: is the release tag-ready? Exit 1 on any failure.
//
//   node scripts/release/release-check.mjs
//
// R1 version (v1.0.1: several releases): every "OrderFlow v<x.y.z>" in README.md and docs/**/*.md
//    (raw output excluded) is the CURRENT version, except inside a release's own notes file, where
//    it is that release's version (RELEASE_NOTES.md stays the record of v1.0.0). The current notes,
//    LIMITATIONS.md and scorecard.md name the current version (scripts/release/version-check.mjs).
// R2 defects: no Critical or Major row of docs/release/defects.md is open (status must be Fixed,
//    Closed or Not a defect), and the totals table counts 0 Critical.
// R3 scorecard: every row has a valid rating (Met / Partially met / Not met), at least one
//    evidence path, every evidence path exists, and a "what is missing" sentence.
// R4 the release files exist.
// R5 every link in every release's notes is absolute, pinned to THAT release's tag, and its path exists.
// R6 (v1.0.1, ADR-054) the Maven wrapper and the pinned Maven image use the same Maven version
//    (scripts/release/maven-consistency.mjs; CI also checks the tag resolves to the pinned digest).
import { existsSync, readFileSync, readdirSync, statSync } from 'node:fs';
import { join, resolve, dirname, relative } from 'node:path';
import { fileURLToPath } from 'node:url';
import { checkPinnedLinks } from './pinned-links.mjs';
import { checkVersions } from './version-check.mjs';
import { checkMavenConsistency, DOCKERFILE_PATH, WRAPPER_PATH } from './maven-consistency.mjs';

const ROOT = resolve(dirname(fileURLToPath(import.meta.url)), '..', '..');
const VERSION = '1.0.1';
// Every release's notes file and its version. A new release adds a line; an old line never changes.
const NOTES = { 'docs/release/RELEASE_NOTES.md': '1.0.0', 'docs/release/RELEASE_NOTES_v1.0.1.md': '1.0.1' };
const CURRENT_NOTES = Object.keys(NOTES).find((f) => NOTES[f] === VERSION);
const read = (p) => readFileSync(join(ROOT, p), 'utf8').replace(/\r\n/g, '\n');
let fails = 0;
const result = (id, title, ok, detail) => {
  if (!ok) fails++;
  console.log(`${ok ? 'PASS' : 'FAIL'} ${id} ${title}: ${detail}`);
};

// R4 first: the others read these files.
const required = ['README.md', 'LICENSE', ...Object.keys(NOTES), 'docs/release/LIMITATIONS.md', 'docs/release/scorecard.md',
  'docs/release/defects.md', 'docs/release/regression-report.md', 'docs/release/clean-checkout.md', 'docs/runbook.md', 'docs/demo.md'];
const missingFiles = required.filter((f) => !existsSync(join(ROOT, f)));
result('R4', 'release files exist', missingFiles.length === 0, missingFiles.length ? `missing: ${missingFiles.join(', ')}` : `${required.length} files`);
if (missingFiles.length) process.exit(1);

// R1
const mdFiles = [];
const walk = (d) => {
  for (const n of readdirSync(join(ROOT, d))) {
    const p = join(d, n);
    if (statSync(join(ROOT, p)).isDirectory()) { if (!/[\\/]raw$|node_modules/.test(p)) walk(p); } else if (n.endsWith('.md')) mdFiles.push(p);
  }
};
walk('docs');
mdFiles.push('README.md');
const vc = checkVersions(mdFiles.map((f) => ({ path: f.replace(/\\/g, '/'), text: read(f) })),
  { current: VERSION, notes: NOTES, mustName: [CURRENT_NOTES, 'docs/release/LIMITATIONS.md', 'docs/release/scorecard.md'] });
result('R1', `version v${VERSION} is consistent`, vc.ok,
  vc.ok ? `${vc.mentions} "OrderFlow v..." mentions: v${VERSION}, and each release's notes name their own version` : vc.problems.join('; '));

// R2
const rows = read('docs/release/defects.md').split('\n').filter((l) => /^\| D-\d+ \|/.test(l)).map((l) => l.split('|').map((c) => c.trim()));
const open = rows.filter((c) => /^(Critical|Major)/.test(c[4]) && !/(Fixed|Closed|Not a defect)/.test(c[5].replace(/\*/g, '')));
const crit = /^\| Critical \|(.*)\| (\d+) \|$/m.exec(read('docs/release/defects.md'));
result('R2', 'no open Critical or Major defect', open.length === 0 && crit && crit[2] === '0',
  open.length ? `open: ${open.map((c) => `${c[1]} (${c[4]}: ${c[5]})`).join('; ')}` : `${rows.length} register rows; Critical total ${crit ? crit[2] : '?'}; every Major fixed`);

// R3
const sc = read('docs/release/scorecard.md').split('\n').filter((l) => /^\| [A-Z]/.test(l) && !/^\| Criterion/.test(l));
const problems = [];
for (const l of sc) {
  const c = l.split('|').map((x) => x.trim());
  const [, criterion, rating, evidence, missing] = c;
  if (!['Met', 'Partially met', 'Not met'].includes(rating)) problems.push(`${criterion}: rating "${rating}"`);
  const paths = [...evidence.matchAll(/`([^`]+)`/g)].map((m) => m[1]);
  if (!paths.length) problems.push(`${criterion}: no evidence path`);
  for (const p of paths) if (!existsSync(join(ROOT, p))) problems.push(`${criterion}: ${p} missing`);
  if (!missing || missing.length < 10) problems.push(`${criterion}: no "what is missing" sentence`);
}
result('R3', 'scorecard ratings have existing evidence', sc.length === 10 && problems.length === 0,
  problems.length ? problems.join('; ') : `${sc.length} criteria, every evidence path exists`);

// R5 (Gate #4): every link in the release notes is absolute, pinned to the tag, and its path
// exists in the repository.
const linkProblems = [];
const linkCounts = [];
for (const [notes, version] of Object.entries(NOTES)) {
  const pl = checkPinnedLinks(read(notes), ROOT, `v${version}`);
  if (pl.pinned === 0) linkProblems.push(`${notes}: no pinned link`);
  linkProblems.push(...pl.problems.map((x) => `${notes}: ${x}`));
  linkCounts.push(`v${version} ${pl.pinned}`);
}
result('R5', "release-notes links are absolute, pinned to each release's tag, and exist", linkProblems.length === 0,
  linkProblems.length ? linkProblems.join('; ') : `pinned links: ${linkCounts.join(', ')}; every path exists`);

// R6 (v1.0.1, ADR-054): the wrapper and the pinned image use the same Maven.
const mc = checkMavenConsistency(read(WRAPPER_PATH), read(DOCKERFILE_PATH));
result('R6', 'Maven wrapper and pinned Maven image use the same Maven', mc.ok,
  mc.ok ? `wrapper ${mc.wrapper} = image maven:${mc.image.tag}` : mc.problems.join('; '));

console.log(`release-check: ${fails ? `FAIL (${fails})` : 'PASS'}`);
process.exit(fails ? 1 : 0);
