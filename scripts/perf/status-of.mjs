#!/usr/bin/env node
// The status of one perf level file, never "undefined" (Task 38 finding: L5 run 1 crashed in
// the harness, its level file had no status, and the driver printed "status: undefined").
//
//   node scripts/perf/status-of.mjs docs/perf/raw/<label>/L05.json
//
// A level file without a status is a harness crash, not a run: "no result: ...".
import { readFileSync, existsSync } from 'node:fs';
import { pathToFileURL } from 'node:url';

export function statusOf(lv) {
  if (lv && typeof lv.status === 'string' && lv.status.trim() !== '') return lv.status;
  return 'no result: the level file has no status (the harness stopped before the run finished)';
}

export function statusOfFile(path) {
  if (!existsSync(path)) return 'no result: no level file';
  try {
    return statusOf(JSON.parse(readFileSync(path, 'utf8').replace(/^﻿/, '')));
  } catch (err) {
    return `no result: the level file is not JSON (${err.message.split('\n')[0]})`;
  }
}

if (import.meta.url === pathToFileURL(process.argv[1] ?? '').href) {
  if (!process.argv[2]) { console.error('usage: node scripts/perf/status-of.mjs <level.json>'); process.exit(2); }
  console.log(statusOfFile(process.argv[2]));
}
