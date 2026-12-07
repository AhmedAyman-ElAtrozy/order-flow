// Task 29: k6's --summary-export also writes setup_data, i.e. what setup() returned: the
// load-test users' access tokens. Tokens never go into a committed file, so this removes
// setup_data.tokens from every *-k6.json given (or found under a directory), keeping the
// non-secret setupLogin429 count. scripts/perf.ps1 runs it right after each k6 step.
//
//   node scripts/perf/scrub-summary.mjs <file-or-dir> [...]
import { readFileSync, readdirSync, statSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';

function files(p) {
  if (statSync(p).isDirectory()) return readdirSync(p).flatMap((n) => files(join(p, n)));
  return /-k6\.json$/.test(p) ? [p] : [];
}
let scrubbed = 0;
for (const f of process.argv.slice(2).flatMap(files)) {
  const j = JSON.parse(readFileSync(f, 'utf8'));
  if (j.setup_data && 'tokens' in j.setup_data) {
    j.setup_data = { setupLogin429: j.setup_data.setupLogin429, tokensRemoved: Array.isArray(j.setup_data.tokens) ? j.setup_data.tokens.length : 0 };
    writeFileSync(f, JSON.stringify(j, null, 4));
    scrubbed++;
  }
  if (/eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\./.test(readFileSync(f, 'utf8'))) {
    console.error(`scrub-summary: a JWT-looking string is still in ${f}`);
    process.exit(1);
  }
}
console.log(`scrub-summary: ${scrubbed} file(s) scrubbed`);
