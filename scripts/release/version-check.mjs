// v1.0.1: version consistency across the docs, with more than one release.
//
// - Each release has its own notes file (`notes`: path -> version). Inside a notes file every
//   "OrderFlow v<x.y.z>" must be THAT release's version: the v1.0.0 notes stay the record of v1.0.0.
// - Everywhere else (README.md and docs/**/*.md, raw output excluded) every "OrderFlow v<x.y.z>"
//   must be the CURRENT version.
// - The current version has a notes file, it is the highest version listed, and every file in
//   `mustName` (the current notes, LIMITATIONS.md, scorecard.md) names v<current>.

const semver = (v) => v.split('.').map(Number);
const cmp = (a, b) => { const x = semver(a), y = semver(b); for (let i = 0; i < 3; i++) if (x[i] !== y[i]) return x[i] - y[i]; return 0; };

/**
 * @param {{path: string, text: string}[]} docs every markdown file to check
 * @param {{current: string, notes: Record<string, string>, mustName: string[]}} cfg
 * @returns {{ok: boolean, problems: string[], mentions: number}}
 */
export function checkVersions(docs, { current, notes, mustName }) {
  const problems = [];
  let mentions = 0;
  const byPath = new Map(docs.map((d) => [d.path.replace(/\\/g, '/'), d.text]));
  for (const [path, version] of Object.entries(notes)) {
    if (!/^\d+\.\d+\.\d+$/.test(version)) problems.push(`${path}: "${version}" is not x.y.z`);
    if (!byPath.has(path)) problems.push(`${path}: notes file for v${version} not found`);
  }
  const versions = Object.values(notes);
  if (!versions.includes(current)) problems.push(`no notes file for the current version v${current}`);
  if (versions.some((v) => /^\d+\.\d+\.\d+$/.test(v) && cmp(v, current) > 0)) problems.push(`a notes file names a version above the current v${current}`);
  for (const [path, text] of byPath) {
    const expected = notes[path] ?? current;
    for (const m of text.matchAll(/OrderFlow v(\d+\.\d+\.\d+)/g)) {
      mentions++;
      if (m[1] !== expected) problems.push(`${path}: "OrderFlow v${m[1]}", expected v${expected}`);
    }
  }
  for (const path of mustName) {
    const text = byPath.get(path);
    if (text === undefined) problems.push(`${path}: not found`);
    else if (!text.includes(`v${current}`)) problems.push(`${path}: does not name v${current}`);
  }
  return { ok: problems.length === 0, problems, mentions };
}
