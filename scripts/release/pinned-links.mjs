// Gate #4 finding 2: the release notes are published on the GitHub release page, where relative
// links do not resolve. Every link must be absolute and pinned to the tag:
//   https://github.com/AhmedAyman-ElAtrozy/order-flow/blob/v1.0.0/<file>
//   https://github.com/AhmedAyman-ElAtrozy/order-flow/tree/v1.0.0/<folder>/
// checkPinnedLinks returns the problems: a relative link, a link to this repository that is not
// pinned to the version, or a path that does not exist in the repository (blob must be a file,
// tree a folder). Links to other sites are left alone.
import { existsSync, statSync } from 'node:fs';
import { join } from 'node:path';

export const REPO_URL = 'https://github.com/AhmedAyman-ElAtrozy/order-flow';

export function checkPinnedLinks(markdown, root, version = 'v1.0.0') {
  const problems = [];
  let pinned = 0;
  const text = markdown.replace(/```[\s\S]*?```/g, '');
  for (const m of text.matchAll(/\]\(([^)\s]+)\)/g)) {
    const target = m[1];
    if (/^mailto:/.test(target)) continue;
    if (!/^https?:/.test(target)) { problems.push(`${target}: relative link (must be ${REPO_URL}/blob/${version}/...)`); continue; }
    if (!target.startsWith(`${REPO_URL}/`)) continue; // another site
    const pin = new RegExp(`^${REPO_URL.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')}/(blob|tree)/${version.replace(/\./g, '\\.')}/([^#]+?)/?(#.*)?$`).exec(target);
    if (!pin) { problems.push(`${target}: not pinned to ${version}`); continue; }
    const [, kind, path] = pin;
    const full = join(root, path);
    if (!existsSync(full)) { problems.push(`${target}: ${path} does not exist in the repository`); continue; }
    const isDir = statSync(full).isDirectory();
    if (kind === 'blob' && isDir) problems.push(`${target}: blob link to a folder (use tree)`);
    else if (kind === 'tree' && !isDir) problems.push(`${target}: tree link to a file (use blob)`);
    else pinned++;
  }
  return { problems, pinned };
}
