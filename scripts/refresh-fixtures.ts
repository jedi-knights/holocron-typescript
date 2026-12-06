/**
 * Refresh `test/fixtures/wire-v1-fixtures.json` from the main
 * Holocron repository. Mirrors the Python SDK's
 * `scripts/refresh_fixtures.py` shape so maintainers of either
 * SDK follow the same workflow.
 *
 * The file is produced by the broker's `scripts/wire-capture`
 * command in the Go repo:
 *
 *     go run ./scripts/wire-capture --format=json
 *
 * We fetch the current `main` branch copy from GitHub — the
 * broker's CI gates on the file being in sync with the Go
 * encoders, so `main` is always the authoritative source.
 *
 * Usage:
 *     npm run fixtures:refresh
 *
 * Exit status is non-zero if the download fails, so this is safe
 * to wire into CI as a drift detector against upstream.
 */

import { mkdir, writeFile } from "node:fs/promises";
import { dirname } from "node:path";

const FIXTURE_URL =
  "https://raw.githubusercontent.com/jedi-knights/holocron/main/docs/wire-v1-fixtures.json";
const OUT_PATH = new URL("../test/fixtures/wire-v1-fixtures.json", import.meta.url);

async function main(): Promise<void> {
  console.log(`fetching ${FIXTURE_URL}`);
  const resp = await fetch(FIXTURE_URL);
  if (!resp.ok) {
    throw new Error(`fetch ${FIXTURE_URL}: ${resp.status} ${resp.statusText}`);
  }
  const body = await resp.text();
  // Validate it parses as JSON before writing; a broken fixture
  // in-tree is worse than a stale one.
  JSON.parse(body);
  await mkdir(dirname(OUT_PATH.pathname), { recursive: true });
  await writeFile(OUT_PATH, body);
  console.log(`wrote ${OUT_PATH.pathname} (${body.length} bytes)`);
}

main().catch((err: unknown) => {
  console.error(err);
  process.exit(1);
});
