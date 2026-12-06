# Contributing

Thanks for your interest in contributing. This SDK targets the Holocron broker's wire v1 contract and mirrors the Python SDK (`jedi-knights/holocron-python`) in shape and semantics; most contribution guidance follows from that.

## Development setup

```bash
git clone https://github.com/jedi-knights/holocron-typescript.git
cd holocron-typescript
npm install
npm run build
npm test
```

Node 20 or newer is required. The project is ESM-only.

## One PR, one concern

- Open one pull request per logical change. If the description says "and," split it.
- Use Conventional Commits for the title and body: `feat(wire): add ProduceRequest encoder`, `fix(client): handle short reads in frame decode`, `docs: clarify handshake credential kinds`.

## Mandatory for every opcode encoder/decoder

Each new opcode lands with:

1. The encoder + decoder in `src/wire.ts` (or a dedicated module if it grows).
2. A re-export from `src/index.ts`.
3. A conformance test in `test/wire.test.ts` that loads the fixture entry from `test/fixtures/wire-v1-fixtures.json` and pins the encoder output byte-for-byte.
4. A round-trip decode test that reconstructs the struct from the fixture hex.

If a conformance test can't be pinned because a fixture doesn't exist, add the fixture to the main repo first — the Go `wire-capture` command is authoritative.

## Fixture drift

`test/fixtures/wire-v1-fixtures.json` is downloaded from the main repo, not edited by hand. Refresh with:

```bash
npm run fixtures:refresh
```

The `fixtures-drift` CI job re-runs the refresh against each PR; a mismatch blocks the merge until the file is re-committed.

## Semantic parity with the Python SDK

A caller writing the same program in Python and TypeScript must see the same broker behaviour. If a decision has to be made (default timeout, retry window, header keys), match the Python SDK unless the choice is genuinely language-specific. When in doubt, open an issue first.

## Reporting bugs

Please include:

- SDK version (`package.json` `version`).
- Node version (`node --version`).
- Broker version (from `holocrond --version`).
- A minimal reproduction — a short snippet that triggers the bug with as little setup as possible.
