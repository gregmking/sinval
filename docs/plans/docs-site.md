# A documentation site for sinval

**Date:** 2026-12-03
**Status:** Built; published once GitHub Pages is enabled for the repository (source: GitHub
Actions) and this lands on `main`.

**Goal:** Documentation that reads like other mature open-source libraries: a getting-started path,
concepts, task-focused guides, a complete reference and operations notes, all searchable, versioned
with the code and published for free. It replaces the hosted demo on gregmking.com, which was shut
down on 2026-12-03 (its figures now replay recordings).

## 1. Where things stand

The material exists but is spread out: the README (254 lines), `docs/quickstart.md`, `docs/sql.md`,
twelve package READMEs, the standalone service's configuration table, nine ADRs, `spec/README.md`
and the benchmark results. The npm `homepage` of every package points at its folder on GitHub. Two
things are missing entirely: an API reference, and one place for operations (connections,
retention, wakeups, health, shutdown, upgrades).

## 2. Decisions

- **Starlight (Astro), in `website/` in this repository**, as a private pnpm workspace package.
  The docs change in the same pull request as the code they describe, and CI builds them.
- **GitHub Pages**, deployed from `main` by a workflow (`actions/deploy-pages`), at
  `https://gregmking.github.io/sinval/`. Free, and no other service to run. A custom domain can be
  added later without changing any page.
- **The API reference is generated** by TypeDoc (`starlight-typedoc`) from the published entry
  points of the twelve packages, so it can't drift from the code. Guides explain; the reference
  lists every option.
- **Links are checked at build time** (`starlight-links-validator`), so a renamed page fails CI.
- **ADRs, the TLA+ spec and benchmarks stay where they are.** The site summarizes and links to them
  rather than copying text that would then exist twice.
- **`docs/quickstart.md` and `docs/sql.md` move into the site.** Their old paths keep a one-line
  pointer, since published READMEs and the essay link to them.
- **Dependencies are pinned to releases at least two weeks old**, like the rest of the repository.

## 3. Structure

| Section         | Pages                                                                                                                   |
| :-------------- | :---------------------------------------------------------------------------------------------------------------------- |
| Getting started | Introduction, Installation, Quick start                                                                                 |
| Concepts        | How it works, Contracts and scopes, Delivery and resume, Epochs, Tenancy and authorization, Guarantees and verification |
| Server guides   | Fastify, Web handler (Hono, Next.js, Bun, Deno), Emitting from SQL, Standalone service, Scaling out with Redis/Valkey   |
| Client guides   | TanStack Query (React, Vue, others), RTK Query, SWR, Other caches, Streams to committed rows (AI runs)                  |
| Operations      | Deployment checklist, Monitoring, Troubleshooting                                                                       |
| Reference       | SQL functions, `sinval` CLI, Standalone configuration, HTTP and SSE protocol, API (generated)                           |
| Design          | Design records, verification and benchmarks (links)                                                                     |

## 4. Wiring

- The README gets a Documentation link at the top and loses the stale "Live demo" link.
- Every package's npm `homepage` points at the site (published with the next release).
- The gregmking.com project page links to the docs.

## 5. Out of scope for now

Versioned docs (one version until 1.0), a custom domain, translated pages, and runnable examples
(a Docker Compose stack that brings the old live demo up locally) — a follow-up.

## 6. Progress

- 2026-12-03: the site is built: 28 written pages across the seven sections, plus the generated
  API reference for all twelve packages (about 280 pages). `.github/workflows/docs.yml` builds it
  on every pull request, with link validation, and deploys it from `main`. The README, the two
  moved pages, the package READMEs and every package's npm `homepage` point at it (a patch
  changeset, so the homepages update with the next release).
