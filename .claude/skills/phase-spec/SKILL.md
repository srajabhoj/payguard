---
name: phase-spec
description: Run the PayGuard spec-driven phase workflow — write detailed phase spec(s) (including unit + integration test plans), get sign-off, then scaffold, then produce a work guide. Use whenever starting or resuming a PayGuard phase from docs/PLAN.md.
---

# PayGuard phase workflow: spec → sign-off → scaffold → guide

This project (PayGuard, at the repo root) is spec-driven: no phase gets scaffolded
or coded until its spec is written and approved. Use this skill any time the user
says "let's start phase N", "next phase", or similar, or asks to (re)write a spec
for a phase already in progress.

Args: a phase number or name (e.g. `1`, `phase 1`, `"consumer groups"`). If
omitted, infer the next phase from `docs/PLAN.md` and the current repo state
(what modules/code already exist).

## Step 1 — Read inputs before writing anything

- Read `docs/PLAN.md` in full context for the target phase: its goal, "You
  code" items, "I scaffold" items, and "Concepts learned".
- Read `docs/specs/` for any existing specs (this phase or prior ones) so
  conventions stay consistent — don't reinvent the spec template each time.
- Check the actual repo state (`find`, relevant `pom.xml`/source files) — the
  spec must reflect what's really there, not just what PLAN.md assumed.

## Step 2 — Draft the spec(s)

Write to `docs/specs/phase-N-<slug>.md`. Split into multiple spec files only
when the phase has genuinely distinct concerns (e.g. a producer-config spec
and a consumer-config spec) — don't split for the sake of it.

Each spec file must have these sections:

1. **Goal & scope** — one paragraph, pulled from PLAN.md but made concrete for
   this repo's current state.
2. **Non-goals** — what's explicitly deferred to a later phase. This is what
   keeps scope from creeping into "might as well also do X."
3. **Functional spec** — the concrete shape of what's being built: request/
   response payloads, config keys and their values (and *why* — e.g.
   `acks=all` because durability, not just "set this"), topic names, consumer
   group ids, class/method signatures where they matter for the design (not
   full implementations — this isn't a code dump).
4. **Test spec** — this is mandatory, not optional, every phase:
   - **Unit test cases**: a table of scenario → input → expected outcome,
     for logic that can be tested without Kafka/Postgres running (pure
     functions, validation, serialization).
   - **Integration test cases**: a table of scenario → setup → expected
     outcome, for anything that needs a real or embedded broker/DB
     (`@EmbeddedKafka` or Testcontainers — decide which and say why).
     Be explicit about what's mocked vs. real in each case.
   - Note which test cases are "you code" (almost all of them — writing
     tests is part of the learning) vs. anything infra/harness related that
     falls under "I scaffold" (e.g. `TopologyTestDriver` boilerplate,
     Testcontainers module wiring).
5. **Acceptance criteria** — a short checklist that defines "this phase is
   done": specific, verifiable (`mvn verify` passes, manual curl/Bruno request
   observed end-to-end, N instances rebalance correctly and it's documented,
   etc.).

## Step 3 — Stop for sign-off

Present the spec(s) and stop. Do not scaffold, do not write code. The user
reviews and edits the spec directly (by hand, in the spec file, or by telling
you what to change) before anything else happens. Treat unapproved specs as
drafts — if the conversation moves on without explicit approval, ask before
proceeding to Step 4.

## Step 4 — Scaffold

Once approved, scaffold *only* the "I scaffold" items named in the spec (which
should mirror PLAN.md's "I scaffold" list plus any test-harness boilerplate
called out in the test spec). This is the same boundary as before: DTOs,
config skeletons, docker-compose changes, test harness setup (e.g.
`@EmbeddedKafka` config class, Testcontainers base class) — never the "You
code" logic or the test bodies themselves.

## Step 5 — Produce the work guide

For each "You code" item (implementation *and* its tests), give the same
handholding as the existing working agreement: explain the concept, break it
into small sub-steps, wait for the user to write each sub-step, review before
moving to the next. Order the guide so tests and implementation interleave
sensibly (e.g. write the failing test first if that fits the item, or write
the endpoint then its test — decide per item, say which and why).

## Notes

- If the user asks to change the spec template itself (add/remove a section),
  update this SKILL.md too, so future phases stay consistent — don't let the
  template drift silently across phases.
- Keep specs short and concrete. A spec that repeats PLAN.md's prose without
  adding decisions (config values, exact payloads, test cases) isn't earning
  its place.
