# KiaroLabs membership service — chronological handover log

This is an append-only engineering record. Use Europe/Berlin local timestamps (CET/CEST), distinguish verified facts from assumptions, and record objective, scope, changed files, validation, risk, deployment status and next action. Never commit secrets, credentials or customer data. Preserve existing production behavior and app isolation. A merge is not a deployment or UAT sign-off.

## 2026-12-20 12:09 CET — post-merge repository review (PR #135)

**Layer:** architecture, API, repository, database, deployment governance.  
**Risk:** RISKY if activated; documentation-only follow-up is SAFE.  
**Objective:** verify the user-reported approval and assess the merged VR MVP before release.

### Verified baseline
- [PR #135](https://github.com/budhadityarishidasgupta-lang/kiarolabs-membership-service/pull/135) merged at 12:07:50 CET on 2026-12-20. Source `agent/vr-mvp-uat`, target `main`, merged SHA `c15b36c259ac7aa38d50b06973c4aa2e561a939d`. GitHub compare confirmed this was the main HEAD at review time.
- Three new files, 257 additions, zero deletions: `app/vr_mvp/__init__.py`, `app/vr_mvp/repository.py`, `app/vr_mvp/router.py`.
- PR was explicitly UAT-only. Existing code was not changed by this PR. No new database or cross-learning-domain queries in the addition. New session SQL is VR-scoped and repository-local; finalized attempts append to existing `vr_attempts`. In-progress answer upserts are draft state, not final attempts.
- Existing `app/repositories/vr_repository.py` remains canonical for VR content. Its checked-in DDL matches the columns written by the new attempt insert; actual production schema not checked.
- The router has an authenticated single-UAT-user guard plus session ownership checks. Submit locks the session row and commits final state and attempts together; repeat submission does not insert again after completion.
- Existing `README.md` preserved. No root `HANDOVER.md` found at the baseline SHA, so this log is created as a separate documentation-only change.

### Release blockers
| Severity | Evidence | Required action before activation |
| --- | --- | --- |
| High | `app/main.py` does not import/register the MVP router or call its initializer. `app/practice/router.py` also has no MVP references. | Keep unregistered. Plan explicit UAT-gated integration and controlled, idempotent repository schema initialization only after tests pass. Do not initialize production DB manually. |
| High | `save_answer` checks status but not server deadline; ordinary `submit_session` trusts the caller-supplied timeout flag. | Enforce deadline under the session row lock for answer and submit, with deterministic timeout and idempotent finalization. |
| High | `get_mvp_paper` only checks length; canonical question getter can synthesize placeholder rows from answer keys. Direct paper/start calls do not require active/ready status, valid question coverage 1–35, complete answers or actual options. | Validate actual active paper metadata, exact question/key coverage and answer/option integrity before start. Keep existing printable behavior untouched. |
| High | Scoring and review re-read mutable canonical answers/questions; existing admin upserts can alter content after a session starts. | Define session-bound immutable content/version evidence, use it for scoring and review, preserve all historical attempts. |
| Medium | `_paper_level` relies on title/code substrings; default canonical codes VR-P1 through VR-P10 fall through to BASIC. | Verify intended level mapping against authoritative curriculum; don't infer if unknown. |
| Medium | Session answer input accepts arbitrary strings; question-number validation exists in router only. | Validate candidate answer against real question options at the repository/service boundary. |
| Medium | `get_session` returns metadata only, not saved choices; timer continues calculating even for completed sessions. | Confirm resume requirements and add safe session-owned progress retrieval and terminal timer semantics. |
| Medium | `submit_session` writes 35 attempts including blanks; canonical scoring counts all attempt rows across sessions. | Confirm denominator and unanswered policy; avoid changing existing printable reporting without approval. |

### Validation and limitations
- Reviewed complete PR patch, main registration/startup references, auth user-resolution functions, canonical VR repository, practice router and relevant ingestion references via GitHub.
- Python compile-only check passed for all three added files reconstructed from the PR patch (3/3).
- GitHub Actions returned zero workflow runs for PR head and merge push; combined status returned zero checks. A Codex code-review completion comment exists but does not establish passing tests. No separate security review reported.
- Related frontend [PR #1](https://github.com/budhadityarishidasgupta-lang/growth-leap-studio/pull/1) remains open/draft; GitHub reports 159 changed files. Not reviewed in full; do not merge until scope and UAT are independently reviewed.
- Local clone failed due to TLS certificate verification; used GitHub connector instead. No full repository clone, full regression suite, live Postgres, Render deployment or authenticated UAT verification carried out.
- Production impact: no direct activation found in checked routing/startup code; a merge may still trigger a deployment depending on Render settings. Live service/deploy SHA unknown, and existing VR routes remain outside scope of the new router. No production health or safety guarantee.
- This is a targeted post-merge audit, not a complete security audit of the entire repository. Pre-existing shared admin/membership SQL and dashboards are outside patch scope; avoid broad refactors.

### Deployment / next steps
1. Do not merge the related frontend draft or activate the new backend router yet.
2. Verify Render live deployment SHA, health, and existing login/Spelling/Words/Maths/Comprehension/VR compatibility with read-only checks and controlled UAT.
3. Patch VR-only blockers on separate reversible branch(es), with repository-bound SQL, single shared Postgres, no cross-app data, no silent schema changes, no manual production edits and append-only final attempts.
4. Add isolated automated tests for missing/inactive/placeholder papers, exact keys, timer expiry, answer validation, repeated/concurrent submission, ownership, resume, content mutation and historical score stability. Run existing regression tests before routing changes.
5. Review activation separately, UAT with approved account, then only release after explicit approval and documented acceptance.
6. Only the documentation is being committed in the review branch; no app code, DB, Render settings or production branch changes are authorized by this audit.

## 2026-12-22 16:42 CET — M1/M2 evidence refresh and M3/M4 independent offline checks

**Layer:** validation, content governance, frontend engine review. **Risk:** SAFE documentation-only branch; release remains gated. Tracks [#138](https://github.com/budhadityarishidasgupta-lang/kiarolabs-membership-service/issues/138).

### Reconciled references
- Main confirmed at `abbd2755c48904831aa12e60255ab34a769bddd0`. #137 is open/draft at `c651854c0c504ad3feeba7a58ce4d0540a05aa6e`. #139 is open, **not draft** at `c991f6d586524e980a8603959898d857ae002762`; its code-review summary reports completed with no findings, not test or release approval. Main's exact push and #139's PR event returned no Actions runs; #139 returned no combined status checks.
- Frontend growth-leap-studio #1 remains open/draft at `ba92debcaf6cf1a3182a1876dc73509bea11cca0` (159 changed files). The #137 checkpoint's prior runtime observations are not a fresh authenticated regression run. No runtime, hosting config or production schema was probed or changed in this check. AGENTS.md and the locked entitlement architecture were reviewed.

### M1 — checked-in regression baseline (partial, not authenticated UAT)
- Direct Git transport failed certificate verification; fetched the exact main tree and files via the authenticated GitHub connector instead. Locally reconstructed 71 Python files plus three requirements/governance text files; all 74 Git blob IDs verified against the tree. Python 3.12 `compile` succeeded for **71/71** Python files. This is syntax evidence only, not import, behavioral, database or API coverage.
- AST/test inventory: `test_agent.py` is a remote smoke script, while `spelling_repeat_smoke.py` and `app/testing/spelling_test_agent.py` can submit attempts. None were run, and no credentials were used. No isolated regression test suite for all six existing modules was found on this exact main tree. Missing local runtime dependencies and no isolated Postgres server; authenticated Maths, Grammar, NVR, Spelling, Words and Comprehension acceptance remains outstanding. Do not equate compile success with regression acceptance.

### M2 — deadline patch retest (partial)
- Fetched and hash-verified the three changed VR Python files from exact #139 head. Ran `python -m unittest discover -s tests -p test_vr_mvp_deadline.py -v`: **9/9 passed**; `python -m py_compile app/vr_mvp/repository.py app/vr_mvp/router.py` passed. Cursor doubles remain the test boundary; no real PostgreSQL server/lock contention, elapsed-time transaction, routing or schema evidence. No `postgres`, `initdb`, `psql`, container runtime or psycopg2 was available locally. No connection to a hosted/shared DB attempted.
- Keep M2 open; the safe next integration check requires a disposable, isolated PostgreSQL fixture (not production or shared UAT tables) with the actual checked-in DDL, two concurrent transactions and controlled timing. No production connection fallback.

### M3 — actual online CSV content audit (blocked for release contract)
- Hash-verified all 45 checked-in online VR CSV files at the exact frontend draft SHA above. Ran existing `node scripts/build_vr_uat_bundle.mjs`: **45/45 bundled**. Python CSV parser verified 15 papers per level, 525 rows per level, 1,575 total, 35 per paper, exact 1–35 numbering, unique paper codes, five populated and distinct options and valid A–E answer references. Manifest names match all 45 files. These are structural checks only; individual answer correctness was not independently re-solved.
- **18 rows across two files have surplus CSV fields; these same rows do not parse to the required literal PASS status.** 1,557 rows are well-shaped and PASS-labelled. This contradicts unqualified COMPLETE/PASS acceptance; no repair attempted.
- Used the normalization in `scripts/vr_completion_pass.py` (lowercase, replace non-alphanumeric sequences with a space, strip, combine stem and selected correct option text). Found **828 unique fingerprints / 1,575 rows**, 747 repeated occurrences across 327 groups; no within-paper repeats; maximum cross-paper reuse is four, and no fingerprint exceeds four. PASS-only well-shaped subset: 826 unique / 1,557 rows, 731 repeated occurrences. Source reference pairs repeat 753 times. Aggregate CSV SHA-256 (sorted filenames plus per-file SHA-256, newline-separated `filename:hash`): `36d71178d228c854bff6b0f7f3b30cc65ae28e397071c25029de1ba79f010da7`.
- **Policy conflict:** `content/vr/master_bank_policy.json` requires no global exact duplicate in the final production bank. The later completion pass/status expressly permits bounded cross-paper reuse (max four) and reports COMPLETE. The observed reuse matches that later cap, but not the original global uniqueness rule. Do not silently deduplicate, invent replacement questions, relabel difficulty, or ingest these data into printable content. Owner must confirm whether bounded reuse is authorized for the production online bank or global uniqueness remains mandatory; repair malformed rows and revalidate separately either way.
- The online candidate has distinct source traceability, paper position and question metadata. Any subsequent implementation must bind attempts to explicitly versioned online content and preserve final historical attempts; repeated CSV imports must be idempotent and preserve immutable identities. No new schema or backend contract assumed, no CSV ingestion or data copy executed. Keep printable products intact.

### M4 — independent NVR V2 engine check (partial)
- Ran the checked-in dependency-free TypeScript engine directly on Node 24, using deterministic LCG seed `0x5EED1234` (multiply 1664525, increment 1013904223, unsigned 32-bit, divide by 2^32), 10 generated 35-question papers per level/mode combination (three levels, three modes). All **3,150** sampled questions had an in-range correct index, but **1,050** had at least one distractor with an exactly equivalent serialized FigureSpec to the keyed correct answer (sorted object fields, preserving arrays): Basic and Intermediate Sequence, Matrix, Analogy, Rotation & Reflection; Mastery Block Views. This is a reproducible engine-level finding, not visual equivalence testing or a production incident.
- A synthetic in-memory storage check confirmed VR and NVR use distinct storage namespaces and do not mix the two fixture events. This is not authenticated user/account isolation, persistence, entitlement or browser acceptance. Frontend full Vitest/build/browser regression not run: dependencies/test runner not installed. No UAT route activated.
- Next: fix the duplicate-option generator logic on a reversible NVR-only branch after confirming branch deployment governance; test visual equivalence, correct-index uniqueness and distractor reasoning alignment, and separately validate authorization/account isolation against the locked platform contract. Do not change entitlement mappings or release routes without explicit approval.

### Disposition
All five remaining milestone gates stay open. This branch changes only HANDOVER.md; no application code, schema, shared/production data, routes or deployment settings altered. #137/#139 unchanged. M1 authenticated coverage and M2 real Postgres integration require verified isolated facilities; M3 needs a content reuse decision, structural correction and explicit persistent contract; M4 can proceed independently on isolated engine checks. No merges or authorization to deploy.
