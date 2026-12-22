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

## 2026-12-22 16:04 CET — milestone M2.1: VR server-owned deadline

**Layer:** VR repository/API. **Risk:** SAFE isolated feature branch; activation remains RISKY and explicitly out of scope. Tracked under [milestone #138](https://github.com/budhadityarishidasgupta-lang/kiarolabs-membership-service/issues/138).

- `app/vr_mvp/repository.py`: read database clock after acquiring session row lock, reject expired answer writes, reject early explicit timeout, derive final timeout status from actual server deadline, and return zero remaining time for terminal sessions. Final attempts remain append-only; unchanged repeat-submit guard. No new tables, no schema migration, no cross-app SQL.
- `app/vr_mvp/router.py`: delegate timeout enforcement to repository and map rejected timeout request to HTTP 409. Existing session ownership and access checks unchanged. Router still unregistered on main.
- `tests/test_vr_mvp_deadline.py`: nine passing isolated unittest cases using stand-in repository dependencies/cursors; verify lock-before-clock ordering, normal and late submission, early/late timeout, answer expiry, missing/terminal session and repeated finalization. Both changed Python modules compile.
- Limitations: no actual Postgres lock/clock integration test, full regression suite, authenticated end-to-end UAT or proof of scoring/content correctness. Existing online/printable format and versioning blockers remain. Tests are not evidence of production readiness.
- Next: real isolated Postgres transaction/concurrency checks and online content/session contract; leverage the already-reviewed frontend UAT source. Preserve existing printable and other learning app data. Main/deployed code untouched and no production writes.

### 2026-12-22 16:05 CET — additional SQL expression sanity check
- PostgreSQL evaluated six synthetic timing cases in a read-only SELECT (no tables referenced or modified): positive fractional seconds round up, exact deadline and overdue return zero, terminal states report zero. All six matched expected values. This validates expression behavior, not concurrent transactions. Draft PR #139 remains gated; no activation or deploy.
