# earnings_agent — Claude notes

## Three systems of record

- **Coverage Manager** = universe + tier assignment (source of truth for *which* names to track).
  Consumed in CI via a checkout of the now-private `jroypeterson/coverage-manager-private` (read-only deploy key `CM_DEPLOY_KEY`, board #517), or a local Dropbox path via `COVERAGE_MANAGER_PATH`.
- **Google Calendar** = published event state (source of truth for *when* it's happening).
- **SQLite (`earnings_events.db`)** = workflow state + historical memory (reported flag, TickTick task IDs, estimate snapshots).

## CLI modes

```
python main.py                     # Daily sync: fetch Finnhub, upsert DB, create/update Calendar + TickTick
python main.py --dry-run           # Preview; no Calendar/TickTick writes (DB still populated)
python main.py --backfill          # Widen past window to 30 days
python main.py --cleanup           # Remove duplicate Calendar events
python main.py --reconcile-calendar # Detect + auto-fix calendar/Finnhub date drift (silent no-op if synced)
python main.py --cross-check       # Compare Finnhub vs yfinance for Tier 1/2 upcoming; alert on disagreement (includes EDGAR cadence)
python main.py --check-announcements # Scan configured IR RSS feeds; upgrade estimated Tier 1 events to confirmed when found
python main.py --check-ir-emails   # Scan Gmail (via gmail_token.json) for IR-alert pre-announcements on Tier 1/2 estimated events; auto-confirm + record Gmail thread URL
python main.py --check-replies     # Poll Slack threads for replies on open questions; apply commands (lock/wait/snooze/ignore/etc) to DB
python main.py --refresh-descriptions # One-shot: rewrite title + description for all tagged upcoming calendar events
python main.py --lock TICKER:YYYY-MM-DD     # Pin a date so sync/reconcile won't move it
python main.py --unlock TICKER:YYYY-MM-DD   # Remove a lock
python main.py --list-locks        # Show currently-locked events
python main.py --weekly-digest     # Post weekly digest to Slack + write last_digest.html/.txt
python main.py --check-results [--date YYYY-MM-DD]  # Detect newly-reported actuals, post to Slack
python main.py --daily-summary [--date YYYY-MM-DD] [--no-llm]  # Same-day NARRATIVE summary (guidance + what moved the story) from the SEC EX-99 release
python main.py --check-missed-results # EDGAR backstop: alert when a Tier 1/2 name filed an 8-K Item 2.02 but Finnhub has no actuals yet (FIVE-class silent miss). Two passes: DB candidates + a DB-independent Tier-1 blind sweep.
python main.py --reconcile-ticktick [--dry-run]  # DB->TickTick projection reconcile: correct stale task dates, mark [REPORTED]; refuses on a stale DB
python main.py --snapshot-consensus [--dry-run]  # Snapshot FMP forward ANNUAL consensus for every open event still ahead (all tiers) into consensus_snapshot; --dry-run lists the window, 0 FMP calls. Board #298 Phase A; see consensus_snapshot.py
python main.py --merge-consensus-snapshots  # Merge the restored consensus-snapshots side file (CONSENSUS_SNAPSHOT_FILE) into the DB; CI runs it BEFORE any results step in daily + post workflows so the #298 guidance square sees snapshots whose earnings-db save was lost
python main.py --populate-db-only   # Alias for --dry-run, named for the CI use of seeding the SQLite DB (events + estimates) with no external writes
python main.py --ticktick-status   # Show TickTick review queue
python main.py --no-ticktick       # Skip TickTick during --sync
python main.py --no-heartbeat      # Skip Slack success heartbeat at end of run
```

## Tier semantics

- **Tier 1** (~58) — Coverage Manager Position lists, promoted as follows:
  - `Portfolio` — **any (Core filter dropped 2026-08-12; owning it IS the commitment)**
  - `Researching` — **any (Core filter dropped 2026-10-22).** JP: *"For researching I want any
    researching name to show up in the TickTick list for earnings review. I don't want researching
    or following for interest to be marked as core automatically, that is a separate view."* So the
    gate moved here, in `coverage.py`, on purpose: the 11 non-Core Researching names (`2715.HK ARXS
    KLRA MAIR MDA MICC MNKD MWH TRUP UBER XE`) now get Tier 1 everywhere — TickTick, calendar,
    digest detail — exactly as Portfolio did on 2026-08-12. The collapse guard only fires on a
    DROP, so the larger Tier 1 is fine.
  - `Ready to Buy` and `Ready to Short` — any (Core filter dropped 2026-05-11; trigger-ready ⇒ user committed)
  - Gets Calendar events, TickTick tasks, full digest detail.

  **Why the Portfolio gate went.** JP 2026-08-12, on finding LLY in none of his 2Q26 TickTick lists: *"I own LLY so it should be in positions & researching TickTick regardless of how it's categorized on coverage manager."* `Core` is an editorial marker on the coverage universe; ownership is a fact about the book, and the two drift. LLY sat at `Core=''` in `portfolio.json` until CM's 2026-08-06 biopharma batch (`84ce06c`), so for the whole 2Q26 season a held name was Tier 3 — no calendar event, no TickTick task, no digest detail — and nothing flagged it. Nine names were in that state (ADSK, BE, BRO, CPRT, FI, KRC, Q, SPCX, ULS); eight had no sector path to Tier 2 either, so they were wholly untracked. `ir_ticktick.load_universe` had already made the same call from the other direction on 2026-08-05 (*"Scope is Core=Y ∪ Portfolio, not Core alone"*) and named the same tickers — the two lanes now agree instead of disagreeing by one flag. Regressions: `test_held_names_are_tier_1.py`.
- **Tier 2** — universe in `Healthcare Services` or `MedTech` sectors (sector alone), **plus healthcare REITs — `Subsector (JP) = Healthcare Real Estate`, whatever the sector** (`config.TIER_2_SUBSECTORS`, `ce275d7`, JP 2026-10-21: *"I want to update Tier 2 to include healthcare REITs ... I want that to be the updated general rule"*; CM moved them to sector `Real Estate` on 2026-09-02 for GICS alignment, which silently dropped all 19 to Tier 3 — 16 came back, the other 3 are Portfolio/Tier 1; `test_healthcare_reit_tier.py` also checks the live CM export), **plus `Biopharma` names with `Core=Y`** (`TIER_2_CORE_ONLY_SECTORS`, `8760e9d`, 2026-08-06 — Core-gated because Biopharma is ~687 universe rows of which only ~38 are Core, and sector alone would enrol every clinical-stage shell), excluding Tier 1. Gets Calendar + TickTick.
- **Tier 3** (~842) — everything else. No Calendar, no TickTick. Shows in digest with YTD + timing.

**The consensus preview selects by tier OR by Position (2026-09-09).** JP asked for previews on
"held and researching and ready to buy names". Tier 1 gated `Researching` on `Core=Y` until
2026-10-22 (now dropped, see above), so 10 Researching names (`2715.HK ARXS KLRA MAIR MDA MICC MNKD MWH UBER XE`) never got one.
`select_upcoming_reporters(..., positions=PREVIEW_POSITIONS)` adds a second qualifying arm that
**only ever WIDENS** — a name qualifies by tier OR by Position list. ⚠ **Do not "simplify" this
by relaxing the tier rule in `coverage.py` instead.** A dozen consumers read that rule (calendar
sync, TickTick projection, `restamp_tiers_from_coverage`, the results check, the digest); moving
the gate there silently re-scopes every one of them, and Tier 1 is the input to
`_assert_coverage_not_collapsed`. Measured on the live DB over a 60-day window: 44 reporters
tier-only → 48 with positions, gaining MAIR/UBER/MNKD/MDA (all Tier 3, all Researching), losing
none; Tier 1 still reads 57. The first of those events is 2026-10-29, so this first bites in the
3Q26 season. Regressions: `test_preview_scope_and_destinations.py`.

`Following for Interest` names are NOT auto-promoted — they keep their sector-derived tier (T2 if HC, else T3). But every ticker in any of the five Position lists has its `TickerInfo.position` set so the digest renders it under its Position-named subgroup (Portfolio / Researching / Ready to Buy / Ready to Short / Following for Interest), not its sector subgroup. Same is true for Portfolio / Researching tickers that fail the Core=Y filter — they fall to T2/T3 but still render under their Position label in the digest.

## Date-correctness safeguards

Getting the earnings date right is the primary goal. The stack of safeguards, from most-leverage down:

- **A1 — `fetch_earnings` hard-fails on data loss.** On a Finnhub cap hit (≥1500 rows in a chunk), it adaptively halves the chunk span until it clears or bottoms out at 1 day. A 1-day cap hit, or a chunk's exhausted retries, raises `FinnhubError` — better a failed run + `if: failure()` Slack alert than a "successful" run on silently-truncated data. Never restore the old swallow-and-continue behavior at `finnhub_client.py:131`.
- **A2 — Reconcile calendar auto-repair** (`reconcile_calendar.yml`, weekday 14/17/20 UTC). Compares tagged calendar events to Finnhub's current view (next 45d) and recreates (create-first via `_move_calendar_event`) on mismatch; preserves the prior `reported` flag. Skips any event where `date_locked=1`. Silent no-op when in sync.
- **Preflight drift detection** in `run()` at `main.py:125`: bulk-fetches tagged calendar events into `cal_start_by_id`, then forces the create-first recreate path when DB agrees with Finnhub but the calendar event's start date differs (covers the CI-artifact-loss → DB-repopulated-from-calendar case).
- **B1 — yfinance cross-check** (`--cross-check`, runs in daily CI after main sync). Alert-only: Finnhub still wins. Dedup via `last_xcheck_yf_dates` column — only re-alerts when yfinance's set of dates changes (no daily repeat spam).
- **B1 enrichment — EDGAR cadence signal.** For each Finnhub/yfinance disagreement, `edgar_client.infer_cadence_signal()` pulls the company's prior-year same-quarter Item 2.02 8-K and shows which candidate date is closer to the anniversary. Free SEC API (data.sec.gov, no auth). Requires `SEC_EDGAR_USER_AGENT` env var with contact info or uses the hardcoded default.
- **B1.5 — Web-search auto-resolution (in `--cross-check`, added 2026-07-08 per JP: "use web search to resolve... make this a standard part").** Before posting the ask-the-operator thread, `web_resolver.resolve_disagreement()` (Anthropic web_search server tool, `claude-sonnet-4-6`, max 4 searches/call, ≤`_WEB_RESOLVE_MAX`=6 rows/run) hunts for the COMPANY'S OWN announced date (IR page / BusinessWire / GlobeNewswire / PRNewswire; aggregators explicitly excluded — they're the disagreeing source class). HIGH-confidence company announcement matching Finnhub → `set_date_lock` + `date_confirmed=1` in place; matching yfinance → calendar-first move+lock via `_apply_edgar_auto_correction` (same path as a Slack `lock` reply). Either posts a ✅ auto-resolved FYI (no open question). A third date, medium/low confidence, or resolver failure → the normal question thread with a `:mag: Web search:` hint line (`DisagreementRow.web_note`) — never auto-locked (mirrors the uncorroborated-EDGAR rule). Requires `ANTHROPIC_API_KEY` (repo secret set 2026-07-08); unset → resolver skipped entirely, pre-2026-07-08 behavior. Never raises into the cross-check. Live-verified on ICLR: correctly returned low-confidence "no official Q2 date announced yet" rather than trusting aggregator dates.
  - **The Read line follows the web verdict (board #515, 2026-10-01).** ABT 2026-09-30: Finnhub Oct 13 (`bmo`), yfinance Oct 21, the web line quoted Abbott's own release saying Oct 21 — and the Read line said *"Finnhub likely right (company-confirmed + on cadence)"*, because `_xcheck_verdict` never saw the web result and "company-confirmed" was really Finnhub's own `hour` field (now labelled "Finnhub lists a release session"). `DisagreementRow` now carries `web_announced_date` / `web_confidence` / `web_source_verified`; precedence is EDGAR > web > split-day > vendor/cadence. A **verified** (cited + IR/wire host, `WebVerdict.source_verified`) high/medium date drives the recommendation and names the exact `lock <date>` (never `lock yf`, which takes the earliest candidate); an **unverified** one renders "Unresolved — … could not verify the source" and advises nothing; low never drives it. The summary header uses the same precedence (`_is_informational_split`).
  - **Open questions are re-resolved once a day.** The resolver used to get one shot, at first detection. A dedup-suppressed row with an `open`/`monitoring` xcheck question is re-sent (least-recently-tried first, sharing the `_WEB_RESOLVE_MAX` cap; stamp `kv_store web_reresolve:T:D`). Only a HIGH match acts (lock / calendar-first move, then the question is resolved); anything else is replied into the existing thread once per distinct evidence (`web_reresolve_note:T:D`, written only after delivery; a failed reply clears the stamp and fails the run). It **never acts while the thread holds an unread human reply** — checked before the search and again before mutating, failing closed — because `--check-replies` runs after the cross-check and would otherwise lose the command. Trust gate hardened: scheme-less URLs normalised, `hostname` (not `netloc`) compared, userinfo URLs refused, the text-prefix citation match removed. Regressions: `test_xcheck_web_verdict.py` (every guard mutation-checked).
  - **Tool version is `web_search_20250305` BY MEASUREMENT (board #409, 2026-10-01).** Sonnet 4.6 supports `web_search_20260209` (dynamic filtering). A replay of 40 EDGAR-confirmed 2Q26 dates on both versions ($7.46) tied raw, 38/40 each. But once answers resting on evidence published after the simulated day were excluded (the replay searches today's web), legacy led ~34 to ~30. The new version also cost +44% per call and gave fewer auto-lockable verdicts (28 vs 32). See `diagnostics/web_search_tool_replay_2026-10-01.md`. The parser handles both shapes either way:
    - verdict taken from the final answer; text written before a later tool call is capped at medium;
    - `pause_turn` resumed ×2, with citations kept across turns;
    - paused, `max_tokens` or `refusal` turns cannot produce a `high` verdict;
    - search error objects are never iterated;
    - `max_tokens` raised to 4,000 (the new tool peaked at 1,611).

    Flipping the version is one constant, `_WEB_SEARCH_TOOL`. Re-measure with `scripts/replay_web_search_tool.py` plus `scripts/score_web_search_replay.py`, preferably on prospective cases. Regressions: `test_web_search_dynamic_filtering.py`, which includes a real captured 20260209 response in `fixtures/`.
- **B2 — Unseen-ticker counter.** (Two consumers since 2026-10-21: this alert, and the TickTick reconcile's per-row staleness — both read the one threshold `config.UNSEEN_STALE_RUNS`, so "alerted" and "untrusted" cannot drift.) `unseen_run_count` column bumps each daily sync where Finnhub didn't return a Tier 1/2 event that's in DB (upcoming 30d, not reported). Alerts at 2 consecutive runs. Resets on re-appearance. Tickers not in `coverage_map` are skipped.
  - **The counter and the ALERT are separate decisions (fixed 2026-07-25).** The counter is unconditional telemetry; whether to post consults `_unseen_alert_suppressed()`. Until this fix the B2 SELECT never looked at `question_state`, so an answered question re-alerted on EVERY daily sync — `ignore` / `snooze` / `wait` / `lock` were **silent no-ops for this alert class**, and `ignore`'s ack ("won't re-alert for this event") was false. INMD re-alerted for 8 consecutive runs after being locked. Suppression requires `slack_question_kind == "unseen"`: state is per-EVENT and shared by all three question kinds, so gating on state alone would let a resolved *xcheck* question silence a genuine *unseen* condition.
  - **Escalation, not re-posting.** An unanswered question is re-surfaced **inside its existing thread** on a doubling backoff, never as a new top-level thread (which would orphan the operator's reply). The backoff is anchored to the last SUCCESSFULLY DELIVERED count in `kv_store` (`unseen_escalated:TICKER:DATE`) — an exact `n in {2,4,8,...}` membership test lost the alert entirely when a post failed, because the counter commits before the Slack call. The anchor is **deleted when the counter resets** on re-appearance; it is scoped to one streak, and a leftover would gag the whole next streak up to the old high-water mark.
  - `_live_unseen_thread()` returns `(thread_ts, channel_id)` and takes the channel **from the thread**, not from current config — a `thread_ts` is only valid in the channel it was created in, so escalating into a reconfigured `unseen_channel` yields `thread_not_found` and reds the run. A row with no recorded channel opens a fresh question instead of guessing.
  - **`open_question()` is idempotent.** It COALESCEs `question_first_seen` and only clears `slack_last_reply_ts` when the thread actually changes. It previously overwrote both plus `question_state` and `question_snooze_until` on every call, resurrecting closed questions and dropping the reply watermark. Note the alert builders take `first_seen_iso` — pass it, or every card renders "Status: *New* — just detected" regardless of age (all three lanes had this latent). See `test_unseen_questions.py`.
- **D2 — `date_locked` override.** User runs `--lock TICKER:DATE` when Finnhub is wrong and IR-page verified. Both `run()` (date-change branch) and `run_reconcile_calendar()` (drift loop) respect the lock. Reconcile uses ticker-wide `is_ticker_date_locked(ticker, cal_date, window=30)` as a safety net when DB/calendar have drifted.
- **A3 — Urgent Slack** for Tier 1 date moves within 5 business days. Posted in addition to the normal summary; kept simple (no ack, no repeat logic). Business-days helper is `_business_days_until()` in `main.py`.
- **Confirmed/estimated flag (`date_confirmed`).** Derived from Finnhub's `hour` field: `bmo`/`amc`/`dmh` = confirmed timing → the company has announced the date; empty hour = Finnhub projecting from historical cadence. Surfaced in calendar title (" (est.)" suffix), calendar description ("Status: Confirmed/Estimated" line), and cross-check Slack alerts. **TickTick is stricter — NO date until confirmed (JP directive 2026-07-24, superseding the same-day " (est.)"-marker design):** *"I don't want ANY date in TickTick until the date is confirmed. Estimated dates are worse than nothing."* A task gets startDate/dueDate AND a dated title ONLY when the row is `date_confirmed` OR `date_locked` OR `reported`; otherwise the task exists (company in the list, tags + review sub-items intact) but **undated with a dateless title** (`ENSG Q2 2026 Earnings`) — the absence of a date IS the signal. `ticktick.build_task_title(..., confirmed=False)` returns the dateless form; `create_task(due_date=None)` creates undated; `reconcile_ticktick_tasks` strips dates/date-parentheticals from unconfirmed tasks (`date_cleared` stat, freshness-independent — stripping pushes nothing untrusted) and SETS the date when confirmation arrives (`_task_date_stale` treats an undated task as stale so the transition can't wedge). **API gotcha (probe-verified 2026-07-24): omitting `startDate`/`dueDate` in the task-update POST does NOT clear them (per-field partial update) — explicit JSON `null`s do, and leave content/items/tags untouched.** Use `--refresh-descriptions` after schema changes to backfill existing calendar events.
- **IR RSS announcement scanner (`--check-announcements`).** Only scans tickers configured in `ir_feeds.json`. Aggregator RSS (Seeking Alpha, Nasdaq, Business Wire, PR Newswire) was tested and **empirically does not carry company IR press releases** — it surfaces analyst commentary and post-release transcripts. So this is Tier 1-only and opt-in per company. When a match is found, upgrades `date_confirmed=1` and stores `announcement_url`. Regex is tight: verb + same-quarter marker, excluding "earnings preview / gears up / what to expect / transcript" noise.
- **Gmail IR-alert scanner (`--check-ir-emails`).** When `gmail_token.json` is present (locally) or `GMAIL_TOKEN_JSON`+`GMAIL_CLIENT_CREDENTIALS_JSON` secrets are set (CI), polls Gmail for IR-alert emails from known platforms (Notified, Q4, GlobeNewswire, BusinessWire, PR Newswire, InvestorRoom) plus mail to `floridabusinessman+ir@gmail.com`. Reuses the same announcement-detection regex as `--check-announcements` so noise filtering is consistent. On match, sets `date_confirmed=1` and stores the Gmail thread URL as `announcement_url`. Authed against `floridabusinessman@gmail.com` (separate from primary `jroypeterson@gmail.com` to keep IR alerts isolated). OAuth client reused from daily-reads project. See `gmail_client.py` and `scripts/authorize_gmail.py`.
- **EDGAR 8-K Item 2.02 auto-correction (in `--cross-check`).** When SEC EDGAR shows a 2.02 ("Results of Operations") filing in the candidate window for a Tier 1/2 disagreement, the filing date IS ground truth. **Ordering is CALENDAR-FIRST and must stay that way** (do NOT revert to DB-first): `_apply_edgar_auto_correction()` moves/creates the calendar event at the EDGAR date FIRST via `_move_calendar_event` (create-first), and only if that succeeds does it move the DB row to the EDGAR date + set `date_locked=1` + delete the old row. Rationale: the lock makes reconcile/daily-sync skip the event, so a calendar failure is NOT self-healing — DB-first would freeze a locked DB/calendar date mismatch. On calendar failure it leaves the old row intact + unlocked and returns `False` to retry. Only auto-locks when `_edgar_date_corroborated` (EDGAR within ±1d of a yfinance date); an uncorroborated 3rd date is surfaced via `_alert_uncorroborated_edgar`, not locked. Runs BEFORE `_yfinance_agrees` and the suppression filter — SEC evidence overrides every heuristic, including the ±1-day tolerance that masks UFPT-class split-day patterns. Verified live: UFPT (Finnhub said May 5, EDGAR said May 4) auto-corrected.
- **Calendar move/recreate invariant: create-first, single chokepoint.** Every calendar move or same-date recreate goes through `_move_calendar_event` (create new → then delete old), which is the ONLY place `delete_calendar_event` is called in `main.py`. It returns `(gcal_id, created)`. Date-move callers (actuals move, backfill stale-date, reconcile, EDGAR) persist the old id safely on `created=False` (calendar-stale heals the date next run). Same-date shape-recreate callers (existing-row hour/shape branch, calendar-backfill shape, `run_refresh_descriptions`) must NOT advance DB state on `created=False` — they leave the row for the next run to re-detect drift and retry (otherwise the wrong-shape event hides behind all-false date/hour/stale checks). Never delete-first anywhere: a failed create would orphan the event with nothing able to recreate it. Sibling invariant: only `_record_actuals` / `run_check_results` may transition a result actuals→`reported` (post-then-mark after Slack).
- **yfinance hour fallback via `Ticker.info`.** When Finnhub's `hour` is empty for an upcoming Tier 1/2 event, infer from yfinance's `earningsTimestamp`/`Start`/`End` (Unix-seconds, time-of-day preserved). Reads via `Ticker.info`, NOT `Ticker.calendar` or `get_earnings_dates()` — those wrappers strip time-of-day. Market-session boundaries: `< 09:30 ET → bmo`, `>= 16:00 ET → amc`, mid-session → None (catches 8:30 ET pre-open releases the original `<9 / >16` heuristic missed). Hour stored separately in `event_hour_yf` (v11 column) so `event_hour` and `date_confirmed` keep Finnhub-canonical semantics.
- **Conference-call timestamp tracking (v12 schema).** Reads `earningsCallTimestampStart`/`End` from yfinance and stores in `call_datetime_utc` (with `call_source='yfinance'`). Calendar event description renders `Press release: <timing>` + `Conference call: <weekday Mon DD H:MM ET>` (split-day) or `Conference call: H:MM ET (same day)`. Calendar event itself anchors to the press-release date; the call line is descriptive context. Cross-check classifies "release/call split-day pattern" (yfinance call date matches Finnhub date but release date doesn't) as informational, not a true conflict. Calendar title for reported events: `<TICKER> Rpt'd Earnings` (compact form vs old `[REPORTED] X Earnings Release`).
- **Slack-reply resolution (`--check-replies`, v9).** When `SLACK_BOT_TOKEN`+`SLACK_CHANNEL_ID` are set, cross-check / unseen / urgent alerts post a summary header + one threaded parent message per row instead of one batched webhook message. Each thread parent advertises a small command grammar (`lock fh|yf|YYYY-MM-DD`, `confirm fh`, `wait`, `snooze Nd|Nw`, `ignore`, `reported`, `ir <url>`, `note <text>`, `help`, `status`); replying in a thread drives DB state via the `--check-replies` poller. State is tracked on the `events` row (`slack_thread_ts`, `slack_question_kind`, `slack_last_reply_ts`, `question_state`, `question_snooze_until`, `question_first_seen`). Webhook batched-message path stays as fallback when bot token is unset, but reply commands then have no effect. Parser: `slack_replies.py`. Web client: `slack_api.py`.

## Earnings calendar source: Finnhub + FMP merged (2026-06-04)

The earnings calendar is a **merge** of Finnhub + FMP (`fmp_client.py`,
orchestrated by `main._fetch_earnings_source`, used in `run()` and
`run_check_results`; `run_reconcile_calendar` stays Finnhub-only on purpose so
date arbitration is unchanged). Decided by a universe-wide bake-off
(`scripts/compare_providers.py`): FMP (already paid via Coverage Manager's
Starter plan) covers far more names per window (~+14 T1 / +70 T2 reporters,
nearly all WITH actuals) and is never behind on actuals (had actuals for 30
names Finnhub lacked incl. FIVE; reverse = 0). Date accuracy is a wash and FMP
carries MORE phantoms, so the policy is a merge, not a replacement. Per
(ticker, reporting-quarter): Finnhub-has-actuals → keep Finnhub, fill gaps from
FMP; Finnhub-no-actuals but FMP-has-actuals → use FMP's row (fixes the FIVE
lag); both-upcoming → keep Finnhub's date (date authority; cross-check
arbitrates conflicts); only-one-source → take it (breadth, mostly FMP). The
same-quarter phantom guard still collapses FMP's extra phantoms. `FMP_API_KEY`
unset or an FMP fetch failure → degrade to Finnhub-only, logged loudly (never
silent). Provider counts logged every run: `Earnings sources merged: Finnhub=X
FMP=Y -> Z`. Output normalized to Finnhub's event shape (+`source` tag).

## Source priority hierarchy (date verification)

When sources disagree on the press-release date, the agent's tiebreaker order:

1. **EDGAR 8-K Item 2.02 (post-hoc)** — authoritative SEC filing. Auto-corrects, and **locks only when corroborated by yfinance ±1d** (else surfaces for manual `--lock`). **Foreign-filer 6-K fallback (2026-06-13):** when the 8-K 2.02 path finds nothing (foreign private issuers furnish results on a 6-K with no item codes — ICLR-class), `edgar_client.find_results_6k()` looks for an earnings-looking 6-K via a `primaryDocument` filename heuristic (`is_likely_earnings_6k_doc`: positive earnings token like `6kq4`/`q425`/`earnings`/`results` AND no disqualifier like `non-reliance`/`conference`/`dividend`). The 6-K date is a weaker signal (no item code proves it's the results), so it flows through the **same yfinance ±1d corroboration gate** as the 8-K — auto-locks only when corroborated, else surfaced via `_alert_uncorroborated_edgar`; never locked on a 6-K alone. Wired into both `--cross-check` and the `--check-missed-results` backstop (both passes). Verified live: ICLR Q4 results `6-K` (`iconplc6kq425.htm`, 2026-05-27) detected where the 8-K path returns None.
   **The FY guide square goes one step further (board #654, 2026-10-18), and ONLY the square:** a results 6-K can carry a generic name (TSM: `tsm-20261015x6k.htm`, described "6-K"), which the filename heuristic rejects. `edgar_client.unlabelled_6ks` lists the window's 6-Ks that say nothing either way, and one is graded only if its DOCUMENT passes `looks_like_results_release`: a results headline (first substantive line) naming a fiscal period in either word order, no notice/scheduling words, no non-financial results (production, trial, voting, AGM), and a stated figure. Six Codex rounds; each tightened it. Date locking does NOT use this -- it keeps the filename rule plus yfinance corroboration, because a content guess is riskier where it moves a date.
2. **Web-search resolver (forward-looking, in `--cross-check`)** — the company's own announced date found via web search. Auto-locks ONLY on high-confidence company-source announcements matching an existing candidate; hints otherwise. (B1.5 above.)
3. **IR email alert (forward-looking, `--check-ir-emails`)** — company's own pre-announcement email. Auto-confirms + records Gmail URL.
4. **IR RSS feed (forward-looking, `--check-announcements`)** — company's own RSS. Auto-confirms + records URL.
5. **Finnhub + FMP merged calendar** — co-primary for upcoming events; Finnhub holds the date on shared names, FMP adds breadth + actuals.
6. **yfinance** — release-date validation + hour/call inference (fallback) + the EDGAR auto-lock corroborator.
7. **Manual `--lock`** — user override of last resort.

## Gotchas

- ⚠ **A revenue actual can be for a different period than its estimate** (board #661). The vendors attach no period: SNN's first half ($3,128.8M) against a quarterly $1,640M posted as a +90.8% beat on 2026-08-04. `surprise.rev_period_mismatch` refuses the pair when the estimate is >= $250M and the ratio is within 15% of 2, 3 or 4 (or 1/2, 1/3, 1/4); the size gate keeps a small launch quarter (CYTK 2.23x) a real beat. The #earnings card, the daily summary, season progress and earnings_review's card all call it and print "not compared" with a grey square. Measured 2026-11-01 over 1,733 rows: SNN, ARGX, UCB only. **Stock moves use `event_hour or event_hour_yf`**: an after-close print Finnhub left untimed (ALC, CP, NHP, SHMZF, OSSFF, DXCM, ENSG) was scored before-open, from the day before the news.
- ⚠ **A foreign Coverage Manager ticker can be a US company's symbol** (board #712). Finnhub, FMP and EDGAR answer a bare symbol for its US owner, so the events DB held Carlisle, United Community Banks, Medifast and Corvex prints under CSL, UCB, MED and MOVE (CSL Ltd, UCB SA, Medartis, Medacta), and earnings_review posted two wrong cards. `coverage.find_symbol_collisions` refuses a ticker when **all three** hold: CM lists it outside the US; SEC gives the symbol to another CIK (or CM has none); SEC's company name does not share CM's first word. `load_coverage` drops refused names (logged every run, kept in `coverage.LAST_SYMBOL_COLLISIONS`), and `run()` closes every row under them as `closed_reason='symbol_collision'`, at any date and even when reported, and deletes a future row's calendar event. The TickTick reconcile then completes the task. A US listing is never refused, because CM's own CIK can be wrong (DIA.MI). SEC unreadable with no cache means `None`: nothing is refused, closed or reopened that run, and an ERROR says so. earnings_review imports the same function (`doc_tracker.sec_collisions`). Measured 2026-10-29 over the 216 non-US CM rows: exactly those four.
  - **Refused names are still DATED, by their home listing (`home_listing.py`, JP 2026-10-29 "Do A").** Finnhub's free tier refuses `CSL.AX`/`UCB.BR`/`MED.SW`/`MOVE.SW` (403) and our FMP plan refuses them too (402). Yahoo answers all four, so the date comes from Yahoo by the home-exchange symbol (CM `Exchange` → suffix via `YAHOO_SUFFIX`). It is a single source and never company-confirmed. ⚠ **These dates are kept OUT of the events DB on purpose.** Results checks, consensus previews and the stock-move z act on a DB row by its bare ticker, and would fetch Carlisle again. The lane keeps its own state (`kv_store` `home_listing:<T>`), one calendar event per date (moved when Yahoo's date moves), and one UNDATED TickTick task per quarter list (the no-date-until-confirmed rule). Tier 3 gets neither. It publishes `exports/home_listing_dates.json`, which CI commits; when a lookup fails, the last known date is kept and marked `stale_since`. earnings_review's `doc_tracker.expected_dates` reads that export and skips closed DB rows. `run()` calls the lane right after `_close_symbol_collisions`; it never raises. Regressions: `test_home_listing.py`.
- **`fetch_earnings` skips single-day ranges** (`while start < end` — if `from == to`, loop never runs). `run_check_results` works around this by passing `target → target+1` and filtering client-side.
- **Slack has no native underline.** `notifications._underline()` uses U+0332 combining low line. Works in most clients; if it breaks, fall back to `*━━ Day ━━*`.
- **Gmail send is MCP-only.** CI cannot create Gmail drafts — `--weekly-digest` in CI just uploads `last_digest.html` as an artifact; email draft happens when a human Claude session runs the MCP `create_draft` tool.
- **`Other` sector catches uncategorized tickers** the user follows but hasn't assigned a formal sector to. These fall to Tier 3. (Previous "PA" code was retired in Coverage Manager schema v2 on 2026-04-17 — collapsed into "Other".)
- **TickTick list naming uses *reporting quarter*, not release-date quarter.** April releases land in `1Q26 Earnings - *`, not `2Q26`. `_reporting_quarter()` in `ticktick.py`.
- **TickTick lists consolidated to two per quarter (2026-05-07).** Tier 1 → `<RQ> Earnings - Positions/Researching` (**renamed 2026-10-21** from `<RQ> Earnings - Core Watchlist - Positions/Researching`, JP: *"lets not call it Core Watchlist since it's really just Positions/Researching"*; the 1Q26-4Q26 lists were renamed in TickTick the same day, and `earnings_review_coverage/seasons.py` accepts both names) (single list, was previously split into Portfolio + Researching + legacy Core Watchlist). Tier 2 → `<RQ> Earnings - HC Svcs & MedTech`. `position` argument on `_quarter_list_name()` is accepted for back-compat but ignored. New lists auto-create under the **Earnings** TickTick folder (`ticktick.EARNINGS_GROUP_ID` = `6ad8d3ee3cd5b51cb6a204b6`, JP 2026-10-21; override via `TICKTICK_EARNINGS_GROUP_ID`). The IR-signup lists pass `group_id=WORK_INVESTING_GROUP_ID` explicitly and stay in **Work - Investing**. An existing list is returned wherever it sits — `find_or_create_list` never moves one. Regressions: `test_ticktick_list_folder.py`.
- **The reconcile MOVES a task to the list its current tier maps to (2026-10-21).** A tier change mid-quarter (bought, added to Researching, a CM sector edit) used to strand the task in its old list for the rest of the season — the dedup below blocks recreation and nothing moved it. JP: *"I definitely want portfolio companies to show on the positions/research list"* (ISRG, ATEC, GRAL, KRC, VTR, NTRA were in HC Svcs). `reconcile_ticktick_tasks` now moves an open task into `_quarter_list_name(event_date, tier)` via `move_task`, only when that list already exists (never creates one), and points later writes in the same pass at the new list. `moved=` is in the summary line. Results cards gained a **Healthcare REITs** group and tasks a **`REIT`** tag (subsector `Healthcare Real Estate`), same day. Regressions: `test_list_routing_and_reit.py`, mutation-checked.
- **Cross-list dedup in `sync_ticktick_tasks`.** Before creating a task, scans every TickTick list whose name starts with `<RQ> Earnings` for an existing task with that ticker. If found anywhere, skips the create and backfills `events.ticktick_task_id` to the canonical task. Prevents same-ticker duplicates across the Tier 1 and Tier 2 lists. **Side-effect / known limitation:** when a ticker's tier changes mid-quarter (e.g. Tier 2 → Tier 1), the existing task stays in the old list and dedup blocks auto-recreation in the new tier's list. Acceptable: the next reporting quarter's sync will place it correctly. Slack diff alert (below) surfaces tier changes so the user can move tasks manually if needed mid-quarter.
- **Coverage-change diff alerting.** Daily sync (`run()` only — not the 3x/day reconcile) snapshots ticker→tier→position to `kv_store.coverage_snapshot` and diffs against the prior snapshot. Posts Tier 1/2 changes (added, removed, tier_changed, position_changed) to `#status-reports` via `_alert_coverage_changes_if_needed()` in `main.py`. Tier 3 churn is suppressed (universe-wide noise). First-run seeds the snapshot silently — no alert without a baseline. Snapshot was seeded 2026-05-07 with 1094 tickers (T1=50, T2=210, T3=834).
- **Coverage-collapse guard — the daily sync REFUSES a mass removal (added 2026-07-28).** `_assert_coverage_not_collapsed()` runs in `run()` right after `init_db()` and **before** `_alert_coverage_changes_if_needed()` (which re-baselines the snapshot). It diffs the same `kv_store.coverage_snapshot` and calls `coverage.detect_coverage_collapse()`; a tier that lost **>20% of its names AND ≥25 names** aborts the run with `SystemExit(1)` + a `:rotating_light:` post to `#status-reports`. **Deliberately a hard stop, not warn-and-proceed** — a whole-tier disappearance is always a broken exports read, never a universe edit. Exiting before the snapshot write preserves the last-good baseline so the guard stays armed instead of re-baselining onto the damage (that re-baselining is exactly why the 07-26 incident produced a second, mirror-image 197-name diff on 07-28). "Lost" counts a **demotion** (T2→T3) as well as a removal — a broken `universe_metadata.json` blanks sectors and collapses Tier 2 into Tier 3 with nothing technically "removed". Promotions never count. Both thresholds must trip: a percentage alone fires on a small tier, a count alone fires on a big legitimate Tier 3 prune. Applies in `--dry-run` / `--populate-db-only` too, because the snapshot write is not gated on dry-run. Override for a genuinely huge intentional edit: re-run once with `COVERAGE_ALLOW_MASS_REMOVAL=1` (operator action; never set it in CI). Reference incident: **2026-07-26** — CM commit `4640968` shipped `exports/universe.csv` with a UTF-8 BOM, `_read_universe_tickers` returned an EMPTY set, and 197 Tier 2 + 817 Tier 3 names fell out of coverage while the run stayed green; CM republished BOM-free (`3fc306b`) and the same 197 came back on 07-28. Tier 1 was untouched throughout because it derives from the position **JSON** files. The `utf-8-sig` fix (`1b5e4fe`) closes that one encoding hole; this guard closes the failure *class*. Regressions: `test_dedup.py::test_coverage_collapse_*` + `test_run_integration.py::test_run_refuses_to_sync_when_coverage_collapses`.
- **TickTick Open API does NOT support `groupId` updates on projects or `projectId` updates on tasks.** Both fields are silently stripped from POST bodies despite returning HTTP 200. Workarounds: folder moves go through the **TickTick MCP** (`update_project` with `group_id`) — verified 2026-10-21 by a fresh `list_projects` read after moving the five 3Q26/4Q26 lists into the Earnings folder — or the TickTick UI; task moves go through **`POST /open/v1/task/move`** (`ticktick.move_task`, verified live 2026-10-21 on ISRG — the Open API DOES have a move endpoint; it is only `projectId` in a task POST that is stripped) or the **TickTick MCP `move_task`**, both of which KEEP the task id, title, tags, dates, checklist items and body (verified 2026-10-21: all 157 tasks of the legacy `3Q26 Earnings - HC Svcs & MedTech` list -- 156 open + 1 completed -- merged into `3Q26 Earnings - HC Svcs, MedTech & Biopharma`, read back via `/project/{id}/data`, 233 open, no duplicate tickers; the emptied legacy list was archived, not deleted). No DB repointing is needed: the DB stores task ids, not list ids, and every reader scans all `<RQ> Earnings*` lists. Delete + recreate (which mints a new id) is only the fallback when the MCP is unavailable.
- **Idempotent result detection.** `run_check_results` skips events already marked `reported=1`. DB update happens *after* Slack post succeeds, so a Slack failure leaves records unmarked for the next run to retry.
- **Phantom/duplicate-listing clobber (fixed 2026-06-04).** Finnhub double-lists date-flapping names (e.g. ICLR after its accounting-delay): a real reported event WITH actuals (`2026-05-27 amc`) plus a phantom forward listing with NO actuals whose date flaps (`2026-06-06`→`2026-06-02`), both mapping to reporting-quarter `2026Q1`. The same-quarter cleanup `DELETE` in `upsert_event` was wiping the just-marked `reported=1` row when the phantom was (re)inserted, so the actuals re-posted on EVERY sync (ICON spam). Two guards: (1) `upsert_event`'s `DELETE ... WHERE quarter=? AND event_date != ?` now also requires `reported = 0` — a reported event's date doesn't move, so only no-actuals phantoms collide; (2) `run()` and `run_check_results` call `find_reported_event_for_quarter()` and skip any Finnhub entry whose quarter is already reported at a *different* date (kills phantom-reset and same-quarter dup double-posts; the latter also caused the TTAN/COO/DOCU "Actuals in" logged twice per run). Regression: `test_reported_row_survives_same_quarter_phantom_upsert`.
- **EDGAR results backstop (`--check-missed-results`, added 2026-06-04; hardened per code review same day).** Results detection runs on the Finnhub+FMP merge — but both are commercial aggregators that can lag or park an event on the wrong date, so a Tier 1/2 name can report and the agent stay silent (FIVE: reported 2026-06-03, Finnhub stuck at 2026-06-02 with no actuals — the merge fixed that case, but the failure mode persists for any name both providers miss). EDGAR is the independent, authoritative backstop. `run_edgar_results_fallback()` runs **two passes**: (1) **DB candidates** — Tier 1/2 events overdue (`event_date <= today`, within `_MISSED_RESULTS_LOOKBACK_DAYS=10`), `reported=0`, no actuals → probe `find_earnings_release_filing` for an 8-K 2.02; (2) **DB-independent Tier-1 blind sweep** — probe EVERY Tier-1 ticker's 8-K 2.02s over the last `_TIER1_SWEEP_DAYS=6` regardless of whether Finnhub created a DB row, flag any filing with no `find_reported_event_for_quarter` hit (catches names Finnhub never lists — the worst miss). Blind-sweep hits say "Finnhub never listed this event". Alert-only (figures still come from Finnhub later); dedup'd per ticker+quarter in `kv_store` (`missed_results_alerted:TICKER:QUARTER`). Wired into `post_earnings_check.yml` after the Finnhub sweeps. See `feedback_no_silent_failures.md`.
- **Safeguards must fail LOUD, not `continue-on-error` (2026-06-04 review fix).** The cross-check and missed-results backstop steps no longer use `continue-on-error` — that masked failures in exactly the "verify dates / don't miss" layer. `main._run_safeguard(label, fn)` wraps both dispatch calls: on exception it posts a context-rich `:warning: Safeguard degraded` alert to #status-reports (best-effort), then **re-raises** so the workflow step also fails and its `if: failure()` Slack fires. `SystemExit` (missing key/coverage) propagates without the degraded framing. Per-ticker yfinance flakiness is still swallowed inside `run_cross_check` (yf_missing counter), so only a systemic failure crashes.
- **EDGAR date corroboration gate before auto-LOCK (2026-06-04 review fix).** `_apply_edgar_auto_correction` is now only called when `_edgar_date_corroborated(edgar_date, yf_dates)` is True (EDGAR filing date within ±1d of a yfinance date). An 8-K 2.02 proves the company *reported*, but the filing date isn't a guaranteed proxy for the press-release date (8-Ks can be filed late), so an uncorroborated third date is surfaced via `_alert_uncorroborated_edgar` (deduped `edgar_uncorroborated_alerted:TICKER:DATE`, suggests `--lock TICKER:DATE`) instead of silently locking a possibly-wrong date. The UFPT case still auto-locks (EDGAR==yfinance release day).
- **`--dry-run` is NOT side-effect-free (clarified 2026-06-04).** It skips Calendar/TickTick/Slack writes and the `reported` flag, but DOES upsert events + estimate snapshots into SQLite — the daily/weekly CI jobs depend on this seeding. `--populate-db-only` is a self-documenting alias (folds to `dry_run=True` right after `parse_args`); the `weekly_digest.yml` + `post_earnings_check.yml` populate steps use it. `pip install -r requirements-dev.txt` for pytest.
- **`run()` shares `notify_results()` with `run_check_results`** — the 6 AM daily sync also posts Slack alerts when it detects overnight AMC actuals. Don't re-post from a separate path.
- **Stock-move deferral (added 2026-05-07).** `fetch_post_earnings_move` returns `None` when the comparison close hasn't posted yet — for AMC events that's close X+1, which only exists by the post_earnings_check 22:37 UTC sweep on day X+1 (NOT the same-day sweep at X 22:37 UTC, NOR the next-morning daily sync at X+1 11:13 UTC). `_should_defer_post()` (in `main.py`) holds the Slack post + `reported=1` flag back when move is None and event is ≤3 calendar days old; cap at 3 days covers Fri-AMC → Mon close. Both `run()` and `run_check_results` consult the helper. Crucially `run()` no longer marks `reported=True` in `--dry-run` mode (the populate step in `post_earnings_check.yml` was previously poisoning the well by silently flipping `reported=1` without posting). When deferral expires without ever computing a move (delisted ticker, yfinance broken), `_alert_move_unavailable()` posts a `:warning:` alert to `#status-reports` AND the inline line shows "Stock data unavailable ⚠️" — failures are visible, not silent. See `feedback_no_silent_fails.md` memory.
- **Results Slack layout (refactored 2026-05-07; subgroups expanded 2026-05-11; markers moved to line prefix 2026-05-18; ticker chip switched 2026-05-27; report-timing segment added 2026-06-20; Biopharma subgroup + legend + overflow 2026-08-26).** Mirrors the sigma-alert `#stock-price-alerts` pattern: top-level **tier headers** (Tier 1 / Tier 2 / Tier 3 with emoji + count), **mutually-exclusive subgroup** sub-headers within each tier (priority: Portfolio > Researching > Ready to Buy > Ready to Short > Following for Interest > Healthcare Services > MedTech > Large Pharma > Biopharma > Other), and a **compact one-line per ticker** with three per-metric color markers (EPS · Rev · Stock) at the **start** of the line so they align in a fixed column: `` 🟩 🟩 🟥  `AAPL` Apple · Thu Jun 18 AMC · call Fri 8:00 AM ET · EPS $X/$Y +Z% · Rev $A/$B +C% · Stock -M% (1d) ``. The **report-timing segment** (right after the name, PROJECT_IDEAS #531) shows when the company reported (`_fmt_date_safe` date) + the BMO/AMC/DMH/TBD session + — when `call_datetime_utc` is known — the conference-call timing as either `call same day H:MM AM/PM ET` or `call <Wkd> H:MM AM/PM ET` (the next-morning-vs-same-day distinction JP wanted). Renderers: `_fmt_results_timing()` + `_fmt_call_compact()` in `notifications.py`; `ResultRow.call_datetime_utc` populated at both construction sites in `main.py` (the `_record_actuals` sync path and `run_check_results`). Ticker is rendered as a backtick-monospace chip — matches the weekly digest convention (`_row_line`) and the cross-project standard (sigma-alert switched at the same time). Markers: `🟩` beat/up, `🟥` miss/down, `⬜` N/A (EPS/Rev), `⚠️` stock-data unavailable. Marker helpers in `notifications.py`: `_beat_marker()` for EPS/Rev, `_move_marker()` for stock. Subgroups are mutually exclusive (vs sigma-alert's duplicated). `ResultRow` carries `sector`, `subsector`, `position` (populated at construction sites in `main.py` from `coverage_map`). The five Position-derived subgroups all rank above sector-derived ones, so a Following-for-Interest ticker in Tech still renders under its Position label rather than "Other". `_short_company_name()` strips corporate suffixes for compactness. S&P 500 subgroup intentionally skipped — earnings_agent doesn't load the S&P universe.

  **Board #298, 2026-08-26 (parts 1 and 3 of the row; the guidance square is NOT built — see
  `PLAN_298.md`).** Three changes, plus four defects found in adversarial review that the
  447-test suite did not catch:

  - **`Biopharma` is now its own subgroup**, checked in `_results_subcategory()` **AFTER** the
    `Large Pharma` subsector check. That order is load-bearing: LLY is sector Biopharma /
    subsector Large Pharma, and #298 asked only that biopharma stop falling into "Other" — a
    sector-first check silently relocates every Large Pharma name.
  - **A legend** names the squares, generated from `_RESULT_MARKER_SLOTS` — the same tuple that
    renders the line, so the two cannot drift. Adding a 4th slot there makes it appear in both.
    It lives in the **first context block**: a crowded card spends its budget on results, so a
    legend appended last is the first thing squeezed off.
  - **`_results_tier_label()` reads `config`** instead of respelling the labels. It said "HC
    Services + MedTech" while `config.TIER_2_LABEL` had said "+ Core Biopharma" since
    2026-08-06, so the card could print a Biopharma subgroup under a header denying Biopharma
    existed.
  - **The card NEVER drops a row.** It used to `return` at `SLACK_MAX_BLOCKS` from inside the
    subgroup loop while both callers went on to mark every input row `reported=1` — omitted
    rows were never rendered again. Budget is now checked BEFORE committing a subgroup; a
    subgroup that does not fit renders its largest fitting prefix as `(K of N shown)` and the
    remainder becomes a compact "Also reported" ticker list. **All overflow counts are ROW
    counts, not deduped tickers** — the Finnhub/FMP merge permits duplicate rows, and counting
    tickers made the card state "+54 more not shown" over 55 unrendered rows.
  - `SLACK_MAX_BLOCKS` is now genuinely enforced (one 2,000-row subgroup produced **69** blocks
    against Slack's hard 50, failing the whole post), and `_chunk_result_section()` splits a
    line longer than the section budget rather than emitting an oversized block.
  - `build_results_fallback_text()` no longer counts a **missing** EPS as a beat — a
    revenue-only row read "1 beat, 0 miss on EPS" beside a ⬜ in the card.

  ⚠ **Regression tests here must be mutation-checked.** The first set passed against the
  pre-fix build. `test_results_legend_and_biopharma.py` now asserts a row-level accounting
  invariant (every input row rendered, named, or covered by an exact `+N more not shown`) and
  carries guard assertions that the fixture actually reaches the overflow path — two fixtures
  were silently vacuous before that.

- **DB artifact is shared across three workflows.** `daily_earnings_check`, `reconcile_calendar`, `post_earnings_check` all restore/upload the `earnings-db` artifact. They share the `concurrency: group: earnings-db-writer` setting so they serialize and don't clobber each other. `weekly_digest` doesn't persist the DB so it's not in the group.
- **An event can now close WITHOUT reporting — `closed_reason` (v13, 2026-08-07).** `reported = 0` was the entire definition of "still waiting to happen", which stops being true the moment the universe churns: a company that has been **acquired** can never report, so its event sits unreported forever. Measured 2026-08-06: **51 of 160** past-dated unreported rows belonged to tickers that had left coverage — APLS→Biogen, EXAS→Abbott, FOLD→BioMarin, CFLT→IBM, SEMR→Adobe — the oldest **98 days**. Nothing flagged them, because every alerting loop skips a ticker absent from `coverage_map`. That guard is right on its own terms (dead names would otherwise alert forever) but its side effect is that **leaving the universe stops the only lane that would notice.**
  - **`storage.OPEN_EVENT_SQL` is the ONE definition of open** (`reported = 0 AND closed_reason IS NULL`), and every query goes through it — main.py, ticktick.py, storage.py, consensus_preview.py, scripts/export_upcoming_events.py. A terminal state only *some* call sites honour is worse than none: the digest would drop a closed event while TickTick kept nagging about it. Same shape as portfolio_daily's two account rosters, where editing one was a silent half-fix. `test_no_query_filters_on_a_bare_reported_flag` scans the live source so a query added later cannot skip it — **and it must match `COALESCE(reported, 0) = 0` too**, which is what the first draft of that scan missed: three real queries were written that way and a literal `reported = 0` search walks straight past them.
  - `reported` keeps its exact meaning ("the numbers came out"). `closed_reason` is a separate, nullable terminal state, so nothing that reads `reported` changes.
  - **The terminal state reaches TickTick and Slack, but NOT Google Calendar yet — a known, deliberate gap.** TickTick: the reconcile **sees** closed rows and **completes** their task (never deletes — the tick is the durable record, and a deleted task gets recreated by the next sync as though nothing happened). ⚠ **Do not "fix" that by filtering closed rows out of the reconcile — that was tried and it is worse than no filter at all**, because an already-created task is then never completed, never cleared, never retitled; it just stays overdue nagging about a company that no longer exists. The **creation** query in `main.py` is the one that must not see them. Slack: `list_open_questions` filters the terminal state, because a late `lock <date>` reply otherwise reaches `_apply_edgar_auto_correction`, which moves the calendar entry and **inserts a replacement row** (default `closed_reason = NULL`) before deleting the closed one — resurrecting the event, date-locked, possibly at a future date. **Calendar is the gap:** a closed event's calendar entry still renders as an ordinary "Earnings Release / Date passed (results pending)", so the documented source of truth for *published* state keeps asserting pending. Left unbuilt on purpose — every calendar mutation goes through the create-first `_move_calendar_event` chokepoint and the events in question are past-dated history, so the fix is low-harm and non-trivial in equal measure. Fix it when a *future*-dated close becomes possible, which today it is not.
  - **`close_departed_events` only touches STRICTLY past-dated rows with no actuals** (`event_date < today`, not `<=` — the sync runs at 6/7 AM and 2/3 PM ET, when a BMO name's actuals may not be in and an AMC name has not reported at all, so `<=` would terminally close a live same-day event; on the real database that is the difference between 54 and 53 closed), and **refuses an empty coverage set**. A ticker can leave the universe for reasons unrelated to the company ending (a Position change, a tier edit, a sector reclassification), so a *future* event on such a name may be perfectly real. And an empty universe means the exports read failed — closing every open event on that basis is a silent mass deletion of workflow state, the 2026-07-26 BOM incident all over again. It is wired into `run()` **after** `_assert_coverage_not_collapsed`, so a broken read aborts before it can do damage.
- **`events.tier` is re-derived from coverage every run — `restamp_tiers_from_coverage` (2026-08-12).** `tier` is stamped by `upsert_event`, which only touches a row when a provider re-emits that ticker+date in the fetch window. Providers re-emit an unpredictable subset each run (**123 of ~850** in-window rows on 2026-08-11), so a row whose date is already settled can carry a classification from months ago while coverage says otherwise. Every consumer gates on `tier <= 2`, so a row frozen at 3 is invisible to TickTick, the calendar, digest detail, cross-check and the consensus preview — and nothing reports it, because the row looks fine. Measured the day CM flagged 31 large-cap biopharma names `Core=Y`: **37 open 3Q26 rows** (LLY, AMGN, GILD, VRTX, ARGX, BBIO…) at tier 3 with no task and no path to one. **FUTURE-dated rows only** (`event_date >= today`), and that bound is load-bearing both ways: forward is where a stale tier still costs a task/calendar entry/alert, and restamping backwards would both silently restate finished seasons (`compute_season_stats` counts `quarter = ? AND tier <= 2`) and *demote* past rows — 3 of them on the 2026-08-12 snapshot (CAT, CVNA, ACVA), the last with a live TickTick task the reconcile would then stop seeing, stranding it overdue forever. Skips closed rows; **refuses an empty coverage map** (a failed read would otherwise demote the universe out of Tier 1/2 — the 2026-07-26 BOM blast radius via a different mechanism); ignores tickers absent from the map (`close_departed_events` owns that case and *closes* rather than demotes). Wired into `run()` **after** `_assert_coverage_not_collapsed` and **before** the TickTick creation query — both orderings pinned by source-scanning tests, because a row promoted here must get its task in the same run. Regressions: `test_held_names_are_tier_1.py`.
- **Schema is at v14.** `storage.py CURRENT_SCHEMA_VERSION=14`. Migrations are non-destructive. Fresh-DB `CREATE TABLE` duplicates v2–v12 columns; when adding a column, update both the migration and the fresh-DB statement. The `test_fresh_db_schema_matches_migration_path` test in `test_dedup.py` enforces this invariant. Column history: v3=`unseen_run_count`, v4=`date_locked`, v5=`last_xcheck_yf_dates`, v6=`date_confirmed`, v7=backfill for v6, v8=`announcement_url`, v9=`slack_thread_ts` + `slack_question_kind` + `slack_last_reply_ts` + `question_state` + `question_snooze_until` + `question_first_seen` + `kv_store` table, v10=`slack_channel_id`, v11=`event_hour_yf` (yfinance-inferred hour), v12=`call_datetime_utc`+`call_source` (conference-call timestamp), v13=`closed_reason`+`closed_at` (terminal state for events that can never report), v14=`consensus_snapshot` TABLE (pre-print FY Street consensus, board #298 Phase A — a new table, so its one `CREATE TABLE` in `_MIGRATIONS[14]` is also what the fresh-DB path runs; `test_consensus_snapshot.py::test_schema_v14_fresh_and_migrated_paths_agree`).
- **SEC EDGAR requires contact info in User-Agent.** Default in `config.py` is `"earnings-agent (jroypeterson@gmail.com)"`. Override via `SEC_EDGAR_USER_AGENT` env var. SEC returns HTTP 403/malformed responses to generic User-Agents. Rate-limited self-throttle (~8 req/s) to stay under the 10 req/s ceiling.
- **`.ticker_cik_cache.json`** is a local 30-day cache of SEC's ticker→CIK mapping (800KB blob). Gitignored.
- **`ir_feeds.json` is empty by default.** Aggregator RSS testing showed Seeking Alpha / Nasdaq / Business Wire / PR Newswire do NOT carry company IR press releases (only analyst commentary). So `--check-announcements` silently skips any ticker without an explicit per-company IR RSS URL. To use: populate `ir_feeds.json` with `{"TICKER": "https://ir.example.com/rss"}` entries, or reply `ir <url>` in a question thread (writes to `kv_store.ir_feed:TICKER` which `_load_ir_feeds()` overlays on top of the JSON).
- **Calendar artifact persistence + branch scoping — `scripts/ci_restore_db_artifact.sh` (2026-09-08).** All four restoring workflows call one script that asks the artifacts API for `earnings-db`, takes the **newest unexpired artifact on main by `created_at`**, and downloads it by id. Selection is deterministic: there is no run enumeration and therefore nothing to select wrongly. Upload stays guarded by `if: github.ref == 'refs/heads/main'`, and `EA_DB_BOOTSTRAPPED=true` still makes a missing artifact post-bootstrap a Slack alert + workflow failure rather than a silent fresh-DB run.
  - **It replaced `dawidd6/action-download-artifact@v6`, which was picking stale artifacts.** That action chose by ENUMERATING RUNS (`search_artifacts` + `workflow_search` + `workflow_conclusion: success`), a heuristic over a paged cross-workflow run list. Measured 2026-09-08 across the twelve most recent runs of the four workflows: **two restored a stale artifact.** `reconcile_calendar` run `34259752925` restored a 2026-09-05 snapshot, skipping one from 2026-09-08 15:06, and re-uploaded it as the newest `earnings-db` — so the next daily run restored a database 3.6 days old in good faith. Content lost against the skipped artifact: events 2987→2980, `eps_actual` 1744→1740, `reported` 1752→1748, `kv_store` 70→69. Same mechanism as the 28-day August rollback, still live, just smaller. `actions/download-artifact@v4` remains unusable here (same-run artifacts only).
  - **The two-step restore+retry pair is gone**; the script retries the listing and the download itself, verifies the SQLite file (`quick_check`, `events` present and non-empty) BEFORE overwriting the working copy, and **distinguishes an unreachable API from an absent artifact** — conflating them is what turns an outage into a fresh-DB run. No `continue-on-error`.
  - **Selection is by upload time on purpose; CONTENT is `ci_db_rollback_guard.sh`'s job.** Two layers, two signals: this script guarantees "newest", the guard adjudicates "good" (and still ranks self-heal candidates by accumulated actuals, never by upload time). `EA_DB_RESTORE_ARTIFACT_ID` stays owned by the guard alone.
  - **The guard gained a season-independent staleness check at the same time**, because its original trigger could not see this. Past-due-events-without-actuals is season dependent: on 2026-09-08, off-season, the rolled-back database measured **2** against a threshold of 40 and the guard correctly reported "healthy". ~~The new check refuses a database whose newest `events.updated_at` is more than `EA_DB_MAX_CONTENT_AGE_HOURS` (default 24) old.~~ **SUPERSEDED 2026-09-14 (`40d4b85`): that age check became the outage** (it ran before the write, so once tripped nothing could advance the watermark — 3 days down between seasons). The guard now asks whether any recent artifact holds MORE accumulated actuals than the copy about to be written (actuals only accumulate, so a decrease is a rollback; tolerance 0), heals and continues rather than failing, and logs content age as **advisory only**. Measured over the 30 most recent artifacts, the gap between upload time and content watermark was ≤0.01h for runs that write events, 0.4–4.96h for runs that only restore and re-upload, and **89.53h** for the rolled-back one — so 24h sits ~4.8x above the largest legitimate gap and ~3.7x below the defect.
  - **Regressions: `test_ci_db_restore.py`** (8 tests, `gh` stubbed on PATH so they run offline). The selection tests feed the listing **oldest-first** deliberately — a selector that trusts API ordering fails them. All five mutations were checked: dropping the sort, reversing it, dropping the expired filter, dropping the branch filter, and removing the staleness check each fail at least one test. ⚠ The first version of these tests skipped five of eight silently because it shelled out to `jq`, which is not on PATH on this machine; the filtering and sorting were moved out of the `gh --jq` program into the shell **so that they could be tested at all**, and the stub now emits the flat projection instead. `gh api` has no `--arg`; `--raw-field` looks like the answer and is not (it turns the call into a POST, and returned `{"message":"Not Found"}` against the live API).
- **Calendar lives in floridabusinessman@gmail.com now (migrated 2026-05-28).** `GOOGLE_CALENDAR_ID` points at the dedicated "Earnings Calendar" (`9e8a2c3d...@group.calendar.google.com`), split off the legacy shared `4pun7683...` calendar (which earnings_agent + analyst-days both used). Auth is unchanged (service account `earnings-agent@earnings-agent-486621.iam.gserviceaccount.com`, shared into the calendar). The old `4pun7683` calendar retains only the user's manual personal events. Updated in `.env` AND the GH Actions `GOOGLE_CALENDAR_ID` secret. See `scripts/migrate_calendar.py` (one-off `events.move` migration; note `events.move` PRESERVES event id but STRIPS extendedProperties) + `scripts/restamp_calendar_props.py` (re-stamps the props the move dropped).
- **Position calendar — a one-way MIRROR, not a second writer (2026-10-18).** JP made a separate calendar ("Ernings- Port, Rsching-Ready to Buy/Sell", secret `GOOGLE_POSITION_CALENDAR_ID`, `88fe877d...@group.calendar.google.com`, America/New_York) for Portfolio / Researching / Ready to Buy / Ready to Short, and renamed the main one "Ernings - Core (ex-Port,Rsch,RTB/S)". **Interim state: those names are DUPLICATED on both** (JP: fine for now). `position_calendar_mirror.py` runs after the last calendar write in daily / reconcile / post-earnings (`continue-on-error` + its own Slack alert, so it never blocks the DB save). It copies `earningsAgent=true` events for Position tickers, keyed `mirrorOf=<source event id>`, and deletes mirrors whose source or Position membership is gone — the DB never learns mirrors exist, so no `main.py` path changed. **Tier-3 Researching names (no `Core=Y`) are never on the main calendar**, so the mirror renders those from the DB via `calendar_sync.build_event_body` (`mirrorOf=db:TICKER:QUARTER`), only when the DB's `last_sync_completed` heartbeat is ≤4d old; when skipped, `db:` mirrors are left alone, never deleted. Guards: empty Position lists or an empty source listing abort with no writes; deletes above max(10, 50% of mirrors) are refused unless `--allow-mass-delete`. Start/end are compared as INSTANTS (the two calendars differ in timezone — the `_wall_clock_et` trap again). Source-calendar duplicates collapse to one per ticker+ET day. `python position_calendar_mirror.py --dry-run`. The end state (Position names ONLY on this calendar) is a separate board row.
- **Calendar timezone matters for drift detection.** The new calendars default to **UTC**; the legacy one was `America/New_York`. The Calendar API normalizes returned `start.dateTime` to the calendar's default tz, so a 07:00-ET (bmo) event on a UTC calendar comes back as `...T11:00:00Z`. `calendar_event_drift_kind` previously sliced `dateTime[11:16]` assuming ET → read "11:00" ≠ "07:00" → perpetual false "shape" drift → `--refresh-descriptions` delete+recreated ~90 timed events EVERY run (churn observed 140→64→96/run). Fixed via `_wall_clock_et()` in `calendar_sync.py` (converts to ET before comparing) — now TZ-agnostic. The service account is only a writer ("make changes to events"), so it CANNOT change a calendar's timezone (`calendars().patch` → 403); only the calendar owner (floridabusinessman, in the UI) can. Don't rely on being able to set it programmatically.
- **`run_refresh_descriptions` must persist the recreated event id.** On "shape" drift it recreates via `_move_calendar_event` (create-first) and repoints `events.gcal_id` to the new event (mirrors the main-sync recreate path); on a create failure (`created=False`) it skips the DB update and retries next run. Earlier it discarded the id, leaving the DB pointing at the deleted event → next sync recreated it → next refresh re-drifted: a self-sustaining churn that multiplied dupes for date-flapping tickers (ICLR). `python main.py --cleanup` is the dedup remedy (keeps newest-tagged per ticker|date).
- **Watchdog workflow** (`.github/workflows/watchdog.yml`) runs 3x/day at off-peak minutes (13:37/17:37/21:37 UTC). **Schedule-aware** (2026-06-05): instead of a flat "last success < N hours" (which couldn't distinguish a skipped Friday weekday run from a normal weekend gap → a Fri-evening miss wouldn't alert until Mon), it computes each workflow's most-recent EXPECTED trigger from its cadence (`daily@11` / `weekday@20` / `weekday@22` / `sun@16`, latest trigger hour UTC) and alerts to `#status-reports` when no success has landed since that trigger + a grace window (6/6/5/24h). This guarantees a within-~24h alert for any skipped weekday run while never false-alarming on weekends (no weekend trigger exists to be "missed"). Auto-dispatches recovery via `gh workflow run`; per-workflow recent-failure window guards against dispatch-loops on broken (vs skipped) workflows. `most_recent_trigger()` bash helper does the cadence math.
- **Cron offsets.** All crons moved off `:00` (worst window for GitHub Actions delays/skips). Daily: 11:13/19:23 UTC. Reconcile: 14:09/17:09/20:09 UTC. Post-earnings: 22:37 UTC. Weekly digest: 16:43 UTC Sun. Watchdog: 13:37/17:37/21:37 UTC.
- **Task facets are TAGS, not title text — sector, Position, and `Reported` (2026-08-12).** JP: *"lets tag entries as portfolio or researching so I can sort by that"* and *"Instead of having [Reported] at the front as a text lets just add it as a tag that the stock has reported."* `mark_task_reported` no longer prefixes the title; it attaches `REPORTED_TAG`. `position_tag()` covers **all five** Position values, not just the two JP named — `Ready to Buy` / `Ready to Short` share the Core Watchlist list with Portfolio and Researching, so tagging only two would leave untagged rows in the middle of the sort he asked for. Tags are always **ensured (merged), never assigned**: `update_task_content(ensure_tags=[...])` merges against the just-read task, because `main.py`'s `notify_results` calls `mark_task_reported` with no tags at all and an assignment would strip sector+Position off every task that path touches.
  - **⚠ TickTick LOWERCASES tags.** Probe-verified 2026-08-12: POSTing `tags: ["MixedCase", "Portfolio"]` reads back `["portfolio", "mixedcase"]`. (An earlier note in this file claimed tags were "case-preserved" — that was wrong.) `_merge_tags` compares case-insensitively; a case-sensitive check would find `Portfolio` "missing" from `['portfolio']` on every one of the 3x/day reconcile passes and rewrite every managed task forever. It also dedupes **within its own arguments** — `mark_task_reported` appends `REPORTED_TAG` to a list the reconcile may already have put it in, which produced `['Reported', 'Healthcare Services', 'Reported']` until a test caught it.
  - **Legacy `[REPORTED] ` titles migrate lazily and idempotently.** `task_is_reported()` reads the tag OR the legacy prefix — the fallback matters: without it a pre-2026-08-12 task takes the mark-reported branch, which rewrites the body and re-counts it as newly reported on every pass. With it, the task falls to the cheap title-repair branch, where the clean title is now the expected form, so one write strips the prefix and adds the tag together. `_ticker_from_task_title` still strips the prefix.
  - **The reconcile only reaches its window** (14d back / 45d forward, `tier <= 2`, row present in DB), so a convention change needs a sweep: `scripts/migrate_ticktick_tags.py` (default `--quarters 2Q26,3Q26`; one POST per task rather than `update_task_content`'s read-then-write, which halves the call cost and doubles the safe pace). Measured before the sweep: **224** tasks still prefixed, **0 of 1209** tagged. Older lists are deliberately left alone — they carry no prefix at all, so they are internally consistent.
- **Classification + review-type tags are a MANAGED pair, and the write is HELD behind a switch (board #800, 2026-12-28).** JP 2026-12-14: *"add these tags to the earnings list you keep in TickTick as well so I can filter based on holding type and review type."* Input: Coverage Manager's `exports/earnings_classification.json` (schema 1). `classification_tags.py` is the one place that holds the mapping, reads the export and converges a tag list.
  - **Vocabulary (JP may rename; edit the two dicts and nothing else).** Holding type: `Holding New`, `Holding Known`, `Active Research`, `Bellwether`, `Coverage New`, `Coverage Familiar`. Review type: `Review Clean the Plate`, `Review Sampling or Scarf`, `Review Scarf`, `Review Sampling`, `Review Critic`. Letters and spaces only (the set already proven live; "Critic's" would be the first apostrophe). The researching class is NOT `Researching`: that is the Position tag, and `earnings_review_coverage/seasons.py` reads Position and `reported` by exact lowercased match. ⚠ A rename leaves the OLD tag on every task, because removal is by vocabulary: keep the old name in the vocabulary for one sweep, or strip it by hand.
  - **Unlike sector / Position / `Reported`, this pair is REPLACED, not ensured.** A classification changes (a name bought moves from `Coverage New` to `Holding New`), so the stale tag comes off in the same write. Only tags in the vocabulary are ever removed, by exact match, never by prefix. `ticktick._tags_after` does both operations and is used for change detection AND the write.
  - **Unknown is not a classification.** Export missing, unreadable, wrong `schema_version`, ticker absent, or wording not in the vocabulary: the task's existing pair is left exactly as it is, nothing invented, and the count is reported (`class_tags_unclassified`; tickers named when the export itself is fine). `classification_tags.load()` never raises. An ABSENT export is INFO and never an error: CI reads Coverage Manager from its remote, so absent is the state production starts in.
  - **Two gates on the write: a usable export AND `EARNINGS_CLASS_TAGS=1`** (repo variable, mapped into the daily sync step and the reconcile step; exactly `"1"`). Off, the reconcile logs `HELD ... would set` per task and a summary, and writes none of it, so the held state shows in every run's log. On: `gh variable set EARNINGS_CLASS_TAGS --body 1`. Off: `gh variable delete EARNINGS_CLASS_TAGS`. `test_classification_tags.py` pins that no workflow carries a literal value and no code sets it.
  - **The reconcile only reaches its window**, so `scripts/apply_class_tags.py` sweeps whole quarter lists. Dry run is the DEFAULT (it replaces `requests.post` with a refusal); `--apply` writes; `--json` saves the counts. It refuses `--apply` without a usable export. Completed tasks are never tagged (`/project/{id}/data` does not even return them).
  - Regressions: `test_classification_tags.py` (65 tests; 22 mutations each killed, including the lowercase round trip through the real reconcile).

- **The one-day move rides in the TITLE, and the reconcile must not strip it (board #297, 2026-09-08).** JP: *"Append the stock's one-day post-earnings move to the end of the TickTick entry header ... The size of the move is how JP decides which calls are worth reading."* It already went into the task BODY (`Stock reaction: +5.2%`), which requires opening the task — a title is what is visible in the list. `build_task_title(..., move_pct=)` appends ` +5.2%`; `mark_task_reported` passes it through.
  - ⛑ **THE MOVE IS IN NO DATABASE COLUMN.** It is computed live from yfinance when the result lands (`main.py` passes `r.move.move_pct`); `events` has 36 columns and none of them is a move. So `reconcile_ticktick_tasks` — which runs 3x a day off the DB and deliberately touches no price feed — **cannot rebuild a title carrying one**.
  - That is why `strip_move_suffix` / `move_suffix_of` exist. The reconcile compares titles with the suffix stripped and **carries the suffix across any rewrite**. Without both halves every reported task reads as title-stale, the reconcile writes the move back off, the next result run puts it back, and the two fight for ever at three writes a day — silently.
  - **An unconfirmed row never carries a move**, for the same reason it never carries a date. **`+0.0%` is emitted rather than omitted**: a rounded-away move is a measurement, and "no move recorded" is a different fact.
  - ⚠ **A format the stripper cannot parse is permanent churn**, so the round trip is parametrised over every shape the builder emits. Mutation-checked: deleting the preservation left **all 498 other tests green** — only `test_ticktick_reconcile.py::test_the_reconcile_does_not_strip_the_move_from_a_reported_title`, which drives the real reconcile, catches it. Testing the two helpers proved nothing about the caller.

- **TickTick single-task GET is DEAD — read via `/project/{id}/data` (2026-07-22).** `GET /open/v1/task/{projectId}/{taskId}` returns HTTP 404 for every task, even with ids straight from the list endpoint (verified 8/8). The ONLY reliable read is `GET /open/v1/project/{id}/data` -> `.tasks[]`. `ticktick._find_task_in_project()` routes all task reads through it. Never call the single-task GET in new code.
- **TickTick date moves need BOTH `startDate` AND `dueDate` (2026-07-22).** The server snaps `dueDate` back to `startDate`, so writing `dueDate` alone silently reverts within ~a minute. `update_task_content(new_date=...)` sets both. This is why the original UNH date fix bounced back to the stale projection.
- **`--reconcile-ticktick` — TickTick tasks are a projection of DB truth (2026-07-22, committed `3324f47`; CI writes enabled 2026-07-24).** `sync_ticktick_tasks` only CREATES tasks and never edits, so a name whose projected date was wrong (or whose task pointer was destroyed by `upsert_event`'s same-quarter DELETE) drifted forever — the UNH 2Q26 failure (reported Jul 16, task stuck "Jul 27", never `[REPORTED]`). Three-part fix: `upsert_event` carries `ticktick_task_id` across the same-quarter DELETE (keeping the `reported=0` guard — ICLR); `notify_results` falls back to `find_task_pointer_for_quarter` + logs a WARNING; `reconcile_ticktick_tasks(conn, today)` is the durable idempotent backstop — keyed on (ticker, reporting-quarter), task identity from a live per-quarter list scan, corrects title+dates for CONFIRMED rows and strips dates from UNCONFIRMED ones (never body pre-report — see the `date_confirmed` safeguard bullet for the no-date-until-confirmed rule), marks reported rows `[REPORTED]`, never touches a completed (`status==2`) task. **Staleness guard (REWORKED 2026-09-17):** refuses to run if the `last_sync_completed` heartbeat in `kv_store` is >4d old (a frozen DB would revert correct dates). It used to key on the newest unreported-target `updated_at`, and that is the wrong question: `updated_at` moves only when a row's DATA changes, so between seasons the correct, unchanging October rows age while the DB is refreshed daily — the guard cannot tell *the sync ran and found nothing to change* from *this DB is frozen*. It blocked the reconcile for four days (2026-09-14..09-17) over 110 in-window rows newest-stamped 2026-09-10, with the database as a whole written 2026-09-16. `storage.mark_sync_completed` stamps the heartbeat at the end of `run()`, **gated on a non-empty fetch** so an upstream outage cannot forge freshness. A DB with no heartbeat falls back to the old row check, so a pre-2026-09-17 artifact is still caught. Mutation-checked four ways (ignore the heartbeat / don't abort on a stale one / drop the fallback / stamp unconditionally), each killing exactly one test; a per-row stale skip guards confirmed rows' date pushes — **since 2026-10-21 "stale" means `unseen_run_count >= config.UNSEEN_STALE_RUNS` (the providers stopped listing the event), NOT an old `updated_at`.** `updated_at` moves only when a row's data CHANGES (the sync skips an unchanged re-listed event without writing), so the old check aged settled, company-confirmed dates into "stale" and never pushed them: BSX moved to Oct 28 on Aug 28, entered the 45-day window already >4 days old, and its task sat on Oct 20 — 89 of 282 rows skipped that day (also CHCT, RPD, HUM). Locked and reported rows stay exempt (the counter climbs on a lock). Beyond the counter's 30-day horizon a row is treated as fresh by construction; the upgrade path if that bites is a `last_seen_at` column. Each skip is now logged by ticker. Regressions: `test_reconcile_unseen_staleness.py` (incl. a sync→reconcile seam test), mutation-checked four ways. Earlier text, kept for history: (unconfirmed rows are date-stripped regardless of freshness — removal pushes nothing untrusted; ENSG 2Q26: Finnhub stopped returning the name 2026-06-22 and its task froze at an unmarked, wrong "Jul 22"). Manual: `python main.py --reconcile-ticktick --dry-run`.

- **TickTick review checklist (JP 2026-07-24, reshaped 2026-07-28).** Every managed earnings task carries JP's review checklist as TickTick checklist sub-items (the Open API `items` array) — `SUBTASK_TITLES` in `ticktick.py`. **One checklist, identical for every company, and everything on it is tickable.** JP 2026-07-28: *"Why does review checklist not include all 6 items? Lets have it include all of those things. Read transcript is the same thing as 'earnings call' so get rid of 'earnings call'. Move Press release up and also 10-Q. into the review checklist for all companies."* Until then a card carried TWO half-checklists: three real sub-items (Earnings call / Press release / 10-Q) plus three more that were only **markdown text inside the body**, so they rendered as checkboxes but could not be ticked. His "6 items" is the six checkboxes visible on that ELV card; the Earnings-call dedup he asks for in the same sentence collapses them to **five**: `Press release`, `10-Q`, `Read transcript`, `Review company documents / IR materials`, `Read sell-side take`. That order is his ("Move Press release up and also 10-Q") and is also exactly what a legacy task converges to under retire-then-append, so no task needs its items resequenced. **`build_task_content` no longer emits a Review-checklist block** — only the two Tier-1-specific lines remain in the body, under their own `Tier 1 follow-ups:` header, because the items array is uniform across tiers and the reconcile loop has no tier in scope. `create_task` includes the items from birth; `reconcile_ticktick_tasks` converges legacy tasks idempotently (`items_added` stat) via `_merge_subtasks`: case-insensitive, surviving items pass through with ids/ticked status intact, returns None (no write) when already correct. **`RETIRED_SUBTASK_TITLES` is the one exception to append-only** — `Earnings call` is dropped, and a TICKED one hands its tick to `Read transcript` (its successor) rather than silently destroying recorded work. Probe-verified live 2026-07-24: the Open API `items` array round-trips on create and via `/project/{id}/data`; a full-object POST to `/task/{taskId}` replaces the items array wholesale (so always send existing + appended); a TEXT task upgrades to CHECKLIST kind with `content` preserved. **CHECKLIST-kind rendering caveat:** the UI's visible note for a checklist task is `desc`, not `content` — `update_task_content` therefore mirrors the body into `desc` whenever the task has items (a fresh `new_content` rewrite wins; else an empty desc is backfilled from content). Rollout: `--reconcile-ticktick --dry-run` on 2026-07-28 showed `items_added=242, errors=0` with no extra date/title churn; the daily CI reconcile (writes enabled) applies it.

## Same-day narrative summaries (`--daily-summary`, `daily_summary.py`, added 2026-07-20)

JP (board row #22, 2026-07-16): *"For any earnings reported on a given day that are in JP's coverage, produce a summary as soon as possible in a standard format."*

**This is NOT `--check-results` and must not be merged into it.** `--check-results` posts the *numbers* (EPS/rev beat-miss + stock move). `--daily-summary` answers what the numbers don't: **what the quarter actually said.** Deliberately separate cards with separate failure modes.

- **Source = the company's own earnings press release** from SEC EDGAR: 8-K Item 2.02 -> `EX-99.*` exhibit -> HTML->text (`edgar_client.fetch_release_document()`). Free, no metered quota. NOT the transcript (the call may still be in progress same-day; the 8-K is filed with the release).
- **Exhibit discovery reads `{accession}-index-headers.html`**, NOT the directory `index.json` (whose `type` field is a MIME/icon hint, not the EX-99.1 document type). Load-bearing — proven by the earnings_kpi Phase-0 spike. Fallback: the multi-MB full-submission `.txt`, only when the headers file is unusable.
- **Exhibit ranking** (`_rank_release_exhibit`): EX-99.1 wins on type; supplements/slides sink below a plain release; a candidate under `_MIN_RELEASE_CHARS`=1200 is a cover page — try the next one.
- **Two-layer summary so the card degrades gracefully:** guidance = deterministic regex (forward period AND guidance verb, minus boilerplate; revision beats reaffirmation — no LLM, no key needed); "what moved the story" = LLM (`build_narrative`, claude-sonnet-4-6; told the reader ALREADY has the beat/miss). `narrator` injectable so the renderer runs offline with zero API spend.
- **`_reflow()` is a correctness fix, not cosmetic:** superscript footnote markers split sentences across lines, making guidance invisible to the extractor (ELV's 2026-07-15 adj-EPS raise was missed until reflow); the highlights block then needs `_BULLET_SPLIT` or it becomes one 900-char discarded "sentence". Both regression-tested.
- **`collect_day` sorts by `(tier, subgroup, ticker)`** — the renderers emit a header on each `(tier, subgroup)` change (live dup-header bug 2026-07-15 otherwise).
- **A name with NULL actuals is NOT dropped** — the 8-K is filed hours before the aggregators post actuals; the narrative half routinely lands first.
- **No silent failures:** every degradation renders on the card (`SummaryRow.degradations`); `run_daily_summary` logs an ERROR when EDGAR failed AND zero releases came back on a day with reporters. ⚠ Known gap (PROJECT_IDEAS 2026-07-23): that path still exits 0 and posts a normal-looking card — filed for an explicit degraded banner + non-zero exit.
- **Manual test (zero metered spend):** `python main.py --daily-summary --date 2026-07-15 --no-llm --dry-run`. Live-verified ELV/ABT/JNJ/NFLX 4/4.
- **Known duplication:** `earnings_kpi/src/earnings_kpi/{edgar,exhibits}.py` implements the same exhibit fetch/parse; promote to `_shared/` if a third consumer appears.
- **Not yet scheduled** — channel/time decision pending.

## Portfolio season progress + Sunday forward calendar (`season_progress.py`, `season_render.py`, 2026-08-09)

JP: *"During earnings season I want an earnings progress printed so I know which of my
companies have reported ... and what the stock reaction was after earnings. This is going to
be a way I think about triaging. And then a calendar of forward-looking earnings posted every
Sunday."*

```
python main.py --season-progress --dry-run --date 2026-08-09      # weekday card
python main.py --season-progress --forward-calendar --dry-run     # the Sunday card
python main.py --season-progress --force                          # full standings on demand
```

**Scope = Position in {Portfolio, Researching}** (67 names). JP chose it over Portfolio-only
(33) and all five lists (85), because a name being researched is one whose print IS the
trigger to look.

**It must run in CI and cannot run locally.** `earnings_events.db` is **gitignored** and exists
only as the Actions artifact, so no `git pull` can freshen a local clone — unlike every other
cross-project artifact in the fleet. Measured 2026-08-09 on one 7-day window, the stale local
copy was missing **167 of 467** events and had **54 on the wrong date**. Any local consumer of
this DB is wrong by construction.

**The watermark settles on the REACTION, not on first sighting** — this is the non-obvious
part and getting it wrong ships a permanently invisible column. An AMC print flips at 18:37
UTC and this card runs at 23:07; its reaction is the *next* session's close, which does not
exist yet. Under a first-sighting watermark the name is marked seen and **its real move never
reaches the daily card**. So the `kv_store` key holds the *settled* set (reported AND
reaction-resolved), a name appears exactly twice, and one whose reaction never resolves
settles after `_REACTION_GIVE_UP_DAYS`=5 rather than repeating nightly forever.

**`reported` is not the definition of "has reported" here.** It is a *posting* flag that
`_should_defer_post` deliberately holds back for up to 3 days while the move is uncomputable.
`_is_reported()` also accepts actuals, or the table shows a company that reported this morning
as "still to report".

Other rules, each one a defect the first build produced:
- **Names with no season date are surfaced, never folded into the denominator** (2 of 67 today:
  `2715.HK`, `FI`). Same discipline as `compute_season_stats`.
- **An empty in-scope roster refuses to post** — `0 of 0 reported` reads as a *finished* season.
- **EPS surprise is suppressed below a $0.10 consensus.** ARXS printed $0.28 against $0.0292 —
  a true, useless **+859%** in a column of single digits. The estimate/actual stay on the row.
- **A rounded-away value loses its sign.** BSX closed -0.004% and the table said `-0.0%`.
- **A dropped all-blank reaction column is explained by ticker and reason**, so an absence
  never passes as "nothing to measure". See `feedback_absent_data_is_not_a_finding`.
- Tables re-implement the three post_earnings_movers rules (one width map per table; all-empty
  column dropped, blank = *not measurable* never zero; splits only between whole rows so a code
  fence never opens). Re-implemented, not imported — that project is a separate repo with no
  remote and CI has no path to it. Key appears **once**, at the end.
- **`status` is BINARY on trust — Confirmed or Estimated** (JP 2026-08-09: *"you have a
  confirmed and locked status… aren't those redundant?"*, and he was right). `date_confirmed`
  is *evidence* (the company announced it); `date_locked` is *mechanism* (a sync cannot move
  it). They are independent axes, so an ordered precedence made SGRY — which is both — display
  only "Locked" and read as an alternative kind of certainty. Whole-DB counts: 1,465
  confirmed-not-locked, 15 both, **4** locked-not-confirmed. The lock survives as
  `SeasonRow.pinned`, rendered as a 📌 marker, never as a status. Both surfaces use it, so they
  cannot disagree.
- **`ytd_pct` runs to the LATEST close** and therefore INCLUDES a reported name's own
  post-earnings reaction. That is intended — it answers "where does this stock stand now" and
  is the only definition that also works for names that have not reported. ⚠ It is **not**
  post_earnings_movers' `YTD`, which deliberately stops at the print so it never contains the
  move it is explaining. Two different measures with the same name across two projects; the
  page prose states which one it is.

**Reaction** = 1-day move + sigma (own trailing 252d, reaction day excluded — including it lets
the move inflate its own denominator) + move net of SPY over the identical window. BMO/DMH
anchor on the prior close, AMC on the report-day close, positions resolved against the price
index so a holiday cannot shift a window. One batched download covers all names plus SPY.
Cross-checks against the fleet: DOCS +32.6% matches the figure post_earnings_movers recorded.

**Public Pages companion — `scripts/build_season_page.py` → `docs/season.html`**, live at
<https://jroypeterson.github.io/earnings-agent/season.html>. Built in `daily_earnings_check.yml`
(`continue-on-error`, riding the existing commit-back), reusing `collect_season` +
`attach_reactions` so the page and the Slack card cannot disagree. Slack is the lossy push
surface; this is the pull surface — nothing truncated, every column sortable. Its sort
comparator parks blank cells at the bottom in **both** directions, so *not measurable* can
never sort as though it were the smallest number.

⚠ **It publishes JP's Portfolio + Researching composition, and that is deliberate** — JP
2026-08-09: *"Its fine to have my portfolio public"* (consistent with
`project_cm_positions_public_leak`, where the same book is already public in Coverage-Manager
and sigma-alert). **What was cleared is WHICH NAMES are in the book, not their sizes.** Share
counts, cost basis, average cost and P&L are absent from this page and must stay absent — CM's
`positions_and_researching.csv` carries `Shares` / `Average Cost` / `Buy Price` columns, so a
future "just join a bit more of the CSV" is the specific way this becomes a different
disclosure than the one he agreed to.

Both crons are modelled in `watchdog.yml`, because the weekday card is deliberately **silent**
when nothing is unsettled — so "no Slack post" is indistinguishable from an outage by eye, and
the workflow's own success is the only evidence it ran.

### The terse `#portfolio` ping (2026-08-10)

JP: *"tell me in the portfolio channel when earnings are reported for a company in the
portfolio or researching… just say something like RPD reported and then flag the bookmark."*

Ticker + company + before/after the close + the page link. **No move number, even when it is
known** — a number turns this into a second, thinner results card competing with the real one
in `#earnings`, and it changes the moment an AMC name's next close lands.

⚠ **It runs on `_ANNOUNCED_KEY`, a watermark SEPARATE from the table's `_WATERMARK_KEY`, and
the two must not be merged.** The table's watermark settles on the *reaction* and therefore
re-surfaces an AMC name the evening its move resolves — correct for a table, because the move
is new information. A bare "RPD reported" posted on two consecutive evenings is simply false
the second time. `select_unannounced` / `mark_announced` fire **once per name per season**; a
season's first run seeds the set without posting, or day one pings fifty names at once.

Posted with the **bot token** (`SLACK_BOT_TOKEN` + `SLACK_PORTFOLIO_CHANNEL_ID`) via
`slack_api.post_message` — an incoming webhook is channel-locked, so a second channel cannot
ride the `#earnings` webhook. ClaudeBot must stay a member of `#portfolio`. `_post_reported_ping`
runs AFTER the `#earnings` card, **never raises, and never gates it**: a secondary notification
must not cost the main card. Every skip/failure path logs loudly — a ping that quietly stops is
indistinguishable from a quiet week, which is the failure this lane exists to avoid.

Nothing was re-routed to build it. `#earnings` keeps every card it had and `#earnings-movers`
is untouched; the ping is purely additive.

## Slack channel routing

- **#earnings** (`SLACK_WEBHOOK_EARNINGS`, `SLACK_CHANNEL_ID`): heartbeat, weekly digest, results beat/miss alerts, urgent Tier 1 date moves within 5 biz days. The "primary feed" — actual earnings updates.
- **#portfolio** (`SLACK_BOT_TOKEN` + `SLACK_PORTFOLIO_CHANNEL_ID`): the terse "RPD reported"
  ping, and — since 2026-09-09 — the **pre-earnings consensus preview**, which posts here AND to
  #street-account. JP reads this channel; #street-account exists to recreate the SA feed.
  ⚠ **Each destination keeps its OWN posted-ledger** (`_preview_kv_key`). One shared key across
  two channels means a failure on either is remembered as a success for both, and the portfolio
  card goes silently missing while #street-account looks healthy. #street-account keeps the
  original un-namespaced key shape, so no existing mark is orphaned. The pre-assembly dedup
  keeps a reporter pending while ANY enabled destination still owes it a post — without that, a
  name already sent to #street-account could never reach #portfolio. A dead channel logs loudly,
  marks nothing, and retries; only an all-destination failure raises.
- **#status-reports** (`SLACK_WEBHOOK_STATUS`, `SLACK_STATUS_CHANNEL_ID`): date-disagreement notices — cross-check (Finnhub vs yfinance), unseen-ticker, reconcile auto-fix. Routed off the earnings channel so it stays focused. Status secrets fall back to earnings ones when unset (back-compat for setups that haven't created the second channel).

## Scheduled workflows (GitHub Actions)

| Workflow | Cron (UTC) | Local ET (EDT) | Purpose |
|---|---|---|---|
| `daily_earnings_check.yml` | `13 11 * * *` | ~7:13 AM | Full `main.py` daily sync + `--refresh-descriptions` + `--cross-check` (with EDGAR auto-correction) + `--check-ir-emails` + `--check-replies` |
| `daily_earnings_check.yml` | `23 19 * * 1-5` | ~3:23 PM (weekdays) | Afternoon redundancy — catches mid-day Finnhub updates |
| `reconcile_calendar.yml` | `9 14,17,20 * * 1-5` | ~10:09 AM / 1:09 PM / 4:09 PM | Lightweight drift auto-repair (silent unless drift found) + `--check-replies` poll |
| `weekly_digest.yml` | `43 16 * * 0` | Sunday ~12:43 PM | Weekly digest to Slack |
| `season_progress.yml` | `7 23 * * 1-5` | Weekday ~7:07 PM | Portfolio season-progress card; silent unless a name is unsettled |
| `season_progress.yml` | `10 17 * * 0` | Sunday ~1:10 PM | Season progress + forward calendar, unconditional |
| `post_earnings_check.yml` | `37 22 * * 1-5` | Weekday ~6:37 PM | Results sweep (today + yesterday for AMC overnight catch-up) |
| `watchdog.yml` | `37 13,17,21 * * *` | ~9:37 AM / 1:37 PM / 5:37 PM | Detect stale sibling workflows + auto-dispatch recovery |

All crons offset off `:00` to avoid GitHub Actions top-of-hour delays/skips.

All CM-reading workflows check out `jroypeterson/coverage-manager-private` with the `CM_DEPLOY_KEY` deploy key (the repo went private, board #517). All DB-writing workflows share `concurrency: group: earnings-db-writer`. Every workflow has an `if: failure()` step that Slacks the run URL on non-zero exit.

## Required secrets (GitHub Actions)

`FINNHUB_API_KEY`, `GOOGLE_CALENDAR_ID`, `GOOGLE_CREDENTIALS_JSON`, `TICKTICK_ACCESS_TOKEN`, `SLACK_WEBHOOK_EARNINGS`.

Strongly recommended: `FMP_API_KEY` (set 2026-06-04) — enables the FMP co-primary earnings merge (breadth + actuals timeliness). Same key as Coverage Manager's Starter plan. When unset the agent degrades to Finnhub-only (logged loudly). Wired into the daily-sync, post-earnings populate/check, and weekly-digest populate steps.

Out-of-band failure email (set 2026-06-05): `GMAIL_ADDRESS` + `GMAIL_APP_PASSWORD` (the existing Gmail app-password creds, same as 13F Analyzer — see AUTHENTICATIONS.md) → emails `jroypeterson+alerts@gmail.com`. The non-Slack backup for when Slack itself is the failure point. **Every workflow's `if: failure()` block INLINES the SMTP send** (runner `python3` + stdlib, via a `python3 - <<'PY'` heredoc reading `ALERT_SUBJECT`/`ALERT_BODY` from env) — deliberately NOT a call to `scripts/send_failure_email.py`, so the backup still works even if `actions/checkout` is what failed. **Do not "simplify" these back to `python scripts/...` — that reintroduces the checkout dependency.** `scripts/send_failure_email.py` remains the canonical, unit-tested reference for that logic + a manual/local sender; keep the inlines in sync with it. The watchdog additionally emails the *stale workflow lines* when Slack is unavailable OR delivery fails (not just on a watchdog crash), and exits non-zero if a stale alert reaches no channel at all. Fires ONLY on failures (which every critical alert-delivery failure now is — they raise), never on normal posts. Opt-in: no creds → no-op. The 24h-awareness backstop of last resort.

Optional for Slack-reply flow: `SLACK_BOT_TOKEN` (xoxb-...) + `SLACK_CHANNEL_ID` (Cxxx) for the earnings channel. Bot needs `chat:write` and `channels:history` (or `groups:history` for private channels) scopes. When unset, the agent falls back to webhook-only batched messages with no reply support.

Optional for the `#portfolio` ping: `SLACK_PORTFOLIO_CHANNEL_ID` (set 2026-08-10, `C0B1CM66T19`)
alongside the existing `SLACK_BOT_TOKEN`. Both must be present or `_post_reported_ping` skips
with a loud warning and the `#earnings` card posts normally. A webhook cannot substitute —
incoming webhooks are channel-locked to the channel they were created for.

Optional for status-reports routing: `SLACK_WEBHOOK_STATUS` + `SLACK_STATUS_CHANNEL_ID`. Cross-check / unseen / reconcile alerts post here instead of #earnings. Bot must be a member of #status-reports for threaded replies to work. Falls back to the earnings webhook/channel when unset.

Optional for Gmail IR-alert scanning: `GMAIL_TOKEN_JSON` + `GMAIL_CLIENT_CREDENTIALS_JSON` (both set as of 2026-05-05). Token authed against `floridabusinessman@gmail.com` with `gmail.readonly` scope. OAuth client reused from the daily-reads project (same Google Cloud project). When unset, `--check-ir-emails` step prints "GMAIL_TOKEN_JSON secret not set — skipping IR-email scan" and exits 0. Generated locally via `scripts/authorize_gmail.py`. See `gmail_client.py`.

## Required repo variables

- `GUIDANCE_SQUARE=1` (set 2026-10-01, JP-approved) turns on board #298 Phase B's 4th results
  square, "FY guide vs Street (pre-print)". Read at runtime (`notifications.guidance_square_enabled`,
  exactly `"1"`), mapped into the env of every results-posting step — the daily sync step and both
  `--check-results` steps in `post_earnings_check.yml` (`test_guidance_square_ci.py` pins that,
  and that the `consensus-snapshots` restore + `--merge-consensus-snapshots` run before them).
  Rollback: `gh variable delete GUIDANCE_SQUARE`; the next run renders three squares.
- `EA_CONSENSUS_BOOTSTRAPPED=true` (set 2026-09-28, after 4 successful uploads 2026-09-26..28;
  a local restore with the guard armed pulled the newest artifact, 216 rows, rc 0). Arms the
  mandatory-artifact guard on the `consensus-snapshots` restore step (board #298 Phase A).
  Set it *after* the first successful upload, never before: the guard makes the restore step
  exit 1, and the upload step is gated on that step succeeding, so flipping it early deadlocks
  the lane permanently (measured 2026-09-23: `consensus-snapshots` total_count = 0). Until it
  is set the restore takes the bootstrap exit-0 path and the upload step posts a one-line
  reminder to `#status-reports` on every run, so the inert window cannot be forgotten the way
  `EA_DB_BOOTSTRAPPED`'s was (~85 days: artifacts from 2026-02-09, variable set 2026-05-04).
  Recovery from an early flip: `gh variable delete EA_CONSENSUS_BOOTSTRAPPED`.
- `EA_DB_BOOTSTRAPPED=true` (set 2026-05-04). Activates the post-bootstrap fail-loud check on the `earnings-db` artifact restore in all three uploading workflows. Missing artifact = Slack alert + workflow failure rather than a silent fresh-DB run that loses locks/Slack-state/dedup.

## Local `.env`

Same keys as above (minus the JSON-blob form of Google creds — local uses the `credentials.json` file path) plus `COVERAGE_MANAGER_PATH`, `EMAIL_TO`, and optionally `SEC_EDGAR_USER_AGENT` (overrides the hardcoded default contact info).

## Module map

- `main.py` — CLI entry + all top-level flows (`run`, `run_reconcile_calendar`, `run_check_results`, `run_cross_check`, `run_check_announcements`, `run_check_ir_emails`, `run_refresh_descriptions`, `_apply_edgar_auto_correction`, lock management).
- `finnhub_client.py` — Finnhub earnings calendar with adaptive chunk splitting + fail-fast.
- `storage.py` — SQLite schema (v13) + non-destructive migrations + upsert/lock helpers + `OPEN_EVENT_SQL` (the single definition of an open event) + `close_departed_events` + `restamp_tiers_from_coverage`.
- `calendar_sync.py` — Google Calendar CRUD, deduplication, description rendering (Press release / Conference call lines), drift detection (`calendar_event_drift_kind` returns 'fresh'/'text'/'shape').
- `coverage.py` — loads ticker universe from Coverage Manager exports, the mass-removal collapse detector (`detect_coverage_collapse` — pure; enforced as a hard stop by `main._assert_coverage_not_collapsed`), and the freshness check (`compute_coverage_freshness`, alerts on staleness >`COVERAGE_STALENESS_DAYS`=10d). Threshold is 10, not 7: CM publishes weekly so healthy age oscillates 0–7d, and the check runs (morning daily sync / watchdog) before Friday's often-evening publish — a flat 7d false-alarmed every Friday morning (2026-06-12). 10d still catches a genuinely missed week within ~72h.
- `digest.py`, `notifications.py` — weekly digest + Slack Block Kit builders (cross-check, reconcile, unseen, urgent, heartbeat). Cross-check verdict logic includes EDGAR auto-correction recognition + split-day pattern downgrade.
- `ticktick.py` — TickTick task CRUD + `reconcile_ticktick_tasks` (DB->TickTick projection; see the reconcile gotcha). Reads go through `_find_task_in_project` (the single-task GET is dead); `update_task_content` sets both start+due dates.
- `market_data.py` — yfinance wrappers. `Ticker.info`-based earnings timestamps (release + call) preserve time-of-day; `Ticker.calendar` strips it. Includes `fetch_yfinance_earnings_timestamps`, `fetch_yfinance_hour_for_date`, `fetch_yfinance_call_for_date`, `infer_hour_from_datetime` (NYSE session boundaries).
- `edgar_client.py` — SEC EDGAR 8-K fetcher + prior-year cadence inference + `find_earnings_release_filing()` (Item 2.02 tiebreaker) + `find_results_6k()` (foreign filers) + `fetch_release_document()` (EX-99 press-release TEXT, for `--daily-summary`).
- `daily_summary.py` — same-day narrative summaries: EX-99 release -> deterministic guidance extraction + LLM "what moved the story" -> standard-format card. See the section above.
- `rss_client.py` — RSS/Atom parser + conservative announcement detector for IR feeds. `_load_ir_feeds()` reads `ir_feeds.json` (committed defaults) and overlays `kv_store.ir_feed:*` (mutable via Slack reply). Regex constants reused by `gmail_client.py`.
- `gmail_client.py` — Gmail API wrapper for IR-alert scanning. `get_gmail_service` (auto-refreshes token), `list_message_ids`, `get_message` (HTML stripped), `detect_earnings_announcement` (delegates regex to rss_client), `is_known_ir_sender`. Reads from `gmail_token.json`.
- `scripts/authorize_gmail.py` — one-shot OAuth flow producing `gmail_token.json`. Reuses daily-reads OAuth client (`gmail_client_credentials.json` copied from `C:/Users/jroyp/Dropbox/API Keys/gmail_oauth_client.json`).
- `slack_api.py` — Slack Web API client (bot-token): `chat.postMessage`, `conversations.replies`. Used by the threaded question flow.
- `web_resolver.py` — web-search resolution of cross-check disagreements (Anthropic web_search tool → `WebVerdict`; see B1.5). Never raises; None on any failure.
- `slack_replies.py` — reply-command parser + help/status text. `parse_reply(text, ctx) -> ParsedAction`. Caller dispatches the action via `_apply_action` in `main.py`.
- `scripts/build_calendar_page.py` — renders the public earnings-calendar site to `docs/index.html` (see below).
- `scripts/build_season_page.py` — renders the portfolio season page to `docs/season.html` (sortable; publishes position COMPOSITION only, never sizes).
- `scripts/backfill_ticktick_quarter.py` — one-shot: mint tasks for named tickers whose call already happened (the forward-only creation query can never reach them). Requires explicit `--tickers`; no "all" mode.
- `scripts/migrate_ticktick_tags.py` — one-shot: strip legacy `[REPORTED] ` title prefixes and apply sector / Position / `Reported` tags beyond the reconcile's window.
- `classification_tags.py` — the classification / review-type tag vocabulary, the reader for Coverage Manager's `earnings_classification.json`, and `converge()` (board #800). See the gotcha above.
- `scripts/apply_class_tags.py` — sweep those two tags across whole quarter lists; dry run by default, `--apply` to write.
- `season_progress.py` — portfolio season roster + post-earnings reaction (move / sigma / vs SPY) + the settle-on-reaction watermark. See the section below.
- `season_render.py` — fixed-width Slack tables for the progress card and the Sunday forward calendar.
- `consensus_preview.py` — the upcoming-reporters preview. **Also holds the forward ANNUAL
  Street consensus fetchers added 2026-08-26 for board #298 part 2** (`AnnualConsensus`,
  `fetch_fmp_annual_estimates`, `fetch_fmp_reported_currency`). **Nothing consumes them yet.**
  Two traps they encode:
  - `fetch_fmp_estimate_range()` (QUARTERLY) is a deliberate no-op — 402-gated on FMP Starter.
    The **annual** period is NOT gated, which is why the new fetcher exists alongside it.
  - **Never take currency from `/stable/profile`.** For NVO its `currency` field returns **USD**
    — the ADR's *trading* currency — while the company reports in **DKK** (revenue
    309,064,000,000 DKK). `income-statement.reportedCurrency` is the one that agrees with the
    figures. `analyst-estimates` carries no currency at all, so it must be joined in, and it
    defaults to `None` rather than USD: a comparison must **abstain**, never assume.


## Public earnings calendar page (`docs/index.html`)

JP 2026-07-19: "a GitHub page that has all of the confirmed earnings on it, including past as well as the future."

- **Pattern.** In-repo `docs/` GitHub Pages, same as the daily-reads project — NOT a separate Pages repo (the sector_chart_pack / hc_macro_policy style). `earnings-agent` is already a public repo that commits `exports/*.json` back from CI, so the page rides the same commit-back step in `daily_earnings_check.yml` (`Build earnings calendar Pages site` → `Commit exports + Pages site if changed`). Regenerated from the DB every daily run; never a static dump. `docs/.nojekyll` is written by the builder so Pages skips the Jekyll build.
- **The DB is opened `mode=ro`.** It's a shared CI artifact; this is a pure consumer and must never mutate it.
- **"Confirmed" is DERIVED, not a column.** There is no single confirmed flag, so `_status()` collapses the three real signals, highest authority first: `date_locked=1` → **Locked** (operator `--lock`, Slack `lock` reply, or corroborated EDGAR 8-K 2.02 / 6-K auto-correction); `date_confirmed=1` → **Announced** (company-announced — Finnhub `hour` in bmo/amc/dmh, IR RSS, IR email, or high-confidence web resolver); `reported=1` or actuals present → **Reported**; otherwise → **Estimated**. CONFIRMED = Locked | Announced | Reported.
- **Estimated rows must never read as confirmed.** They render with a distinct amber badge AND are hidden by an off-by-default "Show estimated (unconfirmed) dates" toggle. Don't default that toggle on. `test_calendar_page.py` guards the precedence and the default-hidden behavior.
- Upcoming sorts soonest-first (next-upcoming at top); past sorts newest-first with the full history still on the page. Company full names render alongside tickers (falling back to the ticker when `company_name` is blank).
- **History depth is bounded by the DB's rolling window**, not by the page — the page shows everything the DB knows, which is roughly the trailing few months.



## IR distribution-list coverage (`ir_coverage.py`, 2026-08-04 — board #246)

```
python ir_coverage.py --days 365      # tally + readable/ir_coverage_<date>.md
```

The **measurement** half of the CAPTCHA-blocked auto-subscribe idea (#131), and the cheap
half — the readonly Gmail token already exists here and the join target is CM's core list.
Live: 259 messages over 365 days, **all attributed**, **8 of 256 core names** receiving IR
mail, 248 signup candidates.

**Attribution needs TWO keys, and the obvious one is nearly useless alone.** Sender *domain*
matched **1 of 259** messages, because 223 arrive from IR-PLATFORM domains — Q4 106,
gcs-web 87, Equisolve 30, Investis 31 — which name no issuer. Matching on those would have
credited Q4 Inc with covering forty companies, so they are in `BULK_SENDERS`.

The issuer **is** named, in the From *display name* (`"The Ensign Group, Inc."
<no-reply@q4inc.com>`). That is the second key, matched by **exact equality after
suffix-stripping — never containment**. Containment is the mistake this fleet already paid
for: a subset name-check let `Siemens AG` match `Siemens Healthineers`, screening the parent
conglomerate as the subsidiary. A test asserts those two do *not* match.

Too-tight matching loses names just as silently, and did: `BSX` arrives as *"Boston
Scientific Corporation **Alerting Service**"*. Mail-PRODUCT phrases (`_MAIL_PRODUCT`) are
stripped too — safe in a way containment is not, because no company's legal name ends in
"Alerting Service". That recovered BSX, 7 → 8.

**Two claims it refuses to make:** receiving mail proves you are *on* a list; **not**
receiving it does not prove you are off one — a company may simply have sent nothing in the
window, so those are separate buckets and never merged. And a Gmail failure renders as
`INCONCLUSIVE`, not zero coverage: silence-because-unreadable read as
silence-because-unsubscribed would send JP re-subscribing to everything.

### The signup workflow — `ir_links.py` + `ir_ticktick.py` (2026-08-05)

```
python ir_links.py --refresh          # resolve + cache a VERIFIED IR url per name
python ir_ticktick.py --dry-run       # show the two lists, write nothing
python ir_ticktick.py                 # create/refresh both TickTick lists
python ir_ticktick.py --update-links  # rewrite task bodies with the latest links
python ir_ticktick.py --reconcile     # tick off names that have STARTED sending  <- weekly task
```

**Scope is Core=Y ∪ Portfolio, not Core alone.** Core-only silently omitted **11 held names**
(ADSK, BE, BRO, CPRT, FI, KRC, LLY, Q, ROIV, SPCX, ULS), none of which carry `Core=Y`. Owning a
company is the strongest possible reason to be on its list. That one change immediately found
**LLY — 71 messages, the most active IR sender in the whole mailbox**, previously invisible;
coverage went 8/256 → 9/267. `load_universe` tags every row `_scope` for the two output lists.

**IR links are PROBED, not constructed.** CM carries a corporate homepage, not an IR page.
A candidate is kept only if it returns 200 **AND does not land back on the bare homepage** —
that second condition is load-bearing: bioMerieux's *published* IR address returned 200 while
silently redirecting to the corporate site, and Coloplast's search-reported URL 404'd. Of 267:
**228 probed, 11 curated** (CM has no `Website` for them at all — all European/Canadian, web-
searched then fetch-verified), **23 honest homepage fallbacks**, **5 `unverified`**. Those 5
(TSLA, LONN CH, 4543.T, CTEC LN, STMN.SW) sit behind bot protection that returns **403 on every
path including nonsense ones** — tested, so a 403 there proves nothing and they cannot be
verified from here. Recorded as unverified rather than dropped or silently trusted.
`resolve_signup` additionally finds the **direct email-alerts page** for 95 of 267 —
`resources/investor-email-alerts/default.aspx` is the Q4/gcs-web convention (found live on EHC);
a hit only counts if the FINAL url mentions email/alert, so a site that 200s everything cannot
pass its homepage off as a subscribe form.

**Two lists, because 258 tasks in one is a wall** (`IR signups - Portfolio` 27 ·
`IR signups - Coverage` 231). `--reconcile` **completes** a task when its company starts sending
— never deletes: the tick is JP's durable record that he subscribed, and deleting would let a
quiet quarter recreate the task as if he never had. Without it the lists rot from day one.

**Do NOT use `ticktick.find_existing_task_by_ticker` here.** It splits the title on the first
space, which is right for the earnings lists (US tickers, never spaced) and **wrong** for this
universe, which carries exchange-suffixed tickers like `AFX DE` and `LONN CH` — it returns
`AFX` / `LONN`, never matches, and the retry duplicated all 11 such names live. Use
`ir_ticktick.find_existing`, which matches on our own `TICKER - Name` prefix. Regression-tested
by asserting the old helper fails and the new one does not.

**Rate limits: TickTick enforces BOTH 100/min AND 300 per 5 minutes**, and the second binds at
~60/min sustained. `update_task_content` costs **two** calls (it re-reads the project, then
writes), so the create-path pace put the update lane at ~160/min. **Past the cap the READ comes
back empty and the write fails as `task not found in project`** — which reads like missing tasks
rather than a rate limit, and is the single most misleading failure mode here. Creates pace at
0.75s; the update lane widens to 2.2s.
