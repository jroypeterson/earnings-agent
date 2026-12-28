"""
Earnings Intelligence System — CLI entry point and orchestrator.

Usage:
    python main.py                     # Daily sync (normal mode)
    python main.py --dry-run           # Preview without creating calendar events
    python main.py --backfill          # Also look back 30 days for missed earnings
    python main.py --cleanup           # Delete duplicate events from Google Calendar
    python main.py --cleanup --dry-run # Preview which duplicates would be deleted
"""

import os
import re
import sys
import time
import argparse
import logging
import sqlite3
from datetime import date, timedelta

from config import (
    GOOGLE_CALENDAR_ID,
    FINNHUB_API_KEY,
    SLACK_WEBHOOK_EARNINGS,
    SLACK_WEBHOOK_STATUS,
    SLACK_WEBHOOK_STREET_ACCOUNT,
    SLACK_BOT_TOKEN,
    SLACK_CHANNEL_ID,
    SLACK_STATUS_CHANNEL_ID,
    DIGEST_HTML_PATH,
)
from coverage import (
    load_coverage,
    get_tickers_by_tier,
    get_ticker_info,
    TickerInfo,
    compute_coverage_freshness,
    CoverageHealth,
    COVERAGE_STALENESS_DAYS,
    detect_coverage_collapse,
    TierCollapse,
    COVERAGE_COLLAPSE_MIN_LOST,
    COVERAGE_COLLAPSE_MAX_TIER_LOSS,
    COVERAGE_COLLAPSE_OVERRIDE_ENV,
)
from storage import (
    init_db,
    mark_sync_completed,
    find_existing_event,
    find_event_for_ticker_near_date,
    find_reported_event_for_quarter,
    find_task_pointer_for_quarter,
    upsert_event,
    record_estimate_snapshot,
    record_wide_estimate_snapshots,
    date_to_quarter,
    compute_season_stats,
    set_date_lock,
    list_locked_events,
    is_ticker_date_locked,
    open_question,
    get_question_snapshot,
    resolve_reported_questions,
    update_question_state,
    advance_reply_watermark,
    list_open_questions,
    kv_get,
    kv_set,
    kv_delete,
    close_departed_events,
    close_symbol_collision_events,
    restamp_tiers_from_coverage,
    OPEN_EVENT_SQL,
)
from finnhub_client import (
    get_client as get_finnhub_client, fetch_earnings, FinnhubError,
    probe_foreign_listing_dates,
)
from fmp_client import fetch_fmp_earnings, merge_earnings
from config import FMP_API_KEY
from config import ANTHROPIC_API_KEY
from config import UNSEEN_STALE_RUNS
from web_resolver import WebVerdict, resolve_disagreement

# Max web-search resolutions per cross-check run (cost bound; overflow rows
# fall back to the ask-the-operator Slack thread unchanged).
_WEB_RESOLVE_MAX = 6
from calendar_sync import (
    get_calendar_service,
    find_calendar_event,
    create_calendar_event,
    update_calendar_event_description,
    delete_calendar_event,
    build_description,
    cleanup_duplicates,
    _is_confirmed_hour,
    expected_calendar_state,
    calendar_event_drift_kind,
    CalendarError,
)
from ticktick import (
    sync_ticktick_tasks,
    reconcile_ticktick_tasks,
    get_ticktick_config,
    show_ticktick_status,
    mark_task_reported,
    TickTickTokenExpired,
)
from digest import build_weekly_digest
from season_progress import (
    attach_reactions,
    collect_season,
    is_announce_seeded,
    is_seeded,
    mark_announced,
    mark_settled,
    seed_watermark,
    select_unannounced,
    select_unsettled,
)
from season_render import (
    build_forward_calendar_blocks,
    build_progress_blocks,
    build_reported_ping,
)
from consensus_preview import (
    select_upcoming_reporters,
    assemble_preview_rows,
    build_preview_blocks,
    build_preview_fallback,
    write_preview_export,
)
from notifications import (
    build_slack_blocks,
    build_slack_fallback_text,
    build_email_html,
    build_email_text,
    build_results_slack_blocks,
    build_results_fallback_text,
    guidance_square_enabled,
    build_move_unavailable_blocks,
    build_move_unavailable_fallback,
    build_reconcile_blocks,
    build_reconcile_fallback,
    build_unseen_blocks,
    build_unseen_fallback,
    build_unseen_summary_blocks,
    build_unseen_summary_fallback,
    build_unseen_thread_blocks,
    build_unseen_thread_fallback,
    build_crosscheck_blocks,
    build_crosscheck_fallback,
    build_crosscheck_summary_blocks,
    build_crosscheck_summary_fallback,
    build_crosscheck_thread_blocks,
    _web_verdict_recommendation,
    build_crosscheck_thread_fallback,
    build_web_resolution_blocks,
    build_web_resolution_fallback,
    build_urgent_move_blocks,
    build_urgent_move_fallback,
    build_urgent_move_summary_blocks,
    build_urgent_move_summary_fallback,
    build_urgent_move_thread_blocks,
    build_urgent_move_thread_fallback,
    post_slack,
    post_heartbeat,
    urlopen_with_retry,
    _short_company_name,
    NotificationError,
    ResultRow,
    DriftRow,
    UnseenRow,
    DisagreementRow,
    UrgentMoveRow,
)
from slack_api import (
    post_message as slack_post_message,
    fetch_thread_replies,
    SlackAPIError,
)
from slack_replies import (
    parse_reply,
    format_help,
    format_status,
    ReplyContext,
    ParsedAction,
    ACT_LOCK,
    ACT_CONFIRM_FH,
    ACT_WAIT,
    ACT_SNOOZE,
    ACT_IGNORE,
    ACT_REPORTED,
    ACT_IR,
    ACT_NOTE,
    ACT_HELP,
    ACT_STATUS,
    ACT_UNKNOWN,
)
from market_data import (
    fetch_post_earnings_move,
    fetch_yfinance_earnings_date,
    fetch_yfinance_hour_for_date,
    fetch_yfinance_call_for_date,
)
from edgar_client import (
    infer_cadence_signal, find_earnings_release_filing, find_results_6k, get_cik,
    reset_request_stats as edgar_reset_request_stats,
    get_request_stats as edgar_get_request_stats,
)
import daily_summary
import classification_tags

logger = logging.getLogger("earnings_agent")


# A3: "within 5 business days" threshold for Tier 1 urgent alerts.
A3_URGENT_BIZ_DAYS = 5


def _business_days_until(target_iso: str, as_of: date) -> int:
    """
    Count business days (Mon-Fri) from as_of to target, inclusive of target
    but exclusive of as_of. Returns -1 for past targets.
    """
    target = date.fromisoformat(target_iso)
    if target < as_of:
        return -1
    if target == as_of:
        return 0
    days = 0
    d = as_of
    while d < target:
        d = d + timedelta(days=1)
        if d.weekday() < 5:
            days += 1
    return days


# Max age (calendar days) before we give up waiting for the post-earnings
# stock move and post anyway. Friday-AMC events need close(Mon) = X+3
# calendar days, so the cap must be >= 3 to give the X+3 sweep a chance.
_POST_DEFER_MAX_AGE_DAYS = 3


def _alert_move_unavailable(rows, as_of: date) -> None:
    """Post a #status-reports alert for results that gave up on the stock-move
    calc after the deferral window expired. Failures should be visible, not
    silent — see feedback memory `feedback_no_silent_fails.md`.
    """
    if not rows:
        return
    webhook = SLACK_WEBHOOK_STATUS or SLACK_WEBHOOK_EARNINGS
    if not webhook:
        logger.warning(
            f"Move-unavailable alert suppressed (no webhook): "
            f"{', '.join(r.ticker for r in rows)}"
        )
        return
    try:
        post_slack(
            webhook,
            build_move_unavailable_blocks(rows, as_of),
            build_move_unavailable_fallback(rows, as_of),
        )
        logger.info(
            f"Posted move-unavailable alert for {len(rows)} event(s): "
            f"{', '.join(r.ticker for r in rows)}"
        )
    except NotificationError as exc:
        logger.error(f"Move-unavailable Slack post failed: {exc}")


def _alert_fmp_degraded(message: str, dry_run: bool) -> None:
    """Surface an FMP degradation (full or partial) to #status-reports so a
    quietly-shrunk merge doesn't pass for a healthy run. Best-effort; suppressed
    in dry-run/populate so the DB-seeding steps don't post."""
    if dry_run:
        return
    webhook = SLACK_WEBHOOK_STATUS or SLACK_WEBHOOK_EARNINGS
    if not webhook:
        return
    try:
        post_slack(
            webhook,
            [{"type": "section", "text": {"type": "mrkdwn",
              "text": f":warning: *Earnings source degraded* — {message}"}}],
            f"Earnings source degraded: {message}",
        )
    except NotificationError as exc:
        logger.error(f"FMP-degraded alert failed: {exc}")


def _fetch_earnings_source(
    fh_client, tickers, from_iso: str, to_iso: str, *, dry_run: bool = False,
    match_all: bool = False,
) -> list[dict]:
    """Earnings calendar = Finnhub merged with FMP (co-primary).

    Finnhub keeps date authority on shared names; FMP adds the names Finnhub
    misses and the actuals Finnhub hasn't ingested yet (see fmp_client). When
    FMP_API_KEY is unset, or an FMP fetch fails (fully or partially), we say so
    loudly (log + #status-reports) and merge whatever we got — never a silent
    coverage drop. Provider counts are logged every run for observability.
    """
    fh = fetch_earnings(fh_client, tickers, from_iso, to_iso, match_all=match_all)
    if not FMP_API_KEY:
        logger.warning(
            "FMP_API_KEY not set — earnings source is Finnhub-only "
            "(reduced breadth + slower actuals; set the secret to enable FMP merge)"
        )
        return fh
    try:
        res = fetch_fmp_earnings(tickers, from_iso, to_iso, match_all=match_all)
    except Exception as exc:
        logger.error(
            f"FMP earnings fetch failed ({exc}) — degrading to Finnhub-only this run"
        )
        _alert_fmp_degraded(
            f"FMP fetch failed entirely ({exc}); merge ran Finnhub-only", dry_run
        )
        return fh
    if res.failed_chunks:
        # Partial outage: some chunks dropped, so the merge silently lost
        # coverage for those date ranges. Alarm, don't paper over it.
        msg = (
            f"FMP partial degradation: {res.failed_chunks}/{res.total_chunks} "
            f"calendar chunks failed — merge coverage reduced this run"
        )
        logger.warning(msg)
        _alert_fmp_degraded(msg, dry_run)
    merged = merge_earnings(fh, res.events)
    logger.info(
        f"Earnings sources merged: Finnhub={len(fh)} FMP={len(res.events)} "
        f"-> {len(merged)} events"
    )
    return merged


def _move_calendar_event(
    cal_service, ticker: str, old_gcal_id: str, new_date: str, hour,
    *, quarter, eps_est, eps_act, rev_est, rev_act, tier,
    source_fingerprint, hour_yf, call_dt_iso,
) -> tuple[str | None, bool]:
    """Move/recreate a tagged calendar event at `new_date` using create-FIRST-
    then-delete. Returns `(gcal_id_to_persist, created)`.

    Ordering matters: if we deleted first and the create then failed, the event
    would be GONE — and nothing heals it (later syncs find the DB row, see no
    drift, skip; reconcile only scans events that still exist). Creating first
    means a failure leaves the OLD event in place. A delete failure after a
    successful create leaves a duplicate, which `--cleanup`/reconcile dedupe —
    also recoverable. Never returns None — never an orphan.

    `created` tells the caller whether the new event actually got created:
      - True  → new event made (old deleted); gcal_id is the new id.
      - False → create failed; gcal_id is the OLD id (event intact).
    For DATE moves, created=False is safe to persist — calendar-stale detection
    sees the date mismatch and re-moves it. For SAME-DATE shape recreates the
    caller must NOT advance DB state on created=False (date/hour/stale checks
    would all read false next run and the wrong-shape event would be hidden
    until --refresh-descriptions); it should leave state for retry instead.
    """
    try:
        new_id = create_calendar_event(
            cal_service, GOOGLE_CALENDAR_ID, ticker, new_date, hour,
            quarter=quarter, eps_estimate=eps_est, eps_actual=eps_act,
            revenue_estimate=rev_est, revenue_actual=rev_act, tier=tier,
            source_fingerprint=source_fingerprint, hour_yf=hour_yf,
            call_datetime_utc=call_dt_iso,
        )
    except CalendarError as exc:
        logger.error(
            f"Failed to create moved event for {ticker} at {new_date}: {exc} "
            f"— keeping old event (no orphan)"
        )
        return old_gcal_id, False
    try:
        delete_calendar_event(cal_service, GOOGLE_CALENDAR_ID, old_gcal_id)
    except CalendarError as exc:
        logger.warning(
            f"Created moved event for {ticker} but couldn't delete the old one: "
            f"{exc} (duplicate; reconcile/--cleanup will dedupe)"
        )
    logger.info(f"Moved calendar event for {ticker} -> {new_date}")
    return new_id, True


def _record_actuals(
    conn, today, sync_results, *, ticker, earnings_date, hour, quarter,
    eps_est, eps_act, rev_est, rev_act, tier, company_name,
    source_fingerprint, hour_yf, call_dt_iso, call_source, gcal_id, info,
    dry_run,
) -> bool:
    """Persist a just-reported event's actuals and queue its beat/miss alert.

    Upserts with reported=FALSE — the flag is flipped to 1 only after
    notify_results() succeeds in the post-loop, so a Slack failure retries
    rather than silently skipping the name next run. Shared by BOTH the
    existing-event actuals path and the brand-new-event path, so a result FMP
    surfaces that Finnhub never put in SQLite still gets a beat/miss post
    instead of being silently marked reported. Returns True if queued for
    Slack, False if deferred (stock-move data not yet available).
    """
    # #661: an AMC print Finnhub left untimed (ALC, CP, NHP, SHMZF, OSSFF) was scored before-open.
    move = None if dry_run else fetch_post_earnings_move(ticker, earnings_date, hour or hour_yf)
    defer_post = _should_defer_post(move, earnings_date, today)
    upsert_event(
        conn, ticker, earnings_date, hour, gcal_id,
        quarter=quarter, eps_estimate=eps_est, eps_actual=eps_act,
        rev_estimate=rev_est, rev_actual=rev_act, reported=False,
        tier=tier, company_name=company_name,
        source_fingerprint=source_fingerprint, event_hour_yf=hour_yf,
        call_datetime_utc=call_dt_iso, call_source=call_source,
    )
    if defer_post:
        logger.info(
            f"Deferring Slack post for {ticker} {earnings_date}: stock-move "
            f"data not yet available, will retry next sweep"
        )
        return False
    if not dry_run:
        sync_results.append(ResultRow(
            ticker=ticker, company_name=company_name or "",
            event_date=earnings_date, event_hour=hour,
            eps_actual=eps_act, eps_estimate=eps_est,
            rev_actual=rev_act, rev_estimate=rev_est, tier=tier, move=move,
            sector=info.sector if info else "",
            subsector=info.subsector if info else "",
            position=info.position if info else "",
            call_datetime_utc=call_dt_iso,
        ))
        return True
    return False


def _run_safeguard(label: str, fn):
    """Run a verify-layer safeguard (cross-check, missed-results backstop) so
    its failures are LOUD, never silent.

    The cross-check (Finnhub-vs-yfinance + EDGAR auto-correction) and the
    EDGAR missed-results backstop are exactly the "don't miss / verify dates"
    layer. Their workflow steps used to be `continue-on-error`, which made a
    broken safeguard look identical to a clean run. Now: on any exception we
    post a context-rich degraded-health alert to #status-reports, then
    re-raise so the workflow step also fails and its `if: failure()` Slack
    alert fires. The steps no longer set continue-on-error. See
    `feedback_no_silent_failures.md`.
    """
    try:
        return fn()
    except SystemExit:
        # Hard config failure (missing key/coverage). Let it propagate — the
        # workflow fails and the failure-Slack fires; no "degraded" framing.
        raise
    except Exception:
        import traceback
        last = traceback.format_exc().strip().splitlines()[-1][:300]
        webhook = SLACK_WEBHOOK_STATUS or SLACK_WEBHOOK_EARNINGS
        if webhook:
            try:
                post_slack(
                    webhook,
                    [{"type": "section", "text": {"type": "mrkdwn", "text": (
                        f":warning: *Safeguard degraded* — `{label}` raised an error "
                        f"and did not complete. Date-correctness / missed-results "
                        f"coverage may be incomplete this run.\n```{last}```"
                    )}}],
                    f"Safeguard degraded: {label} — {last}",
                )
            except Exception as alert_exc:
                logger.error(f"Failed to post degraded-safeguard alert: {alert_exc}")
        raise


def _should_defer_post(
    move, event_date_iso: str, today: date,
    max_age_days: int = _POST_DEFER_MAX_AGE_DAYS,
) -> bool:
    """Whether to hold a results post back until the next sweep.

    fetch_post_earnings_move returns None when the comparison close hasn't
    posted yet — for AMC events, that's the next-day close, which only
    becomes available at the post_earnings_check sweep on day X+1 (6:37 PM
    ET). Defer the Slack post + reported flag so the next sweep retries.
    Cap at max_age_days so a delisted/unfetchable ticker doesn't loop.
    """
    if move is not None:
        return False
    try:
        ed = date.fromisoformat(event_date_iso)
    except ValueError:
        return False
    return (today - ed).days <= max_age_days


def _alert_coverage_stale_if_needed(conn, health: CoverageHealth) -> None:
    """Post a Slack alert when Coverage Manager exports are stale, dedup'd
    once per UTC day via kv_store. Always called after init_db so kv_store
    is available.

    Routes to #status-reports (falls back to #earnings). Swallows its own
    errors — coverage staleness is informational, not blocking.
    """
    if not health.stale:
        return

    today_iso = date.today().isoformat()
    dedup_key = f"coverage_stale_alerted:{today_iso}"
    if kv_get(conn, dedup_key):
        logger.debug(f"Coverage staleness already alerted today ({today_iso}); skipping")
        return

    logger.warning(f"Coverage Manager exports stale: {health.message}")

    webhook = SLACK_WEBHOOK_STATUS or SLACK_WEBHOOK_EARNINGS
    if not webhook:
        logger.info("No Slack webhook configured; skipping coverage staleness alert")
        # Mark dedup anyway so we don't re-log this every hour today
        kv_set(conn, dedup_key, "no-webhook")
        return

    if health.source == "missing":
        text = (
            f":rotating_light: *Coverage Manager exports missing* — "
            f"{health.message}. The earnings agent is running on the legacy "
            f"fallback (or no tickers at all). Investigate Coverage Manager CI."
        )
    else:
        age_str = f"{health.age_days:.1f} days" if health.age_days is not None else "unknown"
        text = (
            f":warning: *Coverage Manager exports stale* — last published "
            f"{age_str} ago (threshold {COVERAGE_STALENESS_DAYS} days, source={health.source}). "
            f"The earnings agent is using stale tier classifications. "
            f"Check Coverage Manager's weekly publish job."
        )

    try:
        import urllib.request
        import json as _json
        req = urllib.request.Request(
            webhook,
            data=_json.dumps({"text": text}).encode("utf-8"),
            headers={"Content-Type": "application/json"},
        )
        # Retry transient network blips; preserves swallow-on-error below.
        urlopen_with_retry(req, timeout=10, label="Coverage staleness alert").read()
        kv_set(conn, dedup_key, "alerted")
    except Exception as exc:
        logger.error(f"Coverage staleness Slack post failed: {exc}")


COVERAGE_SNAPSHOT_KEY = "coverage_snapshot"


def _coverage_snapshot_map(coverage) -> dict[str, dict]:
    """The {ticker: {tier, position, name}} shape persisted in kv_store."""
    return {
        t.ticker: {
            "tier": t.tier,
            "position": t.position or "",
            "name": t.company_name or "",
        }
        for t in coverage
    }


def _load_coverage_snapshot(conn) -> dict[str, dict] | None:
    """Prior snapshot from kv_store, or None when absent/unparseable."""
    import json as _json

    raw = kv_get(conn, COVERAGE_SNAPSHOT_KEY)
    if not raw:
        return None
    try:
        prior = _json.loads(raw)
    except (ValueError, TypeError):
        return None
    return prior if isinstance(prior, dict) else None


def _post_coverage_collapse_alert(collapses: list[TierCollapse]) -> None:
    """Best-effort Slack error for a refused run. Never raises."""
    webhook = SLACK_WEBHOOK_STATUS or SLACK_WEBHOOK_EARNINGS
    if not webhook:
        logger.error("No Slack webhook configured; coverage-collapse alert not posted")
        return

    lines = [
        ":rotating_light: *Coverage collapse - daily sync REFUSED*",
        "The Coverage Manager load lost an implausible share of a tier since the "
        "last run. This is a broken exports read, not a universe edit, so the sync "
        "aborted BEFORE writing the calendar, TickTick, or the coverage snapshot.",
        "",
    ]
    for c in collapses:
        lines.append(f"  - {c.describe()}")
        sample = (c.removed or c.demoted)[:12]
        if sample:
            shown = ", ".join(f"`{t}`" for t in sample)
            more = f" ... +{len(c.removed) + len(c.demoted) - len(sample)} more" \
                if (len(c.removed) + len(c.demoted)) > len(sample) else ""
            lines.append(f"    {shown}{more}")
    lines.append("")
    lines.append(
        f"_Threshold: >{COVERAGE_COLLAPSE_MAX_TIER_LOSS:.0%} of a tier AND "
        f">={COVERAGE_COLLAPSE_MIN_LOST} names. Check Coverage Manager's "
        f"`exports/` (encoding, truncation, half-written publish). If the edit is "
        f"real, re-run once with `{COVERAGE_COLLAPSE_OVERRIDE_ENV}=1`._"
    )
    text = "\n".join(lines)

    try:
        import urllib.request
        import json as _json
        req = urllib.request.Request(
            webhook,
            data=_json.dumps({"text": text}).encode("utf-8"),
            headers={"Content-Type": "application/json"},
        )
        urlopen_with_retry(req, timeout=10, label="Coverage collapse alert").read()
    except Exception as exc:
        logger.error(f"Coverage collapse Slack post failed: {exc}")


def _assert_coverage_not_collapsed(conn, coverage) -> None:
    """Abort the run when coverage lost an implausible share of a tier.

    This is a HARD STOP, not warn-and-proceed. A collapsed load makes the
    agent silently stop tracking whole tiers -- no calendar events, no
    TickTick tasks, no results detection for the missing names -- while every
    other signal still reports success. The 2026-07-26 BOM incident published
    a routine-looking "Removed (197)" diff and ran green for two days.

    Runs BEFORE `_alert_coverage_changes_if_needed`, which overwrites the
    snapshot: exiting here preserves the last-good baseline so the guard is
    still armed on the next run rather than re-baselining onto the damage.
    Applies in --dry-run too, because the snapshot write is not gated on it.
    """
    prior = _load_coverage_snapshot(conn)
    if prior is None:
        logger.info("No prior coverage snapshot; collapse guard has no baseline (skipped)")
        return

    collapses = detect_coverage_collapse(prior, _coverage_snapshot_map(coverage))
    if not collapses:
        return

    summary = "; ".join(c.describe() for c in collapses)
    if os.getenv(COVERAGE_COLLAPSE_OVERRIDE_ENV, "").strip().lower() in ("1", "true", "yes"):
        logger.warning(
            f"Coverage collapse detected but {COVERAGE_COLLAPSE_OVERRIDE_ENV} is set "
            f"-- proceeding on operator override: {summary}"
        )
        return

    logger.error(f"Coverage collapse -- refusing to sync: {summary}")
    for c in collapses:
        if c.removed:
            logger.error(f"  Tier {c.tier} removed: {', '.join(c.removed[:40])}")
        if c.demoted:
            logger.error(f"  Tier {c.tier} demoted: {', '.join(c.demoted[:40])}")
    _post_coverage_collapse_alert(collapses)
    raise SystemExit(1)


def _alert_coverage_changes_if_needed(conn, coverage) -> None:
    """Compare current coverage to the prior snapshot in kv_store, post a
    Tier 1/2 diff to #status-reports, and persist the new snapshot.

    Detects: added (Tier 1/2), removed (Tier 1/2), tier_changed (involving
    Tier 1/2 on either side), and position_changed (Portfolio <-> Researching
    within Tier 1). Tier 3 churn is suppressed since it's universe-wide noise.

    First run: seeds the snapshot silently — no alert without a baseline.
    Swallows its own errors — informational, not blocking.
    """
    import json as _json

    KEY = COVERAGE_SNAPSHOT_KEY

    current = _coverage_snapshot_map(coverage)
    current_json = _json.dumps(current, sort_keys=True)

    prior = _load_coverage_snapshot(conn)
    if prior is None:
        kv_set(conn, KEY, current_json)
        logger.info(f"Coverage snapshot seeded ({len(current)} tickers); no diff alert")
        return

    if prior == current:
        return  # no change

    added: list[tuple[str, dict]] = []
    removed: list[tuple[str, dict]] = []
    tier_changed: list[tuple[str, dict, dict]] = []
    position_changed: list[tuple[str, dict, dict]] = []

    all_tickers = set(prior) | set(current)
    for tk in sorted(all_tickers):
        old = prior.get(tk)
        new = current.get(tk)
        if old and new:
            if old.get("tier") != new.get("tier"):
                if old.get("tier", 3) <= 2 or new.get("tier", 3) <= 2:
                    tier_changed.append((tk, old, new))
            elif old.get("position", "") != new.get("position", "") and new.get("tier") == 1:
                position_changed.append((tk, old, new))
        elif new and not old:
            if new.get("tier", 3) <= 2:
                added.append((tk, new))
        elif old and not new:
            if old.get("tier", 3) <= 2:
                removed.append((tk, old))

    # Always persist the latest snapshot, even if the diff was Tier 3-only
    kv_set(conn, KEY, current_json)

    if not (added or removed or tier_changed or position_changed):
        return

    logger.info(
        f"Coverage diff: +{len(added)} added, -{len(removed)} removed, "
        f"{len(tier_changed)} tier changes, {len(position_changed)} position changes"
    )

    webhook = SLACK_WEBHOOK_STATUS or SLACK_WEBHOOK_EARNINGS
    if not webhook:
        logger.info("No Slack webhook configured; skipping coverage diff alert")
        return

    def _fmt_tier(t: int) -> str:
        return f"T{t}"

    def _fmt_pos(p: str) -> str:
        return f"/{p}" if p else ""

    lines: list[str] = []
    lines.append(":compass: *Coverage Manager diff*")

    if added:
        lines.append(f"*Added* ({len(added)}):")
        for tk, info in added:
            tag = f"{_fmt_tier(info['tier'])}{_fmt_pos(info.get('position',''))}"
            name = info.get("name") or ""
            suffix = f" — {name}" if name else ""
            lines.append(f"  • `{tk}` ({tag}){suffix}")

    if removed:
        lines.append(f"*Removed* ({len(removed)}):")
        import coverage as _cov
        refused = _cov.LAST_SYMBOL_COLLISIONS or {}
        for tk, info in removed:
            tag = f"was {_fmt_tier(info['tier'])}{_fmt_pos(info.get('position',''))}"
            name = info.get("name") or ""
            suffix = f" — {name}" if name else ""
            if tk in refused:
                # Still in Coverage Manager: refused because vendors answer for a US namesake (#712).
                suffix += f" — still in Coverage Manager; refused: {refused[tk]}"
            lines.append(f"  • `{tk}` ({tag}){suffix}")

    if tier_changed:
        lines.append(f"*Tier changed* ({len(tier_changed)}):")
        for tk, old, new in tier_changed:
            old_tag = f"{_fmt_tier(old['tier'])}{_fmt_pos(old.get('position',''))}"
            new_tag = f"{_fmt_tier(new['tier'])}{_fmt_pos(new.get('position',''))}"
            lines.append(f"  • `{tk}`: {old_tag} → {new_tag}")

    if position_changed:
        lines.append(f"*Position changed* ({len(position_changed)}):")
        for tk, old, new in position_changed:
            lines.append(
                f"  • `{tk}`: {old.get('position') or '(none)'} → "
                f"{new.get('position') or '(none)'}"
            )

    lines.append(
        "_Note: tier-changed tickers may have stale TickTick tasks in the old list "
        "(cross-list dedup blocks auto-recreation). Move manually if needed._"
    )
    text = "\n".join(lines)

    try:
        import urllib.request
        import json as __json
        req = urllib.request.Request(
            webhook,
            data=__json.dumps({"text": text}).encode("utf-8"),
            headers={"Content-Type": "application/json"},
        )
        # Retry transient network blips; preserves swallow-on-error below.
        urlopen_with_retry(req, timeout=10, label="Coverage diff alert").read()
    except Exception as exc:
        logger.error(f"Coverage diff Slack post failed: {exc}")


def _post_urgent_alert(rows: list[UrgentMoveRow], as_of: date, conn=None) -> bool:
    """
    Post the A3 Tier 1 urgent Slack alert. Returns True if delivered (or there
    was nothing to deliver / no webhook configured), False if a post FAILED —
    these are Tier 1 date moves, so the caller raises on False (fail loud).

    With SLACK_BOT_TOKEN+SLACK_CHANNEL_ID set, posts a summary header +
    one threaded parent per row and persists thread_ts via open_question
    so --check-replies can drive resolution. Falls back to webhook batched
    post otherwise. `conn` is required for the bot-token path.
    """
    if not rows:
        return True
    bot_path = bool(SLACK_BOT_TOKEN and SLACK_CHANNEL_ID and conn is not None)
    if bot_path:
        try:
            slack_post_message(
                SLACK_BOT_TOKEN,
                SLACK_CHANNEL_ID,
                blocks=build_urgent_move_summary_blocks(rows, as_of),
                text=build_urgent_move_summary_fallback(rows),
            )
            for r in rows:
                ts = slack_post_message(
                    SLACK_BOT_TOKEN,
                    SLACK_CHANNEL_ID,
                    blocks=build_urgent_move_thread_blocks(r, as_of),
                    text=build_urgent_move_thread_fallback(r),
                )
                open_question(
                    conn,
                    r.ticker,
                    r.new_date,
                    thread_ts=ts,
                    kind="urgent",
                    first_seen_iso=as_of.isoformat(),
                )
        except SlackAPIError as exc:
            logger.error(f"Urgent T1 alert Slack post failed (bot path): {exc}")
            return False
        return True
    if not SLACK_WEBHOOK_EARNINGS:
        return True
    try:
        post_slack(
            SLACK_WEBHOOK_EARNINGS,
            build_urgent_move_blocks(rows, as_of),
            build_urgent_move_fallback(rows, as_of),
        )
    except NotificationError as exc:
        logger.error(f"Urgent T1 alert Slack post failed: {exc}")
        return False
    return True


def _close_symbol_collisions(conn, cal_service, dry_run: bool) -> list:
    """Close events under a refused symbol (coverage.LAST_SYMBOL_COLLISIONS) and delete the
    calendar event of any that is still to come. Returns the closed rows."""
    import coverage as _cov
    collisions = _cov.LAST_SYMBOL_COLLISIONS
    if dry_run:
        if collisions:
            logger.info("[dry-run] would close events filed under: %s", ", ".join(sorted(collisions)))
        return []
    closed = close_symbol_collision_events(conn, collisions)
    if closed:
        logger.warning("Closed %d event(s) holding another issuer's print (#712): %s", len(closed),
                       ", ".join(f"{t}@{d}" for t, d, _ in closed))
    today_iso = date.today().isoformat()
    for ticker, event_date, gcal_id in closed:
        if not gcal_id or event_date < today_iso or cal_service is None:
            continue
        try:
            delete_calendar_event(cal_service, GOOGLE_CALENDAR_ID, gcal_id)
        except Exception as exc:  # noqa: BLE001 - one event must not stop the sync
            logger.warning(f"{ticker} {event_date}: closed, but its calendar event could not be "
                           f"deleted: {exc}")
            continue
        conn.execute("UPDATE events SET gcal_id = NULL, updated_at = datetime('now') "
                     "WHERE ticker = ? AND event_date = ?", (ticker, event_date))
        conn.commit()
        logger.info(f"{ticker} {event_date}: calendar event deleted (another issuer's print)")
    return closed


def _date_refused_by_home_listing(conn, cal_service, dry_run: bool, skip_ticktick: bool) -> None:
    """#712 follow-up: refused names (CSL Ltd, UCB SA, ...) get their next date from Yahoo by the
    home-exchange symbol, outside the events DB. Never raises: a missing date must not cost the sync."""
    import json as _json
    import coverage as _cov
    import home_listing
    if not _cov.LAST_REFUSED_INFO:
        return
    try:
        found = home_listing.lookup(_cov.LAST_REFUSED_INFO, date.today())
        if dry_run:
            for t, rec in found.items():
                logger.info(f"[dry-run] home listing: {t} ({rec['home_symbol']}) next {rec['next_date']}")
            return
        try:
            prior = _json.loads(home_listing.EXPORT.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            prior = None
        home_listing.write_export(found, prior)
        tt_cfg = None if skip_ticktick else get_ticktick_config()
        stats = home_listing.sync(conn, found, cal_service=cal_service, calendar_id=GOOGLE_CALENDAR_ID,
                                  ticktick_token=(tt_cfg or {}).get("token"))
        logger.info(f"Home-listing dates: {stats} for {', '.join(sorted(found))}")
    except Exception as exc:  # noqa: BLE001
        logger.warning(f"Home-listing dates failed (sync continues): {exc}")


def run(
    dry_run: bool = False,
    backfill: bool = False,
    skip_ticktick: bool = False,
    skip_heartbeat: bool = False,
):
    """Main sync: collect earnings data, sync to calendar, store estimate snapshots."""
    start_ts = time.monotonic()

    # --- Load coverage ---
    coverage = load_coverage()
    if not coverage:
        logger.error("No tickers loaded. Check Coverage Manager exports or tickers.txt.")
        sys.exit(1)

    # For Finnhub queries, include all tiers (we filter on output, not input)
    all_tickers = [t.ticker for t in coverage]
    # Build lookup for tier info
    coverage_map = {t.ticker: t for t in coverage}

    # --- Validate config ---
    missing = []
    if not FINNHUB_API_KEY:
        missing.append("FINNHUB_API_KEY")
    if not GOOGLE_CALENDAR_ID:
        missing.append("GOOGLE_CALENDAR_ID")
    if missing:
        logger.error(f"Missing required config: {', '.join(missing)}")
        logger.error("Copy .env.example to .env and fill in your values.")
        sys.exit(1)

    # --- Set up clients ---
    try:
        fh_client = get_finnhub_client()
    except FinnhubError as exc:
        logger.error(f"Failed to initialize Finnhub client: {exc}")
        sys.exit(1)

    conn = init_db()
    _alert_coverage_stale_if_needed(conn, compute_coverage_freshness())
    # HARD STOP before any Calendar/TickTick/DB write and before the snapshot
    # is re-baselined. See _assert_coverage_not_collapsed.
    _assert_coverage_not_collapsed(conn, coverage)
    _alert_coverage_changes_if_needed(conn, coverage)

    # Close past-dated events on names that have left the universe. Ordering is
    # load-bearing: this runs AFTER the collapse guard, so a broken exports read
    # aborts before it can close every open event in the database. It is also
    # the only lane that can notice these — the alerting loops all skip a ticker
    # absent from `coverage_map`, so leaving the universe otherwise removes an
    # event from every path that would ever resolve it. 51 of 160 past-dated
    # unreported rows were in that state on 2026-08-06, the oldest 98 days.
    _departed = close_departed_events(
        conn, {t.ticker for t in coverage}, date.today().isoformat())
    if _departed:
        logger.info("Closed %d departed-ticker event(s) as delisted", len(_departed))

    # Re-derive tier on future rows from live coverage. Same ordering rule as
    # close_departed_events and for the same reason: it runs AFTER the collapse
    # guard, so a broken exports read aborts before it can demote the universe
    # out of Tier 1/2. It must also run BEFORE the TickTick creation query and
    # every other `tier <= 2` gate below, which is the whole point — a row
    # promoted here gets its task in this same run. See the docstring for the
    # class of bug it closes (LLY, 2Q26).
    _restamped = restamp_tiers_from_coverage(
        conn, {t.ticker: t.tier for t in coverage}, date.today().isoformat())

    cal_service = None
    if not dry_run:
        try:
            cal_service = get_calendar_service()
        except Exception as exc:
            logger.error(f"Failed to initialize Google Calendar service: {exc}")
            sys.exit(1)

    # Board #712: close rows filed under a symbol a US issuer owns (CSL, UCB, MED, MOVE),
    # BEFORE close_departed_events would label the past ones "delisted". Needs cal_service:
    # a future row's calendar event goes too, or it reminds JP of another company's print.
    _close_symbol_collisions(conn, cal_service, dry_run)
    _date_refused_by_home_listing(conn, cal_service, dry_run, skip_ticktick)

    # --- Determine date range ---
    today = date.today()
    if backfill:
        from_date = (today - timedelta(days=30)).isoformat()
    else:
        from_date = (today - timedelta(days=14)).isoformat()
    to_date = (today + timedelta(days=90)).isoformat()

    # --- Preflight: index tagged calendar events by gcal_id so we can
    #     detect DB/calendar date drift without an extra GET per event. ---
    cal_start_by_id: dict[str, str] = {}
    if cal_service:
        try:
            from config import CALENDAR_PAGE_SIZE
            preflight_min = (today - timedelta(days=30)).isoformat() + "T00:00:00Z"
            preflight_max = (today + timedelta(days=120)).isoformat() + "T00:00:00Z"
            page_token = None
            while True:
                r = cal_service.events().list(
                    calendarId=GOOGLE_CALENDAR_ID,
                    privateExtendedProperty="earningsAgent=true",
                    timeMin=preflight_min,
                    timeMax=preflight_max,
                    singleEvents=True,
                    maxResults=CALENDAR_PAGE_SIZE,
                    pageToken=page_token,
                ).execute()
                for e in r.get("items", []):
                    start = e.get("start", {})
                    d = start.get("date") or start.get("dateTime", "")[:10]
                    if d:
                        cal_start_by_id[e["id"]] = d
                page_token = r.get("nextPageToken")
                if not page_token:
                    break
            logger.info(f"Preflight indexed {len(cal_start_by_id)} tagged calendar events")
        except Exception as exc:
            logger.warning(f"Calendar preflight failed; drift detection disabled: {exc}")

    # --- Fetch earnings (Finnhub + FMP merged) ---
    # Fetched UNFILTERED (same requests either way: both calendars are
    # date-ranged), then split. Everything below sees only the coverage
    # universe, exactly as before; names outside it only get a consensus
    # snapshot (board #380 - the pre-print record a miss streak needs).
    _all_events = _fetch_earnings_source(
        fh_client, all_tickers, from_date, to_date, dry_run=dry_run,
        match_all=True,
    )
    _universe = {t.upper() for t in all_tickers}
    earnings = [e for e in _all_events if e["symbol"].upper() in _universe]
    _wide = [e for e in _all_events if e["symbol"].upper() not in _universe]
    # The provider counts logged above now describe the whole market, so
    # restate them for the universe: a provider silently dropping TRACKED
    # names must stay visible here.
    _by_src: dict[str, int] = {}
    for e in earnings:
        _by_src[e.get("source", "?")] = _by_src.get(e.get("source", "?"), 0) + 1
    logger.info(
        f"Universe events after split: {len(earnings)} "
        f"(by winning source: {dict(sorted(_by_src.items()))})"
    )
    try:
        _n = record_wide_estimate_snapshots(conn, _wide, today.isoformat())
        logger.info(
            f"Wide estimate capture: {len(_wide)} non-universe events, "
            f"{_n} changed snapshot(s) written"
        )
    except sqlite3.Error as exc:
        # Additive lane: never cost the sync. Logged loudly, not swallowed.
        logger.error(f"Wide estimate capture FAILED (sync continues): {exc}")

    new_count = 0
    updated_count = 0
    actuals_count = 0
    skip_count = 0
    snapshot_date = today.isoformat()
    # Actuals collected during this sync for Slack + TickTick downstream
    sync_results: list[ResultRow] = []
    # A3: Tier 1 date moves that land within 5 business days
    urgent_moves: list[UrgentMoveRow] = []

    for e in earnings:
        ticker = e["symbol"].upper()
        earnings_date = e["date"]
        hour = e.get("hour")
        eps_est = e.get("epsEstimate")
        eps_act = e.get("epsActual")
        rev_est = e.get("revenueEstimate")
        rev_act = e.get("revenueActual")
        quarter = date_to_quarter(earnings_date)

        # Resolve tier
        info = coverage_map.get(ticker)
        tier = info.tier if info else 3
        company_name = info.company_name if info else None
        source_fingerprint = f"{ticker}:{earnings_date}"

        has_actuals = eps_act is not None or rev_act is not None

        # Phantom / duplicate-listing guard. Once this ticker's reporting
        # quarter has been recorded with actuals and posted (reported=1), any
        # *other* Finnhub entry for the same quarter at a different date is
        # noise: a date-flapping forward listing (Finnhub double-lists names
        # like ICLR — real 2026-05-27 actuals + a phantom 2026-06-xx with no
        # actuals) or a same-quarter duplicate. Processing it re-posts the
        # actuals every run and churns the calendar. Skip it outright so the
        # reported row stays authoritative.
        reported_quarter = find_reported_event_for_quarter(conn, ticker, quarter)
        if reported_quarter and reported_quarter["event_date"] != earnings_date:
            logger.info(
                f"Skipping {'phantom' if not has_actuals else 'duplicate'} "
                f"Finnhub entry {ticker} {earnings_date} ({quarter}) — already "
                f"reported on {reported_quarter['event_date']}"
            )
            continue

        # Record estimate snapshot for revision tracking
        if eps_est is not None or rev_est is not None:
            record_estimate_snapshot(
                conn, ticker, earnings_date, snapshot_date, eps_est, rev_est
            )

        # Look up existing event (by exact date first, then nearby)
        existing = find_existing_event(conn, ticker, earnings_date)
        if not existing:
            existing = find_event_for_ticker_near_date(conn, ticker, earnings_date)

        # yfinance hour fallback: when Finnhub didn't publish timing for an
        # upcoming Tier 1/2 event, try to infer it from yfinance's earnings
        # datetime time-of-day. Only run for upcoming events (Finnhub often
        # has empty hour for past events too, but those don't need calendar
        # corrections). Reuse a cached value from DB to avoid hammering
        # yfinance on every sync. Does NOT touch event_hour or date_confirmed
        # — keeps Finnhub-canonical semantics intact.
        hour_yf: str | None = None
        call_dt_iso: str | None = None
        call_source_val: str | None = None
        is_upcoming = (not has_actuals) and earnings_date >= today.isoformat()
        if not hour and is_upcoming and tier <= 2:
            cached_yf = (existing or {}).get("event_hour_yf") if existing else None
            if cached_yf:
                hour_yf = cached_yf
            else:
                try:
                    inferred = fetch_yfinance_hour_for_date(ticker, earnings_date)
                    if inferred:
                        hour_yf = inferred
                        logger.info(
                            f"yfinance fallback timing for {ticker} {earnings_date}: {hour_yf}"
                        )
                except Exception as exc:
                    logger.debug(f"yfinance hour fallback failed for {ticker}: {exc}")

        # Conference call timestamp — descriptive context for the calendar
        # event description. Anchored to the press-release earnings_date;
        # the call may be the same day (common) or the next business day
        # (UFPT pattern: AMC release Mon, BMO call Tue). Fetched for
        # upcoming Tier 1/2 events only. Cached in DB to avoid re-querying.
        if is_upcoming and tier <= 2:
            cached_call = (existing or {}).get("call_datetime_utc") if existing else None
            if cached_call:
                call_dt_iso = cached_call
                call_source_val = (existing or {}).get("call_source")
            else:
                try:
                    call_dt = fetch_yfinance_call_for_date(ticker, earnings_date)
                    if call_dt is not None:
                        call_dt_iso = call_dt.isoformat()
                        call_source_val = "yfinance"
                        logger.info(
                            f"yfinance call timestamp for {ticker} "
                            f"(release {earnings_date}): {call_dt_iso}"
                        )
                except Exception as exc:
                    logger.debug(f"yfinance call fetch failed for {ticker}: {exc}")

        if existing:
            # --- Check if actuals just came in ---
            if has_actuals and not existing["reported"]:
                logger.info(
                    f"Actuals in: {ticker} {quarter} — "
                    f"EPS: ${eps_act:.2f} vs ${eps_est:.2f} est"
                    if eps_act is not None and eps_est is not None
                    else f"Actuals in: {ticker} {quarter}"
                )

                gcal_id = existing["gcal_id"]
                # The actuals may have landed on a DIFFERENT date than the
                # stored event — e.g. FMP wins with actuals on the real date
                # while the calendar still sits on Finnhub's earlier estimate
                # (existing may have been matched by near-date lookup). If so,
                # MOVE the calendar event (create-first, see _move_calendar_event)
                # so Calendar/SQLite/Slack agree. Respect a date lock.
                date_moved = existing["event_date"] != earnings_date

                if not dry_run and gcal_id and cal_service:
                    if date_moved and not existing.get("date_locked"):
                        # Date move: created=False is safe to persist (the old
                        # event stays put and calendar-stale heals the date).
                        gcal_id, _ = _move_calendar_event(
                            cal_service, ticker, gcal_id, earnings_date, hour,
                            quarter=quarter, eps_est=eps_est, eps_act=eps_act,
                            rev_est=rev_est, rev_act=rev_act, tier=tier,
                            source_fingerprint=source_fingerprint,
                            hour_yf=hour_yf, call_dt_iso=call_dt_iso,
                        )
                    else:
                        if date_moved:  # locked: keep date, just restamp
                            logger.warning(
                                f"Locked: {ticker} {quarter} actuals on "
                                f"{earnings_date} but date_locked=1 — not moving "
                                f"calendar from {existing['event_date']}"
                            )
                        try:
                            new_summary, new_description, _ = expected_calendar_state(
                                ticker, hour, eps_est, eps_act, rev_est, rev_act,
                                quarter=quarter, tier=tier,
                                source_fingerprint=source_fingerprint,
                                earnings_date=earnings_date,
                                call_datetime_utc=call_dt_iso,
                            )
                            update_calendar_event_description(
                                cal_service, GOOGLE_CALENDAR_ID,
                                gcal_id, new_summary, new_description,
                                ticker=ticker, quarter=quarter,
                                source_fingerprint=source_fingerprint,
                                tier=tier,
                            )
                            logger.info(f"Updated calendar event with actuals for {ticker}")
                        except CalendarError as exc:
                            logger.error(f"Failed to update event for {ticker}: {exc}")

                # Persist actuals (reported=False — flipped to 1 only after
                # Slack succeeds) and queue the beat/miss alert.
                _record_actuals(
                    conn, today, sync_results,
                    ticker=ticker, earnings_date=earnings_date, hour=hour,
                    quarter=quarter, eps_est=eps_est, eps_act=eps_act,
                    rev_est=rev_est, rev_act=rev_act, tier=tier,
                    company_name=company_name,
                    source_fingerprint=source_fingerprint, hour_yf=hour_yf,
                    call_dt_iso=call_dt_iso, call_source=call_source_val,
                    gcal_id=gcal_id, info=info, dry_run=dry_run,
                )
                actuals_count += 1
                continue

            # --- Check if date or timing changed ---
            date_changed = existing["event_date"] != earnings_date
            hour_changed = existing.get("event_hour") != hour

            # Calendar drift: DB agrees with Finnhub but the calendar event
            # itself is parked at an old date (happens when a prior run
            # backfilled DB from calendar without pushing Finnhub's update).
            calendar_stale = False
            existing_gcal_id = existing.get("gcal_id")
            if (
                tier <= 2
                and existing_gcal_id
                and existing_gcal_id in cal_start_by_id
            ):
                cal_start = cal_start_by_id[existing_gcal_id]
                if cal_start != earnings_date:
                    calendar_stale = True
                    logger.info(
                        f"Calendar drift: {ticker} {quarter} "
                        f"calendar={cal_start}, Finnhub={earnings_date}. Recreating."
                    )

            if not date_changed and not hour_changed and not calendar_stale:
                skip_count += 1
                continue

            # D2: respect human override. If the event is date-locked, do
            # not delete+recreate the calendar event even when Finnhub
            # disagrees. Log a single WARNING per drift so the user knows
            # the lock is suppressing an update.
            if existing.get("date_locked"):
                logger.warning(
                    f"Locked: {ticker} {quarter} date_locked=1 — "
                    f"NOT moving calendar. DB={existing['event_date']}, "
                    f"Finnhub={earnings_date}"
                )
                skip_count += 1
                continue

            old_date = existing["event_date"]
            old_gcal_id = existing["gcal_id"]

            if date_changed:
                logger.info(
                    f"Date changed: {ticker} {quarter} moved from "
                    f"{old_date} -> {earnings_date}"
                )
                if tier == 1:
                    biz_days = _business_days_until(earnings_date, today)
                    if 0 <= biz_days <= A3_URGENT_BIZ_DAYS:
                        urgent_moves.append(UrgentMoveRow(
                            ticker=ticker,
                            company_name=company_name or "",
                            old_date=old_date,
                            new_date=earnings_date,
                            hour=hour,
                            biz_days_until=biz_days,
                            source="sync",
                        ))
            if hour_changed:
                logger.info(
                    f"Timing changed: {ticker} {quarter} on {earnings_date} "
                    f"({existing.get('event_hour') or 'TBD'} -> {hour or 'TBD'})"
                )

            # Only manage calendar events for Tier 1 and Tier 2. Use the shared
            # create-first/delete-second helper so a failed create can't orphan
            # the event (date move or same-date shape recreate both go through
            # it). When there's no old event to move, just create.
            if tier <= 2 and not dry_run and cal_service:
                if old_gcal_id:
                    gcal_id, created = _move_calendar_event(
                        cal_service, ticker, old_gcal_id, earnings_date, hour,
                        quarter=quarter, eps_est=eps_est, eps_act=eps_act,
                        rev_est=rev_est, rev_act=rev_act, tier=tier,
                        source_fingerprint=source_fingerprint,
                        hour_yf=hour_yf, call_dt_iso=call_dt_iso,
                    )
                    # Same-date shape recreate that FAILED to create: don't
                    # advance DB state, or hour/date/stale checks all read false
                    # next run and the wrong-shape calendar is hidden. Leave the
                    # row untouched so the next sync re-detects hour drift and
                    # retries. (Date moves are safe — calendar-stale heals them.)
                    if not created and not date_changed and not calendar_stale:
                        logger.warning(
                            f"Shape recreate failed for {ticker} {quarter} "
                            f"(same date {earnings_date}) — leaving DB to retry"
                        )
                        continue
                else:
                    try:
                        gcal_id = create_calendar_event(
                            cal_service, GOOGLE_CALENDAR_ID, ticker,
                            earnings_date, hour,
                            quarter=quarter, eps_estimate=eps_est,
                            eps_actual=eps_act, revenue_estimate=rev_est,
                            revenue_actual=rev_act, tier=tier,
                            source_fingerprint=source_fingerprint,
                            hour_yf=hour_yf, call_datetime_utc=call_dt_iso,
                        )
                    except CalendarError as exc:
                        logger.error(f"Failed to create updated event for {ticker}: {exc}")
                        gcal_id = None
            elif tier <= 2:
                gcal_id = old_gcal_id  # dry-run / no cal_service: keep current id
            else:
                gcal_id = existing.get("gcal_id")

            # Date/hour/calendar-drift fix on an EXISTING row: never touch the
            # reported flag here. Recomputing it as has_actuals could un-report
            # a previously-reported event if the fetched actuals momentarily
            # flap to null (→ a spurious re-post). Only _record_actuals /
            # run_check_results may transition actuals→reported.
            upsert_event(
                conn, ticker, earnings_date, hour,
                gcal_id if tier <= 2 else existing.get("gcal_id"),
                quarter=quarter, eps_estimate=eps_est, eps_actual=eps_act,
                rev_estimate=rev_est, rev_actual=rev_act,
                reported=bool(existing["reported"]),
                tier=tier, company_name=company_name,
                source_fingerprint=source_fingerprint,
                event_hour_yf=hour_yf,
                call_datetime_utc=call_dt_iso,
                call_source=call_source_val,
            )
            updated_count += 1

        else:
            # --- Brand new event ---
            # Only create calendar events for Tier 1 and Tier 2
            gcal_id = None

            if tier <= 2:
                # Check Google Calendar API to prevent duplicates when DB is lost
                if not dry_run and cal_service:
                    cal_event = find_calendar_event(
                        cal_service, GOOGLE_CALENDAR_ID, ticker, earnings_date,
                        source_fingerprint=source_fingerprint,
                    )
                    if cal_event:
                        gcal_id = cal_event.get("id")
                        # Compare the calendar event's actual start date against
                        # Finnhub's current date. If Finnhub has moved the event,
                        # delete and recreate so calendar + DB stay in sync.
                        cal_start = cal_event.get("start", {})
                        cal_start_date = (
                            cal_start.get("date")
                            or cal_start.get("dateTime", "")[:10]
                        )
                        if cal_start_date and cal_start_date != earnings_date:
                            logger.info(
                                f"Stale calendar event for {ticker}: "
                                f"calendar={cal_start_date}, Finnhub={earnings_date}. Recreating."
                            )
                            # Create-first/delete-second so a failed create
                            # can't orphan the event. Date move: created=False
                            # is safe (calendar-stale heals the date next run).
                            gcal_id, _ = _move_calendar_event(
                                cal_service, ticker, gcal_id, earnings_date, hour,
                                quarter=quarter, eps_est=eps_est, eps_act=eps_act,
                                rev_est=rev_est, rev_act=rev_act, tier=tier,
                                source_fingerprint=source_fingerprint,
                                hour_yf=hour_yf, call_dt_iso=call_dt_iso,
                            )
                            # No DB row but a calendar event existed (backfill).
                            # If actuals are present this is a just-reported
                            # result — route through the shared path so it gets
                            # a beat/miss post and reported flips only after
                            # Slack, never silently here.
                            if has_actuals:
                                _record_actuals(
                                    conn, today, sync_results,
                                    ticker=ticker, earnings_date=earnings_date,
                                    hour=hour, quarter=quarter, eps_est=eps_est,
                                    eps_act=eps_act, rev_est=rev_est, rev_act=rev_act,
                                    tier=tier, company_name=company_name,
                                    source_fingerprint=source_fingerprint,
                                    hour_yf=hour_yf, call_dt_iso=call_dt_iso,
                                    call_source=call_source_val, gcal_id=gcal_id,
                                    info=info, dry_run=dry_run,
                                )
                            else:
                                upsert_event(
                                    conn, ticker, earnings_date, hour, gcal_id,
                                    quarter=quarter, eps_estimate=eps_est,
                                    eps_actual=eps_act, rev_estimate=rev_est,
                                    rev_actual=rev_act, reported=False,
                                    tier=tier, company_name=company_name,
                                    source_fingerprint=source_fingerprint,
                                    event_hour_yf=hour_yf,
                                    call_datetime_utc=call_dt_iso,
                                    call_source=call_source_val,
                                )
                            updated_count += 1
                            continue

                        # Date matches — but the calendar event itself may
                        # be stale relative to current Finnhub state (hour
                        # just got populated, actuals just came in, tier
                        # reclassified, fingerprint missing). Decide whether
                        # to patch in place or recreate based on the kind
                        # of drift: 'shape' drift (all-day<->timed, or
                        # bmo<->amc) requires delete+recreate because
                        # update_calendar_event_description doesn't touch
                        # start/end/reminders.
                        exp_summary, exp_description, exp_props = expected_calendar_state(
                            ticker, hour, eps_est, eps_act, rev_est, rev_act,
                            quarter=quarter, tier=tier,
                            source_fingerprint=source_fingerprint,
                            hour_yf=hour_yf,
                            earnings_date=earnings_date,
                            call_datetime_utc=call_dt_iso,
                        )
                        effective_hour = hour or hour_yf or ""
                        drift = calendar_event_drift_kind(
                            cal_event, exp_summary, exp_description, exp_props,
                            effective_hour,
                        )
                        if drift == "shape":
                            if not dry_run:
                                # Same-date shape recreate via the create-first
                                # helper (no orphan on create failure).
                                gcal_id, created = _move_calendar_event(
                                    cal_service, ticker, gcal_id, earnings_date,
                                    hour, quarter=quarter, eps_est=eps_est,
                                    eps_act=eps_act, rev_est=rev_est,
                                    rev_act=rev_act, tier=tier,
                                    source_fingerprint=source_fingerprint,
                                    hour_yf=hour_yf, call_dt_iso=call_dt_iso,
                                )
                                if not created:
                                    # Don't backfill a DB row for a wrong-shape
                                    # event — leave it absent so the next run
                                    # re-enters this path and retries.
                                    logger.warning(
                                        f"Shape recreate failed for {ticker} "
                                        f"{quarter} (backfill) — leaving for retry"
                                    )
                                    continue
                                logger.info(
                                    f"Recreated calendar event for {ticker} "
                                    f"{quarter} (shape drift)"
                                )
                            else:
                                logger.info(
                                    f"  [dry-run] Would recreate {ticker} {quarter} "
                                    f"(shape drift): {cal_event.get('summary')!r} -> {exp_summary!r}"
                                )
                        elif drift == "text":
                            if not dry_run:
                                try:
                                    update_calendar_event_description(
                                        cal_service, GOOGLE_CALENDAR_ID, gcal_id,
                                        exp_summary, exp_description,
                                        ticker=ticker, quarter=quarter,
                                        source_fingerprint=source_fingerprint,
                                        tier=tier,
                                    )
                                    logger.info(
                                        f"Patched calendar event text for {ticker} "
                                        f"{quarter}: "
                                        f"{cal_event.get('summary')!r} -> {exp_summary!r}"
                                    )
                                except CalendarError as exc:
                                    logger.warning(
                                        f"Could not patch stale text for {ticker}: {exc}"
                                    )
                            else:
                                logger.info(
                                    f"  [dry-run] Would patch text for {ticker} {quarter}: "
                                    f"{cal_event.get('summary')!r} -> {exp_summary!r}"
                                )

                        # Backfill DB from an existing calendar event (no DB
                        # row). If actuals are present, route through the shared
                        # result path (post + reported-after-Slack) instead of
                        # silently marking reported here.
                        if has_actuals:
                            _record_actuals(
                                conn, today, sync_results,
                                ticker=ticker, earnings_date=earnings_date,
                                hour=hour, quarter=quarter, eps_est=eps_est,
                                eps_act=eps_act, rev_est=rev_est, rev_act=rev_act,
                                tier=tier, company_name=company_name,
                                source_fingerprint=source_fingerprint,
                                hour_yf=hour_yf, call_dt_iso=call_dt_iso,
                                call_source=call_source_val, gcal_id=gcal_id,
                                info=info, dry_run=dry_run,
                            )
                        else:
                            upsert_event(
                                conn, ticker, earnings_date, hour, gcal_id,
                                quarter=quarter, eps_estimate=eps_est,
                                eps_actual=eps_act, rev_estimate=rev_est,
                                rev_actual=rev_act, reported=False,
                                tier=tier, company_name=company_name,
                                source_fingerprint=source_fingerprint,
                                event_hour_yf=hour_yf,
                                call_datetime_utc=call_dt_iso,
                                call_source=call_source_val,
                            )
                        logger.info(f"Backfilled DB from calendar for {ticker} {quarter}")
                        skip_count += 1
                        continue

                logger.info(f"New earnings: {ticker} {quarter} on {earnings_date} ({hour or hour_yf or 'time TBD'}) [Tier {tier}]")

                if not dry_run and cal_service:
                    try:
                        gcal_id = create_calendar_event(
                            cal_service, GOOGLE_CALENDAR_ID, ticker,
                            earnings_date, hour,
                            quarter=quarter, eps_estimate=eps_est,
                            eps_actual=eps_act, revenue_estimate=rev_est,
                            revenue_actual=rev_act, tier=tier,
                            source_fingerprint=source_fingerprint,
                            hour_yf=hour_yf,
                            call_datetime_utc=call_dt_iso,
                        )
                    except CalendarError as exc:
                        logger.error(f"Failed to create calendar event for {ticker}: {exc}")
                        continue
            else:
                logger.debug(f"New earnings (Tier 3, no calendar): {ticker} {quarter} on {earnings_date}")

            if has_actuals:
                # Brand-new event that ALREADY has actuals — typically a name
                # FMP surfaced that Finnhub never put in SQLite (the breadth
                # case the merge exists for). Route it through the same path as
                # existing-event actuals so it gets a beat/miss post and is
                # marked reported only after Slack — never silently reported.
                _record_actuals(
                    conn, today, sync_results,
                    ticker=ticker, earnings_date=earnings_date, hour=hour,
                    quarter=quarter, eps_est=eps_est, eps_act=eps_act,
                    rev_est=rev_est, rev_act=rev_act, tier=tier,
                    company_name=company_name,
                    source_fingerprint=source_fingerprint, hour_yf=hour_yf,
                    call_dt_iso=call_dt_iso, call_source=call_source_val,
                    gcal_id=gcal_id, info=info, dry_run=dry_run,
                )
            else:
                upsert_event(
                    conn, ticker, earnings_date, hour, gcal_id,
                    quarter=quarter, eps_estimate=eps_est, eps_actual=eps_act,
                    rev_estimate=rev_est, rev_actual=rev_act, reported=False,
                    tier=tier, company_name=company_name,
                    source_fingerprint=source_fingerprint,
                    event_hour_yf=hour_yf,
                    call_datetime_utc=call_dt_iso,
                    call_source=call_source_val,
                )
            new_count += 1

    # --- Summary ---
    logger.info("=" * 50)
    logger.info(
        f"Done! {new_count} new, {updated_count} updated, "
        f"{actuals_count} actuals added, {skip_count} unchanged."
    )
    if dry_run:
        logger.info("(Dry run — no calendar events were actually created, updated, or deleted)")
    logger.info("=" * 50)

    # Stamp the sync heartbeat. Placed HERE, after the fetch loop has run to
    # completion without raising, and gated on the upstream having actually
    # returned rows — an empty `earnings` means Finnhub gave us nothing, which
    # is exactly the case a freshness signal must not paper over.
    #
    # `dry_run` still stamps, and that is correct rather than an oversight:
    # --populate-db-only aliases to dry_run and DOES write the database
    # ("DB writes only, no external side effects"), so the DB really was
    # synced. Withholding the stamp there would make the reconcile abort after
    # a populate that genuinely refreshed the rows it reads.
    #
    # See storage.LAST_SYNC_KEY for why row-level `updated_at` cannot answer
    # this question.
    if earnings:
        mark_sync_completed(conn)
    else:
        logger.warning(
            "Earnings fetch returned 0 rows — NOT stamping the sync heartbeat. "
            "Downstream staleness guards will treat this DB as unrefreshed."
        )

    # --- Notify on any newly-reported actuals detected during this sync ---
    if sync_results and not dry_run:
        logger.info(f"Notifying on {len(sync_results)} actuals detected during sync")
        posted = notify_results(conn, sync_results, today)
        if not posted:
            # The beat/miss post is primary user-facing output. Leave the rows
            # reported=0 (retry next run) AND raise so the workflow goes red and
            # the if:failure() Slack fires — a silent warning wouldn't satisfy
            # the 24h-awareness goal (mirrors run_check_results).
            conn.close()
            raise RuntimeError(
                f"Daily-sync results Slack post failed for {len(sync_results)} "
                f"actual(s) on {today.isoformat()} — left reported=0 for retry"
            )
        # Flip reported=1 only AFTER Slack succeeds, so a failed post leaves
        # the rows unmarked for the next run to retry (mirrors
        # run_check_results — the actuals branch upserts reported=False).
        for r in sync_results:
            conn.execute(
                "UPDATE events SET reported = 1, unseen_run_count = 0, "
                "updated_at = datetime('now') "
                "WHERE ticker = ? AND event_date = ?",
                (r.ticker, r.event_date),
            )
        conn.commit()
        # The automatic report path never closed its Slack question - see
        # resolve_reported_questions(). Sweeping here both closes the ones just marked and
        # backfills any left open by earlier runs.
        n_resolved = resolve_reported_questions(conn)
        if n_resolved:
            print(f"  resolved {n_resolved} question thread(s) whose event has reported")
        # Move-give-up alert: rows whose deferral window expired but yfinance
        # still produced no usable move. These are in sync_results because
        # _should_defer_post returned False (event too old to keep waiting).
        gave_up = [r for r in sync_results if r.move is None]
        if gave_up:
            _alert_move_unavailable(gave_up, today)

    # --- B2: unseen-ticker detection ---
    # For every Tier 1/2 upcoming-30d event in DB, check whether Finnhub
    # surfaced it this run. Increment a per-event counter and alert when it
    # hits 2 consecutive daily syncs. Tickers not in current coverage are
    # skipped to avoid noise from Coverage Manager drops.
    unseen_ok = True
    if not dry_run:
        seen_pairs = {
            (e.get("symbol", "").upper(), e.get("date"))
            for e in earnings
        }
        horizon_iso = (today + timedelta(days=30)).isoformat()
        # date_locked / date_confirmed / announcement_url ride along because the
        # ALERT decision depends on them (see _unseen_alert_suppressed). The counter
        # below deliberately does NOT — it stays unconditional telemetry.
        cur = conn.execute(
            "SELECT ticker, event_date, company_name, tier, unseen_run_count, "
            "date_locked, date_confirmed, announcement_url "
            "FROM events "
            "WHERE tier <= 2 AND event_date >= ? AND event_date <= ? "
            f"AND {OPEN_EVENT_SQL}",
            (today.isoformat(), horizon_iso),
        )
        persistent_unseen: list[UnseenRow] = []
        b2_rows = cur.fetchall()
        # Ask Finnhub BY SYMBOL about anything the US-only bulk calendar missed:
        # a name re-homed to its foreign primary listing (ARGX -> ARGX.BR, board
        # #450) is absent from the bulk feed but still answers a symbol query on
        # the free tier. Date confirmation only — see probe_foreign_listing_dates.
        bulk_unseen = [
            (r[0], r[1]) for r in b2_rows
            if r[0] in coverage_map and (r[0], r[1]) not in seen_pairs
        ]
        if bulk_unseen:
            seen_pairs |= probe_foreign_listing_dates(fh_client, bulk_unseen)
        for row in b2_rows:
            (ticker, event_date, company_name, tier_val, prev_count,
             row_locked, row_confirmed, row_announcement) = row
            if ticker not in coverage_map:
                continue
            if (ticker, event_date) in seen_pairs:
                if prev_count and prev_count > 0:
                    conn.execute(
                        "UPDATE events SET unseen_run_count = 0 "
                        "WHERE ticker = ? AND event_date = ?",
                        (ticker, event_date),
                    )
                    # The escalation anchor is scoped to ONE streak. Leaving it
                    # behind would make the next streak's alerts compare against
                    # the old streak's high-water mark and stay silent until it
                    # was exceeded (Codex R3 P1, 2026-07-25).
                    kv_delete(
                        conn, _unseen_escalation_key(ticker, event_date)
                    )
                continue
            new_count = (prev_count or 0) + 1
            conn.execute(
                "UPDATE events SET unseen_run_count = ? "
                "WHERE ticker = ? AND event_date = ?",
                (new_count, ticker, event_date),
            )
            if new_count < UNSEEN_STALE_RUNS:
                continue
            # The counter above is unconditional telemetry. Whether to ALERT
            # is a separate decision that has to respect what the operator
            # already told us in the thread — before 2026-07-25 it didn't,
            # so `ignore`/`snooze`/`wait`/`lock` were silent no-ops here and
            # INMD re-alerted for 8 straight runs after being locked.
            q = get_question_snapshot(conn, ticker, event_date)
            suppressed = _unseen_alert_suppressed(
                q, today,
                date_locked=row_locked,
                date_confirmed=row_confirmed,
                announcement_url=row_announcement,
            )
            if suppressed:
                logger.info(
                    f"B2: {ticker} {event_date} still unseen "
                    f"(run {new_count}) — not alerting: {suppressed}"
                )
                continue
            if _live_unseen_thread(q):
                last_esc = kv_get(
                    conn, _unseen_escalation_key(ticker, event_date)
                )
                last_esc = int(last_esc) if last_esc else None
                if not _unseen_escalation_due(new_count, last_esc):
                    logger.info(
                        f"B2: {ticker} {event_date} still unseen "
                        f"(run {new_count}) — question already open, last "
                        f"escalated at {last_esc}, next at "
                        f"{(last_esc or 1) * 2}"
                    )
                    continue
            persistent_unseen.append(UnseenRow(
                ticker=ticker,
                company_name=company_name or "",
                event_date=event_date,
                tier=tier_val,
                miss_count=new_count,
            ))
        conn.commit()

        if persistent_unseen:
            logger.warning(
                f"B2: {len(persistent_unseen)} Tier 1/2 event(s) missing from "
                f"Finnhub for 2+ consecutive runs"
            )
            # Unseen-ticker alerts route to the status-reports channel.
            unseen_channel = SLACK_STATUS_CHANNEL_ID or SLACK_CHANNEL_ID
            unseen_webhook = SLACK_WEBHOOK_STATUS or SLACK_WEBHOOK_EARNINGS
            bot_path = bool(SLACK_BOT_TOKEN and unseen_channel)
            if bot_path:
                try:
                    slack_post_message(
                        SLACK_BOT_TOKEN,
                        unseen_channel,
                        blocks=build_unseen_summary_blocks(persistent_unseen, today),
                        text=build_unseen_summary_fallback(persistent_unseen),
                    )
                    for u in persistent_unseen:
                        prior = get_question_snapshot(
                            conn, u.ticker, u.event_date
                        )
                        live = _live_unseen_thread(prior)
                        # Only an unseen question's own age is meaningful here;
                        # inheriting an xcheck question's first_seen would
                        # mis-date the card.
                        first_seen = (
                            prior.get("question_first_seen")
                            if prior and prior.get("slack_question_kind") == "unseen"
                            else None
                        ) or today.isoformat()
                        live_thread, target_channel = (
                            live if live else (None, unseen_channel)
                        )
                        ts = slack_post_message(
                            SLACK_BOT_TOKEN,
                            target_channel,
                            blocks=build_unseen_thread_blocks(
                                u, today, first_seen_iso=first_seen
                            ),
                            text=build_unseen_thread_fallback(u),
                            thread_ts=live_thread,
                        )
                        if live_thread:
                            # Escalation inside the question the operator can
                            # already see and reply to. Re-opening it would
                            # only reset its age and drop the reply watermark.
                            # Record the DELIVERED count so a failed post stays
                            # due next run rather than skipping to 2x.
                            kv_set(
                                conn,
                                _unseen_escalation_key(u.ticker, u.event_date),
                                str(u.miss_count),
                            )
                            continue
                        open_question(
                            conn,
                            u.ticker,
                            u.event_date,
                            thread_ts=ts,
                            kind="unseen",
                            first_seen_iso=today.isoformat(),
                            channel_id=unseen_channel,
                        )
                except SlackAPIError as exc:
                    logger.error(f"Unseen-ticker Slack post failed (bot path): {exc}")
                    unseen_ok = False
            elif unseen_webhook:
                try:
                    post_slack(
                        unseen_webhook,
                        build_unseen_blocks(persistent_unseen, today),
                        build_unseen_fallback(persistent_unseen, today),
                    )
                except NotificationError as exc:
                    logger.error(f"Unseen-ticker Slack post failed: {exc}")
                    unseen_ok = False

    # --- TickTick task sync (Tier 1 + Tier 2 only) ---
    tt_stats: dict | None = None
    if not skip_ticktick:
        # Gather all Tier 1+2 events that need TickTick tasks
        cur = conn.execute(
            "SELECT ticker, event_date, event_hour, eps_estimate, rev_estimate, "
            "tier, company_name, ticktick_task_id, date_confirmed, date_locked "
            # `closed_reason IS NULL`, not the full open predicate: this pass
            # must still see REPORTED rows (their tasks get marked). It must
            # not see CLOSED ones -- a row closed earlier in this same run()
            # would otherwise have a TickTick task created for it. Codex round
            # 2 found this; the source-scanning test could not, because the
            # query names no `reported` predicate at all to scan for.
            f"FROM events WHERE tier <= 2 AND closed_reason IS NULL "
            f"AND event_date >= ? "
            "ORDER BY event_date, ticker",
            (today.isoformat(),)
        )
        ticktick_events = []
        for row in cur.fetchall():
            ticker = row[0]
            # Look up position from coverage so Tier 1 events can be split
            # into Portfolio vs Researching TickTick lists.
            info = coverage_map.get(ticker)
            position = info.position if info else ""
            ticktick_events.append({
                "ticker": ticker,
                "event_date": row[1],
                "event_hour": row[2],
                "eps_estimate": row[3],
                "rev_estimate": row[4],
                "tier": row[5],
                "company_name": row[6],
                "ticktick_task_id": row[7],
                # Confirmation state decides whether the task gets a date at
                # all (JP 2026-07-24: no date in TickTick until confirmed).
                "date_confirmed": row[8],
                "date_locked": row[9],
                "position": position,
                "sector": info.sector if info else "",
                "subsector": info.subsector if info else "",
            })

        if ticktick_events:
            # Classification / review-type tags from birth (board #800).
            # `load()` never raises; an absent export adds nothing.
            tt_stats = sync_ticktick_tasks(
                conn, ticktick_events, dry_run=dry_run,
                classification=classification_tags.load())
        else:
            logger.info("No Tier 1/2 future events for TickTick")
    else:
        logger.info("TickTick sync skipped (--no-ticktick)")

    # --- A3: post urgent Tier 1 alert (if any) ---
    # NB: keep conn OPEN here — the bot-token path persists thread_ts via
    # open_question(conn, ...). (conn.close() was previously *before* this,
    # which would hit a closed DB on the bot path.)
    urgent_ok = True
    if urgent_moves:
        logger.warning(
            f"A3: {len(urgent_moves)} Tier 1 date move(s) within "
            f"{A3_URGENT_BIZ_DAYS} business days"
        )
        if not dry_run:
            urgent_ok = _post_urgent_alert(urgent_moves, today, conn=conn)

    conn.close()

    # Critical Tier-1/2 alert delivery failures fail the workflow (and skip the
    # success heartbeat below): urgent T1 date moves inside 5 business days, and
    # persistent-unseen Tier-1/2 events missing from Finnhub. Dedup/counters are
    # left intact so the next run retries.
    if not urgent_ok or not unseen_ok:
        failed = []
        if not urgent_ok:
            failed.append(f"urgent T1 move ({len(urgent_moves)})")
        if not unseen_ok:
            failed.append("persistent-unseen")
        raise RuntimeError(
            f"Critical alert delivery failed: {', '.join(failed)} — left for retry"
        )

    # --- Heartbeat ---
    if not skip_heartbeat and not dry_run and SLACK_WEBHOOK_EARNINGS:
        stats: dict[str, object] = {
            "events": len(earnings),
            "new": new_count,
            "updated": updated_count,
            "actuals": actuals_count,
            "unchanged": skip_count,
        }
        if tt_stats is not None:
            stats["tt"] = (
                f"{tt_stats.get('created', 0)} new / "
                f"{tt_stats.get('errors', 0)} err"
            )
        # Abnormal-counts rule (HEALTH_REPORTING.md §4.2): a ~1094-ticker
        # universe over the full sync window essentially never yields ZERO
        # merged events — a 0 here is a provider outage returning 200-empty
        # (the failure mode A1's cap-hit guard can't see), not a quiet day.
        hb_status, hb_warnings = "ok", []
        if len(earnings) == 0:
            hb_status = "partial"
            hb_warnings.append(
                "0 events from Finnhub+FMP across the full window — provider outage?"
            )
        post_heartbeat(
            SLACK_WEBHOOK_EARNINGS,
            "Daily sync",
            stats,
            duration_sec=time.monotonic() - start_ts,
            status=hb_status,
            warnings=hb_warnings,
        )


# ---------------------------------------------------------------------------
# Weekly digest
# ---------------------------------------------------------------------------


def run_weekly_digest(dry_run: bool = False):
    """Assemble the weekly digest, post to Slack, and write HTML for email drafting."""
    coverage = load_coverage()
    if not coverage:
        logger.error("No tickers loaded. Cannot build digest.")
        sys.exit(1)

    conn = init_db()
    digest = build_weekly_digest(conn, coverage)
    conn.close()

    blocks = build_slack_blocks(digest)
    fallback = build_slack_fallback_text(digest)
    html_body = build_email_html(digest)
    text_body = build_email_text(digest)

    # Write HTML + plaintext for Gmail MCP drafting
    DIGEST_HTML_PATH.write_text(html_body, encoding="utf-8")
    text_path = DIGEST_HTML_PATH.with_suffix(".txt")
    text_path.write_text(text_body, encoding="utf-8")
    logger.info(f"Digest HTML written to {DIGEST_HTML_PATH}")
    logger.info(f"Digest plaintext written to {text_path}")

    if dry_run:
        logger.info("=" * 50)
        logger.info("DRY RUN — Slack payload preview:")
        logger.info(fallback)
        for block in blocks:
            if block.get("type") == "section":
                logger.info(f"  [section] {block['text']['text'][:200]}")
            elif block.get("type") == "header":
                logger.info(f"  [header] {block['text']['text']}")
            elif block.get("type") == "context":
                for el in block.get("elements", []):
                    logger.info(f"  [context] {el.get('text', '')[:200]}")
            elif block.get("type") == "divider":
                logger.info("  [divider]")
        logger.info("=" * 50)
        logger.info("(Dry run — no Slack post, no email draft created)")
        return

    if not SLACK_WEBHOOK_EARNINGS:
        logger.warning("SLACK_WEBHOOK_EARNINGS not set — skipping Slack post.")
    else:
        try:
            post_slack(SLACK_WEBHOOK_EARNINGS, blocks, fallback)
        except NotificationError as exc:
            logger.error(f"Slack digest post failed: {exc}")

    logger.info("Weekly digest complete. Run Gmail MCP draft creation "
                f"using content from {DIGEST_HTML_PATH}")


# ---------------------------------------------------------------------------
# Portfolio earnings-season progress + forward calendar
# ---------------------------------------------------------------------------


def _post_reported_ping(conn, progress, as_of) -> None:
    """Tell #portfolio, briefly, that a name it cares about has reported.

    Never raises: this is a secondary notification and the #earnings card has
    already landed by the time it runs. Every failure path logs loudly rather
    than passing silently — a ping that quietly stops is indistinguishable from
    a quiet week, which is the failure mode this whole lane was built to avoid.
    """
    from config import SLACK_PORTFOLIO_CHANNEL_ID

    if not (SLACK_BOT_TOKEN and SLACK_PORTFOLIO_CHANNEL_ID):
        logger.warning(
            "Season progress: #portfolio ping SKIPPED — %s unset. The "
            "#earnings card posted normally.",
            "SLACK_BOT_TOKEN" if not SLACK_BOT_TOKEN else "SLACK_PORTFOLIO_CHANNEL_ID",
        )
        return

    try:
        seeded = is_announce_seeded(conn, progress)
        fresh = select_unannounced(conn, progress)

        if not seeded:
            # First run of a season: record everyone as announced without
            # posting. Otherwise the very first run pings 50 names at once.
            mark_announced(conn, progress)
            conn.commit()
            logger.info(
                "Season progress: seeded the #portfolio announce set with %d "
                "name(s); no retroactive pings.", len(progress.reported),
            )
            return

        if not fresh:
            logger.info("Season progress: no new names to announce to #portfolio.")
            return

        blocks = build_reported_ping(fresh, progress)
        names = ", ".join(r.ticker for r in fresh)
        slack_post_message(
            SLACK_BOT_TOKEN,
            SLACK_PORTFOLIO_CHANNEL_ID,
            blocks=blocks,
            text=f"{names} reported",
        )
        mark_announced(conn, progress)
        conn.commit()
        logger.info("Season progress: announced %s to #portfolio.", names)

    except Exception as exc:  # noqa: BLE001 — secondary lane, never gate on it
        logger.error(
            "Season progress: #portfolio ping FAILED (%s). The #earnings card "
            "posted normally; these names will be re-announced next run.", exc,
        )


def run_season_progress(
    dry_run: bool = False,
    as_of: date | None = None,
    forward_calendar: bool = False,
    force: bool = False,
):
    """Post the portfolio season-progress card, and on Sunday the forward
    calendar alongside it.

    Two cadences share one collector (JP 2026-08-09):

    * **Weekday** — posts ONLY when a Portfolio/Researching name has newly
      reported since the last post. A quiet evening is silent; the watermark in
      `kv_store` is what makes that decision, and it advances only after the
      post succeeds, so a Slack outage re-announces rather than swallowing a
      day's reporters.
    * **Sunday** (`--forward-calendar`) — posts unconditionally, full standings
      plus the week ahead. "Nothing changed" is exactly the answer the Sunday
      post exists to give, so it must not be gated on change.
    """
    as_of = as_of or date.today()

    coverage = load_coverage()
    if not coverage:
        logger.error("No tickers loaded. Cannot build season progress.")
        sys.exit(1)
    coverage_map = {t.ticker.upper(): t for t in coverage}

    conn = init_db()
    try:
        progress = collect_season(conn, coverage_map, as_of)

        if progress.in_scope == 0:
            # collect_season already logged the cause. Refuse to post: an empty
            # roster renders as a finished season, which is the most misleading
            # thing this card could say.
            logger.error(
                "Season progress: empty in-scope roster — refusing to post."
            )
            sys.exit(1)

        # A season's first run settles everything silently rather than
        # announcing the whole quarter as "just reported".
        if not is_seeded(conn, progress):
            seed_watermark(conn, progress)
            conn.commit()
            logger.info(
                "Season progress: seeded the %s watermark with %d reported "
                "name(s).", progress.season, len(progress.reported),
            )
            if not forward_calendar and not force:
                return

        # Names not yet shown WITH a resolved reaction. Computed before the
        # price fetch so a quiet evening costs nothing.
        unsettled = select_unsettled(conn, progress)
        progress.fresh = unsettled

        if not forward_calendar and not unsettled and not force:
            logger.info(
                "Season progress: nothing new to say about %s "
                "(%d of %d reported, all reactions already posted) — silent.",
                progress.season, len(progress.reported), progress.scheduled,
            )
            return

        attach_reactions(progress.reported, as_of)

        blocks = build_progress_blocks(
            progress, fresh_only=not (forward_calendar or force)
        )
        if forward_calendar:
            blocks.append({"type": "divider"})
            blocks.extend(build_forward_calendar_blocks(progress))

        fallback = (
            f"{progress.season} earnings season — {len(progress.reported)} of "
            f"{progress.scheduled} reported, {len(progress.upcoming)} to come"
        )

        if dry_run:
            logger.info("=" * 50)
            logger.info("DRY RUN — season progress payload preview:")
            logger.info(fallback)
            for block in blocks:
                if block.get("type") == "section":
                    logger.info("  [section]\n%s", block["text"]["text"])
                elif block.get("type") == "header":
                    logger.info("  [header] %s", block["text"]["text"])
                elif block.get("type") == "context":
                    for el in block.get("elements", []):
                        logger.info("  [context] %s", el.get("text", ""))
            logger.info("=" * 50)
            logger.info("(Dry run — no Slack post, watermark NOT advanced)")
            return

        if not SLACK_WEBHOOK_EARNINGS:
            logger.warning(
                "SLACK_WEBHOOK_EARNINGS not set — skipping season-progress post."
            )
            return

        post_slack(SLACK_WEBHOOK_EARNINGS, blocks, fallback)

        # The terse #portfolio ping (JP 2026-08-10). Runs AFTER the #earnings
        # card and never gates it: #earnings is the deliverable, and a bot-token
        # failure on a secondary notification must not cost the main card.
        _post_reported_ping(conn, progress, as_of)

        # Post-then-mark, matching the results lane: a failed post raises above
        # this line and the same reporters are announced on the next run.
        mark_settled(conn, progress, as_of)
        conn.commit()
        logger.info(
            "Season progress posted: %d of %d reported, %d shown as new, "
            "%d to come.",
            len(progress.reported), progress.scheduled,
            len(progress.fresh), len(progress.upcoming),
        )
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Consensus Metrics Preview (StreetAccount §9A) — additive, run() untouched
# ---------------------------------------------------------------------------


# Preview destinations. Each keeps its OWN dedup ledger, because one shared
# key across two channels means a failure on either one is remembered as a
# success for both — the portfolio card would go silently missing forever
# while #street-account looked healthy.
PREVIEW_DEST_STREET_ACCOUNT = "street_account"
PREVIEW_DEST_PORTFOLIO = "portfolio"
PREVIEW_DEST_CORE = "core_coverage"


def _link_previews_in_ticktick(conn, rows) -> None:
    """Put each row's preview-page link in its TickTick task note, once.

    New tasks get the line from build_task_content; this backfills tasks that
    existed before the line did. kv_store marks a task done so the 3x-a-day
    runs do not re-read it. Best-effort: TickTick trouble never costs Slack.
    """
    import time
    import ticktick as tt
    cfg = tt.get_ticktick_config()
    token = cfg["token"] if cfg else None
    if not token:
        logger.warning("Preview links: TICKTICK_ACCESS_TOKEN unset — task notes not linked")
        return
    todo = []
    for r in rows:
        if r.tier > 2:
            continue
        key = f"preview_note_linked:{r.ticker}:{r.event_date}"
        if kv_get(conn, key):
            continue
        pointer = conn.execute(
            f"SELECT ticktick_task_id FROM events WHERE ticker = ? AND event_date = ? "
            f"AND {OPEN_EVENT_SQL}",
            (r.ticker, r.event_date),
        ).fetchone()
        if pointer and pointer[0]:
            todo.append((r, pointer[0], key))
    if not todo:
        return
    try:
        projects = tt._list_all_projects(token)
    except Exception as exc:  # noqa: BLE001
        logger.error("Preview links: TickTick project list failed (%s)", exc)
        return
    linked = 0
    for r, task_id, key in todo:
        q = tt._reporting_quarter(r.event_date)
        for p in projects:
            if not p.get("name", "").startswith(f"{q} Earnings"):
                continue
            try:
                res = tt.ensure_note_line(token, p["id"], task_id, tt.preview_line(r.ticker))
            except Exception as exc:  # noqa: BLE001
                logger.error("Preview links: %s failed (%s); stopping", r.ticker, exc)
                return
            if res is False:
                continue          # not in this list; try the sibling
            kv_set(conn, key, date.today().isoformat())
            linked += 1
            time.sleep(1.0)       # TickTick: 100/min AND 300 per 5 min
            break
    logger.info("Preview links: %d of %d task note(s) linked", linked, len(todo))


def _preview_kv_key(dest: str, ticker: str, event_date: str) -> str:
    """kv_store key for one (destination, ticker, event) preview post.

    #street-account keeps the ORIGINAL un-namespaced key shape. Re-keying it
    would orphan every existing mark and re-post the whole open window once.
    """
    if dest == PREVIEW_DEST_STREET_ACCOUNT:
        return f"consensus_preview_posted:{ticker}:{event_date}"
    return f"consensus_preview_posted:{dest}:{ticker}:{event_date}"


# Codex round 19: at least this many attempted tickers with ZERO consensus is
# a vendor failure, not a run of uncovered names.
SYSTEMIC_EMPTY_MIN = 5


def run_snapshot_consensus(dry_run: bool = False) -> dict:
    """Snapshot the forward ANNUAL Street consensus for every open event whose
    release is still ahead (board #298 Phase A). Writes `consensus_snapshot`
    rows only -- no rendering, no Slack card changes.

    FMP keeps no estimate history, so a pre-print consensus that is not
    captured now is lost for good; that is why this runs on every daily sync
    and covers all tiers. See consensus_snapshot.py.

    - Empty window -> returns without a single FMP call (and without needing
      the key).
    - `--dry-run` lists the window and makes ZERO FMP calls.
    - FMP_API_KEY unset with a non-empty window -> exit 1, so the workflow's
      alert fires rather than the snapshots silently not being taken.
    - Some tickers failed (e.g. 429 after the 5/15/30 s backoff) -> a
      best-effort #status-reports summary; the run still succeeds, because the
      next run retries while the event is ahead.
    - EVERY ticker failed -> raise, so the step fails and its alert fires: that
      is a systemic outage (bad key, plan change), not a flaky name.
    """
    from datetime import datetime, timezone
    from zoneinfo import ZoneInfo
    from consensus_snapshot import (
        export_snapshot_file,
        make_fmp_fetcher,
        merge_snapshot_file,
        select_snapshot_window,
        snapshot_annual_consensus,
    )

    now = datetime.now(timezone.utc)
    # Event dates are ET calendar dates; the runner clock is UTC.
    today = now.astimezone(ZoneInfo("America/New_York")).date()

    conn = init_db()
    # CI side-persistence (Codex round 3; see consensus_snapshot.py): the
    # workflow restores the newest `consensus-snapshots` artifact to this path;
    # merge it BEFORE snapshotting and export the whole table after, so the
    # artifact stays cumulative. Unset (local runs) -> neither happens.
    side_file = os.environ.get("CONSENSUS_SNAPSHOT_FILE", "").strip()
    merge_failed = None
    if side_file and not dry_run and os.path.exists(side_file):
        try:
            added = merge_snapshot_file(conn, side_file)
            logger.info("Consensus snapshot: merged %d row(s) from %s", added, side_file)
        except Exception as exc:  # noqa: BLE001 -- snapshot anyway, fail after
            merge_failed = exc
            logger.error("Consensus snapshot: merge of %s FAILED: %s", side_file, exc)
    try:
        window = select_snapshot_window(conn, today, now)
        if dry_run:
            logger.info(
                "[dry-run] Consensus snapshot would fetch %d ticker(s): %s",
                len(window), ", ".join(f"{t}@{d}" for t, d in window) or "(none)",
            )
            return {"tickers": len(window), "dry_run": True}
        if not window:
            logger.info("Consensus snapshot: nothing in the pre-release window")
            return {"tickers": 0}
        if not FMP_API_KEY:
            logger.error(
                "Consensus snapshot: FMP_API_KEY unset with %d ticker(s) in the "
                "window -- pre-print consensus NOT captured", len(window))
            sys.exit(1)

        # Codex r8: a FRESH clock read -- `now` above predates the side-DB
        # merge and the window query; passing it would backdate every cutoff
        # check and taken_at (15:59:55 captured, fetch made after 16:00 ET).
        summary = snapshot_annual_consensus(
            conn, today, make_fmp_fetcher(conn, FMP_API_KEY, today),
            now=datetime.now(timezone.utc))
        undelivered = None

        if summary["errors"]:
            webhook = SLACK_WEBHOOK_STATUS or SLACK_WEBHOOK_EARNINGS
            failed = ", ".join(f"`{t}` {st}" for t, st in summary["failed"][:15])
            more = len(summary["failed"]) - 15
            text = (
                f":warning: *Consensus snapshot* — {summary['errors']} of "
                f"{summary['tickers']} ticker(s) failed; their pre-print consensus "
                f"was not captured this run. A ticker is retried on a later run ONLY "
                f"while its pre-release cutoff is still ahead -- for today's AMC or "
                f"tomorrow's names this may have been the LAST chance. {failed}"
                + (f" +{more} more" if more > 0 else "")
            )
            # ⛑ Codex round 19: the partial-failure notice was best-effort, and a
            # failed or impossible delivery was only a log line -- while the step
            # stayed green, so the workflow's own Slack + email steps (keyed on
            # the step's outcome) never ran either. Undeliverable now FAILS the
            # step, which hands the alert to those out-of-band channels.
            delivered = False
            if webhook:
                try:
                    post_slack(
                        webhook,
                        [{"type": "section", "text": {"type": "mrkdwn", "text": text}}],
                        text,
                    )
                    delivered = True
                except Exception as exc:  # noqa: BLE001 -- escalated below
                    logger.error("Consensus snapshot: status post failed: %s", exc)
            else:
                logger.warning("Consensus snapshot: no status webhook; %s", text)
            if not delivered:
                undelivered = RuntimeError(
                    f"Consensus snapshot: {summary['errors']} ticker(s) failed and "
                    f"the status notice could not be delivered -- failing the step "
                    f"so the workflow's Slack/email alert fires instead")

        if summary.get("aborted"):
            # Circuit breaker / budget tripped (Codex round 1): systemic, so the
            # step must fail and its alert fire -- a partial snapshot must not
            # read as a healthy run.
            raise RuntimeError(
                f"Consensus snapshot ABORTED ({summary['aborted']}): "
                f"{summary['skipped']} of {summary['tickers']} ticker(s) not attempted"
            )
        attempted = summary["tickers"] - summary.get("skipped_post_cutoff", 0)
        if attempted and summary["ok"] + summary["empty"] == 0:
            raise RuntimeError(
                f"Consensus snapshot: every one of {summary['tickers']} FMP "
                f"fetch(es) failed ({summary['failed'][:5]}) -- systemic, not a "
                f"flaky ticker"
            )
        # ⛑ Codex round 19: an HTTP-200 `[]` for EVERY ticker (plan change,
        # endpoint regression) counted as `empty`, never as an error, so a run
        # that captured nothing at all passed as healthy. One uncovered name is
        # a fact about that company; no coverage across a real window is a fact
        # about the vendor. The floor keeps a tiny window of genuinely
        # uncovered names from alarming.
        if attempted >= SYSTEMIC_EMPTY_MIN and summary["ok"] == 0:
            raise RuntimeError(
                f"Consensus snapshot: 0 of {attempted} attempted ticker(s) returned "
                f"consensus ({summary['empty']} empty, {summary['errors']} failed) "
                f"-- systemic, not a run of uncovered names"
            )
        if undelivered is not None:
            raise undelivered
        return summary
    finally:
        # Export even when the step is failing (all-failed, breaker, no key):
        # the rows already written must reach the side artifact. Never after a
        # failed merge -- that export would drop the rows only the old file has.
        export_failed = None
        if side_file and not dry_run and merge_failed is None:
            try:
                n = export_snapshot_file(conn, side_file)
                logger.info("Consensus snapshot: exported %d row(s) to %s", n, side_file)
                # Codex r8: the side upload is gated on THIS marker, not on
                # the step outcome -- a timed-out step reports `failure` and
                # would republish the untouched restored file.
                gh_out = os.environ.get("GITHUB_OUTPUT", "").strip()
                if gh_out:
                    with open(gh_out, "a", encoding="utf-8") as fh:
                        fh.write("exported=true\n")
            except Exception as exc:  # noqa: BLE001 -- re-raised below, loudly
                export_failed = exc
                logger.error("Consensus snapshot: export to %s FAILED: %s", side_file, exc)
                # Codex round 4: the file on disk is now the RESTORED old copy;
                # left in place the upload would publish it as the newest
                # artifact. Remove it so the upload (if-no-files-found: error)
                # fails too, and nothing stale is published.
                try:
                    os.remove(side_file)
                except FileNotFoundError:
                    pass
        conn.close()
        # Codex round 5: checked HERE, not on the normal path only -- every
        # exit of this command (dry-run return, empty-window return, missing
        # key sys.exit, breaker / all-failed raise, normal return) passes
        # through `finally`. An unmergeable side file is removed so the upload
        # (if-no-files-found: error) cannot republish it as the newest.
        if merge_failed is not None:
            try:
                os.remove(side_file)
            except FileNotFoundError:
                pass
            raise RuntimeError(
                f"Consensus snapshot: merge of {side_file} failed "
                f"({merge_failed}); side artifact NOT refreshed")
        if export_failed is not None:
            # Non-zero for the step, so its Slack/email alerts fire. (Raised
            # from `finally`, so an in-flight error is chained as __context__
            # and the traceback still shows both.)
            raise RuntimeError(
                f"Consensus snapshot: export to {side_file} failed "
                f"({export_failed}); side artifact NOT refreshed")


def run_merge_consensus_snapshots() -> int:
    """Merge the restored `consensus-snapshots` side file into the DB, and
    nothing else. Board #298 Phase B prerequisite (Codex 2026-10-01 round 5).

    The square reads pre-print snapshots from the DB. If a day's earnings-db
    save is lost, those rows survive only in the side artifact -- and until
    this existed they were merged back only inside `--snapshot-consensus`,
    which runs AFTER the daily sync has posted results and never runs in
    post_earnings_check at all. So both workflows now restore the side file
    and run this BEFORE any step that can post a results card.

    - CONSENSUS_SNAPSHOT_FILE unset (local runs) -> no-op.
    - File absent (bootstrap, branch run, or a failed restore that already
      alerted on its own outcome) -> logged loudly, no-op.
    - Unreadable file -> raises, so the step's outcome-keyed alert fires.
      Never deletes or rewrites the side file: `--snapshot-consensus` owns
      its lifecycle (and removes an unmergeable one before the upload).
    INSERT OR IGNORE on an immutable PK, so re-merging later is a no-op.
    """
    from consensus_snapshot import merge_snapshot_file

    side_file = os.environ.get("CONSENSUS_SNAPSHOT_FILE", "").strip()
    if not side_file:
        logger.info("Consensus snapshot merge: CONSENSUS_SNAPSHOT_FILE unset -- skipped")
        return 0
    if not os.path.exists(side_file):
        logger.warning(
            "Consensus snapshot merge: %s not present (bootstrap or failed restore) "
            "-- results this run see only the snapshots already in the DB", side_file)
        return 0
    conn = init_db()
    try:
        added = merge_snapshot_file(conn, side_file)
    finally:
        conn.close()
    logger.info("Consensus snapshot merge: %d new row(s) from %s", added, side_file)
    return added


def run_consensus_preview(
    dry_run: bool = False,
    days_ahead: int = 3,
    ticker: str | None = None,
):
    """Build + post the pre-earnings consensus-metrics preview.

    Core fields are free/cached (yfinance + SQLite + Coverage Manager). The
    revenue beat rate additionally uses FMP's /stable/earnings when FMP_API_KEY
    is set (verified Starter-available 2026-07-12); the estimate count/range
    stays n/a (quarterly analyst-estimates is Starter-gated).

    Dedup: kv_store `consensus_preview_posted:TICKER:EVENT_DATE`. Post-then-mark
    (mark only after a successful Slack post) so a failed post retries; only
    rows actually included in the posted payload are marked.
    --dry-run writes the JSON export but posts nothing and marks nothing.
    """
    import json
    from pathlib import Path

    coverage = load_coverage()
    if not coverage:
        logger.error("No tickers loaded. Cannot build consensus preview.")
        sys.exit(1)
    coverage_map = {t.ticker: t for t in coverage}

    conn = init_db()

    from config import SLACK_CORE_COVERAGE_CHANNEL_ID, SLACK_PORTFOLIO_CHANNEL_ID
    from consensus_preview import PREVIEW_POSITIONS
    from coverage import load_core_tickers
    import preview_pages

    # Which destinations can actually receive a post this run. A destination
    # whose credentials are missing is logged loudly and skipped — never
    # treated as posted.
    destinations: list[str] = []
    if SLACK_WEBHOOK_STREET_ACCOUNT:
        destinations.append(PREVIEW_DEST_STREET_ACCOUNT)
    else:
        logger.warning(
            "Consensus preview: #street-account SKIPPED — "
            "SLACK_WEBHOOK_STREET_ACCOUNT unset."
        )
    if SLACK_BOT_TOKEN and SLACK_PORTFOLIO_CHANNEL_ID:
        destinations.append(PREVIEW_DEST_PORTFOLIO)
    else:
        logger.warning(
            "Consensus preview: #portfolio SKIPPED — %s unset.",
            "SLACK_BOT_TOKEN" if not SLACK_BOT_TOKEN
            else "SLACK_PORTFOLIO_CHANNEL_ID",
        )
    if SLACK_BOT_TOKEN and SLACK_CORE_COVERAGE_CHANNEL_ID:
        destinations.append(PREVIEW_DEST_CORE)
    else:
        logger.warning(
            "Consensus preview: #earnings-core-coverage SKIPPED — %s unset.",
            "SLACK_BOT_TOKEN" if not SLACK_BOT_TOKEN
            else "SLACK_CORE_COVERAGE_CHANNEL_ID",
        )

    # The original scope (Tier 1 OR a preview Position) feeds #street-account,
    # #portfolio and the sa-monitor export UNCHANGED. JP 2026-10-15 widened
    # only two things: #earnings-core-coverage gets every Core=Y name, and every
    # TickTick earnings task (Tier 1/2) gets a public preview page in its note.
    reporters = select_upcoming_reporters(
        conn, coverage, days_ahead=days_ahead, max_tier=1,
        positions=PREVIEW_POSITIONS, ticker=ticker,
    )
    base_keys = {(r.ticker, r.event_date) for r in reporters}
    core_set = load_core_tickers()
    if not core_set:
        logger.warning("Consensus preview: Core=Y set is EMPTY (Coverage Manager "
                       "metadata unreadable?) — #earnings-core-coverage gets nothing")
    if not ticker:
        seen = set(base_keys)
        for r in select_upcoming_reporters(conn, coverage, days_ahead=days_ahead,
                                           max_tier=3):
            key = (r.ticker, r.event_date)
            if key in seen:
                continue
            if r.tier <= 2 or r.ticker.upper() in core_set:
                reporters.append(r)
                seen.add(key)
        reporters.sort(key=lambda r: (r.event_date, r.ticker))

    def _in_scope(dest: str, ticker_: str, event_date_: str) -> bool:
        if dest == PREVIEW_DEST_CORE:
            return ticker_.upper() in core_set
        return (ticker_, event_date_) in base_keys

    pages_dir = Path(__file__).parent / "docs" / "preview"
    built_today = preview_pages.built_on(pages_dir, date.today().isoformat())

    # Dedup (live runs only — dry-run must never consult/mutate the ledger,
    # so a preview is re-previewable on demand). A reporter stays pending
    # while ANY enabled destination still owes it a post; each destination
    # then filters again at post time against its own ledger.
    if not dry_run and reporters:
        pending = []
        for r in reporters:
            owed = [
                d for d in destinations
                if _in_scope(d, r.ticker, r.event_date)
                and not kv_get(conn, _preview_kv_key(d, r.ticker, r.event_date))
            ]
            # A page is rebuilt once a day so its price/setup is current.
            if not owed and built_today.get(r.ticker.upper()) != r.event_date:
                owed = ["page"]
            if not owed:
                logger.info(
                    f"Preview already posted for {r.ticker} {r.event_date} "
                    "to every enabled destination; skipping"
                )
                continue
            pending.append(r)
        reporters = pending

    # Revenue beat rate comes from FMP /stable/earnings (verified available on
    # the Starter plan 2026-07-12); estimate count/range stays n/a (Starter-
    # gated). Gate purely on the key — the endpoint is confirmed, not probed.
    fmp_ok = bool(FMP_API_KEY)
    logger.info(
        "FMP revenue-beat %s", "ON" if fmp_ok else "OFF (no FMP_API_KEY)"
    )

    as_of = date.today()
    rows = assemble_preview_rows(
        conn, reporters, coverage_map,
        fmp_key=(FMP_API_KEY if fmp_ok else None),
        fmp_ok=fmp_ok,
    )

    # Window for the export mirrors the selection window (or the single event).
    if ticker and rows:
        window = {"start": as_of.isoformat(), "end": rows[0].event_date}
    else:
        window = {
            "start": as_of.isoformat(),
            "end": (as_of + timedelta(days=days_ahead)).isoformat(),
        }
    out_path = Path(__file__).parent / "exports" / "consensus_preview.json"
    # sa-monitor consumes this export; keep it to the original scope.
    base_rows = [r for r in rows if (r.ticker, r.event_date) in base_keys]
    n = write_preview_export(base_rows, out_path, window)
    logger.info(f"Wrote {n} consensus preview(s) to {out_path}")

    blocks, n_included = build_preview_blocks(base_rows, as_of)
    fallback = build_preview_fallback(base_rows, as_of)

    if dry_run:
        logger.info("=" * 50)
        logger.info("DRY RUN — consensus preview fallback text:")
        logger.info("\n" + fallback)
        logger.info("-" * 50)
        logger.info("DRY RUN — Block Kit JSON:")
        logger.info(json.dumps(blocks, indent=2))
        logger.info("=" * 50)
        logger.info("(Dry run — no Slack post, no kv_store marks)")
        conn.close()
        return

    if not rows:
        logger.info("No upcoming reporters to preview — nothing to post.")
        conn.close()
        return

    # Public pages first: a Slack card may link to them. Never fatal — a page
    # failure must not cost the Slack previews.
    try:
        written = preview_pages.write_preview_pages(rows, conn, pages_dir)
        logger.info("Wrote %d preview page(s) to %s", len(written), pages_dir)
    except Exception as exc:  # noqa: BLE001
        logger.error("Preview pages FAILED (%s); Slack previews continue", exc)
    _link_previews_in_ticktick(conn, rows)

    if not destinations:
        conn.close()
        raise NotificationError(
            "No consensus-preview destination is configured "
            "(need SLACK_WEBHOOK_STREET_ACCOUNT, or SLACK_BOT_TOKEN + "
            "SLACK_PORTFOLIO_CHANNEL_ID) — cannot post consensus preview"
        )

    failures: list[str] = []
    for dest in destinations:
        # Each destination posts only what IT still owes, and marks only what
        # it actually posted.
        owed = [
            r for r in rows
            if _in_scope(dest, r.ticker, r.event_date)
            and not kv_get(conn, _preview_kv_key(dest, r.ticker, r.event_date))
        ]
        if not owed:
            logger.info("Consensus preview: %s is up to date; nothing to post.", dest)
            continue

        d_blocks, d_included = build_preview_blocks(owed, as_of, quote=dest == PREVIEW_DEST_CORE)
        d_fallback = build_preview_fallback(owed, as_of)
        if dest == PREVIEW_DEST_CORE:
            d_blocks.append(preview_pages.links_context_block(owed[:d_included]))

        try:
            if dest == PREVIEW_DEST_STREET_ACCOUNT:
                post_slack(SLACK_WEBHOOK_STREET_ACCOUNT, d_blocks, d_fallback)
            else:
                slack_post_message(
                    SLACK_BOT_TOKEN,
                    SLACK_CORE_COVERAGE_CHANNEL_ID if dest == PREVIEW_DEST_CORE
                    else SLACK_PORTFOLIO_CHANNEL_ID,
                    blocks=d_blocks,
                    text=d_fallback,
                )
        except Exception as exc:  # noqa: BLE001 — one dead channel must not
            # cost the other its post, and must never mark as sent.
            failures.append(dest)
            logger.error(
                "Consensus preview: post to %s FAILED (%s). Nothing marked; "
                "these %d name(s) retry next run: %s",
                dest, exc, len(owed), ", ".join(r.ticker for r in owed),
            )
            continue

        # Post-then-mark, and mark ONLY rows actually in the posted payload
        # (build_preview_blocks stops at the Slack block cap and returns how
        # many it included, in order). Overflow rows stay unmarked so the next
        # run re-posts them — they are never silently dropped-yet-marked.
        posted_rows = owed[:d_included]
        if d_included < len(owed):
            overflow = owed[d_included:]
            logger.warning(
                "Consensus preview overflow (%s): posted %d of %d rows (Slack "
                "block cap); %d left unmarked for the next run: %s",
                dest, d_included, len(owed), len(overflow),
                ", ".join(r.ticker for r in overflow),
            )
        for r in posted_rows:
            kv_set(
                conn,
                _preview_kv_key(dest, r.ticker, r.event_date),
                f"posted:{as_of.isoformat()}",
            )
        logger.info(
            "Posted consensus preview for %d name(s) to %s",
            len(posted_rows), dest,
        )

    conn.close()
    if failures and len(failures) == len(destinations):
        raise NotificationError(
            "Consensus preview failed to post to every destination: "
            + ", ".join(failures)
        )


# ---------------------------------------------------------------------------
# Shared results notification (Slack + TickTick)
# ---------------------------------------------------------------------------


# Board #298 Phase B -- the guidance square's EDGAR enrichment.
GUIDANCE_ENRICH_BUDGET_S = 150.0
GUIDANCE_EDGAR_FAILURE_BREAKER = 5
_GUIDANCE_COHORT_POSITIONS = (
    "Portfolio", "Researching", "Ready to Buy", "Ready to Short",
    "Following for Interest",
)


def _in_guidance_cohort(r: ResultRow) -> bool:
    """v1 cohort = Tier 1 ∪ Position lists (plan v2 design verdict)."""
    return r.tier == 1 or (r.position or "") in _GUIDANCE_COHORT_POSITIONS


def _guidance_cohort_key(r: ResultRow):
    pos = r.position or ""
    rank = (_GUIDANCE_COHORT_POSITIONS.index(pos)
            if pos in _GUIDANCE_COHORT_POSITIONS else len(_GUIDANCE_COHORT_POSITIONS))
    return (r.tier, rank, r.ticker)


def attach_guidance_verdicts(
    conn, results: list[ResultRow], *, budget_s: float = GUIDANCE_ENRICH_BUDGET_S,
    clock=time.monotonic,
) -> list[str]:
    """Set ``r.guidance_verdict`` on every row; return pipeline-gap alerts.

    Cohort rows only, sorted (tier, position rank) BEFORE the budget is spent
    (plan v3 M2), so a hanging SEC costs Tier 3 detail and never a Portfolio
    name. A global wall-clock budget and a circuit breaker on EDGAR hard
    failures (v2 H2) bound the whole pass; a row left unfetched renders ⚠️
    "budget" -- never a guess. Reads the DB snapshot only: 0 FMP calls.
    """
    import consensus_snapshot as cs
    import edgar_client
    import guidance_compare as gc

    cohort = []
    for r in results:
        r.guidance_verdict = None
        if _in_guidance_cohort(r):
            cohort.append(r)
        else:
            r.guidance_verdict = gc.outside_cohort()
    cohort.sort(key=_guidance_cohort_key)

    alerts: list[str] = []
    start = clock()
    _, fail0 = edgar_client.get_request_stats()
    for r in cohort:
        if clock() - start > budget_s:
            r.guidance_verdict = gc.could_not_check("budget")
        elif edgar_client.get_request_stats()[1] - fail0 >= GUIDANCE_EDGAR_FAILURE_BREAKER:
            r.guidance_verdict = gc.could_not_check("EDGAR failing (breaker)")
        else:
            try:
                r.guidance_verdict = _guidance_verdict_for(
                    conn, r, cs, edgar_client, gc,
                    out_of_time=lambda: clock() - start > budget_s)
            except Exception as exc:  # per row: never blocks the post
                logger.warning("guidance square: %s parser/enrichment error: %s",
                               r.ticker, exc)
                r.guidance_verdict = gc.could_not_check("parser error")
        if r.guidance_verdict.state == "no_check":
            alerts.append(f"{r.ticker}: {r.guidance_verdict.reason}")
    return alerts


def _guidance_verdict_for(conn, r: ResultRow, cs, edgar_client, gc,
                          out_of_time=lambda: False):
    # The budget is re-checked between EDGAR calls, not only between rows
    # (Codex 2026-09-29 r1): one row makes up to three blocking SEC calls, so
    # a between-rows check alone let a hanging SEC overrun the budget by a
    # whole row before the results post. fetch_release_document is itself
    # several requests (headers, .txt fallback, each EX-99 candidate), so it
    # takes the same budget callback (Codex r3): overrun is now at most ONE
    # HTTP request (30-60s timeout).
    ev = conn.execute(
        "SELECT event_hour, event_hour_yf, date_confirmed FROM events "
        # A closed event never reports, so it has no cutoff to read.
        "WHERE ticker = ? AND event_date = ? AND closed_reason IS NULL",
        (r.ticker, r.event_date),
    ).fetchone()
    if ev is None:
        # No record row: the conservative 00:00 ET cutoff (unconfirmed).
        ev = (r.event_hour, None, 0)
    cutoff = cs.pre_release_cutoff(r.event_date, ev[0], ev[1], ev[2])
    status, snaps = cs.pre_release_snapshot_set(conn, r.ticker, cutoff)
    # A snapshot-pipeline gap is named BEFORE any EDGAR early return (Codex
    # r2): "no release on EDGAR" / "budget" / "fetch failed" otherwise hid a
    # missing snapshot, the a-chokepoint-some-paths-return-before class. It
    # also spends no SEC calls on a row that cannot be graded anyway.
    if status not in ("ok", "empty"):
        return gc.could_not_check(gc.snapshot_gap_reason(status))
    evd = date.fromisoformat(r.event_date)
    lo, hi = evd - timedelta(days=1), evd + timedelta(days=2)
    filing = edgar_client.find_earnings_release_filing(r.ticker, lo, hi)
    from_8k = bool(filing)
    if not filing:
        if out_of_time():
            return gc.could_not_check("budget")
        filing = edgar_client.find_results_6k(r.ticker, lo, hi)
    doc = None
    if filing:
        if out_of_time():
            return gc.could_not_check("budget")
        doc = edgar_client.fetch_release_document(r.ticker, filing,
                                                  should_stop=out_of_time)
    if not from_8k and not (doc and doc.text):
        # A foreign filer's results 6-K can carry a generic name (TSM: `tsm-20261015x6k.htm`,
        # board #654), which the filename heuristic rejects -- and a filename hit can itself be
        # unreadable (Codex r4), so this also runs when that hit yields nothing. Each unlabelled
        # 6-K in the window is used only if its DOCUMENT reads as a results release.
        finder = getattr(edgar_client, "unlabelled_6ks", None)
        if finder and out_of_time():   # the lookup is itself an SEC call (Codex r1)
            return gc.could_not_check("budget")
        for cand in (finder(r.ticker, lo, hi) if finder else []):
            if out_of_time():
                return gc.could_not_check("budget")
            got = edgar_client.fetch_release_document(r.ticker, cand,
                                                      should_stop=out_of_time)
            if got and got.text and edgar_client.looks_like_results_release(got.text):
                filing, doc = cand, got
                break
    if not filing:
        return gc.could_not_check("no release on EDGAR")
    if not doc or not doc.text:
        if out_of_time():
            return gc.could_not_check("budget")
        return gc.could_not_check("release fetch failed")
    return gc.assess(doc.text, evd, status, snaps, cs._utc_stamp(cutoff))


def _alert_guidance_gaps(alerts: list[str], as_of: date) -> None:
    """#status-reports: every ⚠️ in the square is a pipeline gap and must be
    visible outside the card too (plan section 7). Best-effort; never raises."""
    if not alerts:
        return
    webhook = SLACK_WEBHOOK_STATUS or SLACK_WEBHOOK_EARNINGS
    text = (f":warning: FY guide square ({as_of.isoformat()}): "
            f"{len(alerts)} row(s) could not be checked -- " + "; ".join(alerts[:30]))
    if not webhook:
        logger.warning("Guidance-gap alert suppressed (no webhook): %s", text)
        return
    try:
        post_slack(webhook, [{"type": "section",
                              "text": {"type": "mrkdwn", "text": text[:2900]}}], text)
    except Exception as exc:
        logger.error(f"Guidance-gap Slack post failed: {exc}")


def notify_results(
    conn, results: list[ResultRow], as_of: date
) -> bool:
    """
    Post results to Slack and update TickTick tasks for Tier 1+2 rows.
    Returns True if Slack posted successfully (or no webhook configured).

    The caller is responsible for DB updates (reported=1). This function
    only handles the outbound notification surfaces.
    """
    if not results:
        return True

    # Build a fresh coverage_map locally — historically this referenced
    # a closure variable from run(), which broke when the function was
    # called from run_check_results() (different caller, different scope).
    coverage = load_coverage()
    coverage_map = {t.ticker: t for t in coverage}

    # Population statistics on reporting cadence (season funnel). The rows in
    # `results` have not yet been flipped reported=1 in the DB (post-then-mark),
    # so pass them as `also_reported` to count the batch being announced.
    season_stats = compute_season_stats(
        conn,
        as_of,
        universe_tickers=[t.ticker for t in coverage],
        also_reported={r.ticker for r in results},
    )

    # Board #298 Phase B. The results post must NEVER depend on this feature:
    # a raise here leaves every verdict None (renders ⚠️) and alerts.
    guidance_alerts: list[str] = []
    if guidance_square_enabled():
        try:
            guidance_alerts = attach_guidance_verdicts(conn, results)
        except Exception as exc:
            logger.error(f"Guidance square enrichment failed: {exc}")
            for r in results:
                r.guidance_verdict = None
            guidance_alerts = [f"enrichment raised {type(exc).__name__}: {exc}"]

    blocks = build_results_slack_blocks(results, as_of, season_stats)
    fallback = build_results_fallback_text(results, as_of)

    posted = False
    if SLACK_WEBHOOK_EARNINGS:
        try:
            post_slack(SLACK_WEBHOOK_EARNINGS, blocks, fallback)
            posted = True
        except NotificationError as exc:
            logger.error(f"Slack results post failed: {exc}")
    # The gap alert describes THIS card's ⚠️ squares, so it is sent only once
    # the card is delivered. Sent before the post, a failing results webhook
    # (rows stay reported=0 and retry) repeated it on every run for a card
    # nobody saw (Codex 2026-10-01 round 5).
    if posted:
        _alert_guidance_gaps(guidance_alerts, as_of)
    elif not SLACK_WEBHOOK_EARNINGS:
        # We have deliverable results (non-empty, guarded above) but no webhook.
        # Historically this returned posted=True ("no retry target"), which let
        # the caller mark the rows reported=1 — so a config-missing webhook made
        # real beat/miss actuals vanish on a green run. SLACK_WEBHOOK_EARNINGS is
        # a required secret, so reaching here IS a misconfiguration: treat it as a
        # failed delivery so the caller leaves reported=0 and raises (fail-loud;
        # both call sites raise on posted=False).
        logger.error(
            "SLACK_WEBHOOK_EARNINGS not set but %d result(s) need delivery — "
            "treating as a failed post (rows stay reported=0 for retry).",
            len(results),
        )
        posted = False

    # TickTick task updates (best-effort, don't block on failures)
    tt_config = get_ticktick_config()
    if tt_config:
        tt_token: str | None = tt_config["token"]
        for r in results:
            if r.tier > 2:
                continue
            existing = find_existing_event(conn, r.ticker, r.event_date)
            task_id = existing.get("ticktick_task_id") if existing else None
            if not task_id:
                # The pointer may live on a sibling projected-date row for the
                # same reporting quarter (projected date != actual date). This
                # DB-only lookup costs nothing; the daily reconcile pass is the
                # API-scan backstop for the case where the DB lost it entirely.
                task_id = find_task_pointer_for_quarter(
                    conn, r.ticker, date_to_quarter(r.event_date)
                )
            if not task_id:
                # Fail LOUD, not silent: a Tier 1/2 name reported but we can't
                # find its TickTick task, so it won't be marked [REPORTED] here.
                # reconcile_ticktick_tasks will locate + repair it via API scan.
                logger.warning(
                    "  No TickTick task found for reported %s %s (tier %s) — "
                    "left for reconcile to backfill",
                    r.ticker, r.event_date, r.tier,
                )
                continue
            # Position is needed so Tier 1 reports go into the correct
            # Portfolio vs Researching TickTick list.
            info = coverage_map.get(r.ticker)
            r_position = info.position if info else ""
            try:
                ok = mark_task_reported(
                    tt_token,
                    task_id,
                    ticker=r.ticker,
                    event_date=r.event_date,
                    hour=r.event_hour,
                    tier=r.tier,
                    company_name=r.company_name,
                    eps_estimate=r.eps_estimate,
                    eps_actual=r.eps_actual,
                    revenue_estimate=r.rev_estimate,
                    revenue_actual=r.rev_actual,
                    move_pct=r.move.move_pct if r.move else None,
                    move_label=r.move.window_label if r.move else None,
                    position=r_position,
                )
                if ok:
                    logger.info(f"  TickTick task marked reported for {r.ticker}")
            except TickTickTokenExpired:
                logger.error(
                    "TickTick access token expired. Re-run the OAuth flow at "
                    "developer.ticktick.com and update TICKTICK_ACCESS_TOKEN."
                )
                tt_token = None
                break
            except Exception as exc:
                logger.warning(f"  TickTick update failed for {r.ticker}: {exc}")

    return posted


def run_reconcile_ticktick(dry_run: bool = False):
    """
    CLI entry for the TickTick reconcile pass. Makes the Tier 1/2 tasks a
    projection of DB truth: corrects stale dates, marks reported names
    [REPORTED], and backfills lost task pointers. `--dry-run` previews.
    """
    conn = init_db()
    try:
        # Sector map so reconcile can ensure the sector tag (Healthcare
        # Services / MedTech). The events table has no sector column, so it
        # comes from coverage.
        try:
            _cov = load_coverage()
            sector_by_ticker = {t.ticker: t.sector for t in _cov}
            position_by_ticker = {t.ticker: t.position for t in _cov}
            subsector_by_ticker = {t.ticker: t.subsector for t in _cov}
        except Exception as exc:  # coverage load is best-effort for tagging
            logger.warning(f"Coverage load failed; reconcile will skip tags: {exc}")
            sector_by_ticker = position_by_ticker = subsector_by_ticker = {}
        stats = reconcile_ticktick_tasks(
            conn, date.today(), sector_by_ticker=sector_by_ticker,
            position_by_ticker=position_by_ticker,
            subsector_by_ticker=subsector_by_ticker, dry_run=dry_run,
            # Board #800. `load()` never raises: a missing, unreadable or
            # wrong-version export is a status the reconcile reports, and the
            # classification / review tags are then left exactly as they are.
            classification=classification_tags.load(),
        )
    finally:
        conn.close()
    # Fail LOUD: a staleness abort, token expiry, or per-task write failure all
    # bump stats["errors"]. Exit non-zero so the problem is visible (the daily
    # workflow step is continue-on-error, so this surfaces without failing the
    # critical sync; a manual run sees a real non-zero exit).
    if stats.get("errors"):
        logger.error("TickTick reconcile finished with %d error(s)", stats["errors"])
        sys.exit(1)


# ---------------------------------------------------------------------------
# Same-day narrative summaries
# ---------------------------------------------------------------------------


def run_daily_summary(
    target_date: str | None = None,
    dry_run: bool = False,
    with_narrative: bool = True,
):
    """Post same-day NARRATIVE earnings summaries for Tier 1/2 coverage names.

    Sibling to `run_check_results`, not a replacement: that one posts the
    beat/miss NUMBERS, this one posts what the quarter SAID (guidance changes +
    the 2-3 things that moved the story), sourced from the company's own SEC
    8-K Item 2.02 EX-99 press release.

    Cost profile: EDGAR is free. The only metered call is one LLM request per
    name WITH a release; `--no-llm` removes even that (deterministic guidance
    extraction still runs).
    """
    target = date.fromisoformat(target_date) if target_date else date.today()

    coverage = load_coverage()
    if not coverage:
        logger.error("No tickers loaded. Cannot build summaries.")
        sys.exit(1)
    coverage_map = {t.ticker: t for t in coverage}

    conn = init_db()
    edgar_reset_request_stats()

    rows = daily_summary.build_day(
        conn, coverage_map, target, with_narrative=with_narrative
    )

    reqs, fails = edgar_get_request_stats()
    with_release = sum(1 for r in rows if r.has_release)
    logger.info(
        f"Daily summary {target.isoformat()}: {len(rows)} Tier 1/2 name(s), "
        f"{with_release} with a press release; EDGAR {reqs} req / {fails} failures"
    )
    # A total EDGAR outage must not masquerade as "nobody filed a release".
    if rows and with_release == 0 and fails:
        logger.error(
            f"EDGAR degraded: {fails}/{reqs} requests failed and zero releases "
            f"were retrieved for {len(rows)} reporting name(s)."
        )

    text = daily_summary.render_text(rows, target)
    if dry_run or not SLACK_WEBHOOK_EARNINGS:
        if not SLACK_WEBHOOK_EARNINGS and not dry_run:
            logger.warning("SLACK_WEBHOOK_EARNINGS unset - printing instead of posting.")
        # The Windows console is cp1252; the card carries emoji markers. Encode
        # defensively so a dry-run never dies on the terminal's codec.
        try:
            sys.stdout.reconfigure(encoding="utf-8", errors="replace")
        except (AttributeError, ValueError):
            pass
        print(text)
        return rows

    post_slack(
        SLACK_WEBHOOK_EARNINGS,
        daily_summary.build_slack_blocks(rows, target),
        f"Earnings summaries - {target.isoformat()}",
    )
    return rows


# ---------------------------------------------------------------------------
# Post-earnings results check
# ---------------------------------------------------------------------------


def run_check_results(
    target_date: str | None = None,
    dry_run: bool = False,
    skip_heartbeat: bool = False,
):
    """
    Detect newly-reported earnings for a specific date and alert to Slack.

    Queries Finnhub for the target date, compares to DB state, and for any
    events with actuals that aren't yet marked reported=1, computes beat/miss,
    fetches the post-earnings stock move, posts a consolidated Slack message,
    updates the Calendar event description (Tier 1+2), and marks DB reported=1.
    """
    start_ts = time.monotonic()
    target = date.fromisoformat(target_date) if target_date else date.today()
    target_iso = target.isoformat()

    coverage = load_coverage()
    if not coverage:
        logger.error("No tickers loaded. Cannot check results.")
        sys.exit(1)
    coverage_map = {t.ticker: t for t in coverage}
    all_tickers = [t.ticker for t in coverage]

    if not FINNHUB_API_KEY:
        logger.error("FINNHUB_API_KEY missing.")
        sys.exit(1)

    try:
        fh_client = get_finnhub_client()
    except FinnhubError as exc:
        logger.error(f"Failed to initialize Finnhub client: {exc}")
        sys.exit(1)

    conn = init_db()

    cal_service = None
    if not dry_run and GOOGLE_CALENDAR_ID:
        try:
            cal_service = get_calendar_service()
        except Exception as exc:
            logger.warning(f"Calendar service unavailable, skipping calendar updates: {exc}")

    # fetch_earnings iterates `while start < end`, so a single-day range returns nothing.
    # Query one day beyond the target and filter client-side. Merged source
    # (Finnhub + FMP) so FMP's timelier actuals are caught here too.
    to_iso = (target + timedelta(days=1)).isoformat()
    earnings = [
        e for e in _fetch_earnings_source(
            fh_client, all_tickers, target_iso, to_iso, dry_run=dry_run
        )
        if e.get("date") == target_iso
    ]
    logger.info(f"Earnings entries for {target_iso}: {len(earnings)}")

    new_results: list[ResultRow] = []
    skipped_no_actuals = 0
    skipped_already_reported = 0

    for e in earnings:
        ticker = e["symbol"].upper()
        eps_act = e.get("epsActual")
        rev_act = e.get("revenueActual")
        has_actuals = eps_act is not None or rev_act is not None
        if not has_actuals:
            skipped_no_actuals += 1
            continue

        event_date = e["date"]
        existing = find_existing_event(conn, ticker, event_date)
        if not existing:
            # Actuals can land on a DIFFERENT date than the stored event (e.g.
            # FMP corrects FIVE 2026-06-02 -> 2026-05-27). Match the near-date
            # row so we MOVE it (calendar-first) instead of stranding the old
            # calendar event and writing a duplicate same-quarter reported row.
            existing = find_event_for_ticker_near_date(conn, ticker, event_date)
        if existing and existing.get("reported"):
            skipped_already_reported += 1
            continue

        # Same phantom/duplicate guard as the daily sync: if this quarter is
        # already reported at a different date, this is a duplicate listing.
        reported_quarter = find_reported_event_for_quarter(
            conn, ticker, date_to_quarter(event_date)
        )
        if reported_quarter and reported_quarter["event_date"] != event_date:
            skipped_already_reported += 1
            continue

        info = coverage_map.get(ticker)
        tier = info.tier if info else (existing.get("tier", 3) if existing else 3)
        company_name = (info.company_name if info else "") or (
            existing.get("company_name") if existing else ""
        )
        hour = (existing.get("event_hour") if existing else None) or e.get("hour")
        eps_est = e.get("epsEstimate")
        if eps_est is None and existing:
            eps_est = existing.get("eps_estimate")
        rev_est = e.get("revenueEstimate")
        if rev_est is None and existing:
            rev_est = existing.get("rev_estimate")

        existing_date = existing.get("event_date") if existing else None
        gcal_id = existing.get("gcal_id") if existing else None
        locked = bool(existing and existing.get("date_locked"))
        # A locked date is a human override — respect it: record at the locked
        # date and don't move the calendar.
        record_date = existing_date if (locked and existing_date) else event_date
        date_moved = bool(existing) and existing_date != record_date
        quarter_for_event = (
            (existing.get("quarter") if existing else None)
            or date_to_quarter(record_date)
        )
        source_fingerprint = f"{ticker}:{record_date}"

        move = fetch_post_earnings_move(
            ticker, record_date, hour or (existing.get("event_hour_yf") if existing else None))

        result = ResultRow(
            ticker=ticker,
            company_name=company_name or "",
            event_date=record_date,
            event_hour=hour,
            eps_actual=eps_act,
            eps_estimate=eps_est,
            rev_actual=rev_act,
            rev_estimate=rev_est,
            tier=tier,
            move=move,
            sector=info.sector if info else "",
            subsector=info.subsector if info else "",
            position=info.position if info else "",
            call_datetime_utc=existing.get("call_datetime_utc") if existing else None,
        )
        new_results.append(result)

        if date_moved:
            # Calendar-FIRST move to the real date (mirrors run()'s actuals
            # branch) so calendar + DB agree and the same-quarter reported row
            # doesn't block cleanup of a stranded old-date event.
            if tier <= 2 and gcal_id and cal_service:
                gcal_id, _ = _move_calendar_event(
                    cal_service, ticker, gcal_id, record_date, hour,
                    quarter=quarter_for_event,
                    eps_est=eps_est, eps_act=eps_act,
                    rev_est=rev_est, rev_act=rev_act, tier=tier,
                    source_fingerprint=source_fingerprint,
                    hour_yf=existing.get("event_hour_yf") if existing else None,
                    call_dt_iso=existing.get("call_datetime_utc") if existing else None,
                )
            # Migrate the DB row to the real date (reported flips later, after
            # Slack succeeds) and drop the stale-date row.
            upsert_event(
                conn, ticker, record_date, hour, gcal_id,
                quarter=quarter_for_event,
                eps_estimate=eps_est, eps_actual=eps_act,
                rev_estimate=rev_est, rev_actual=rev_act, reported=False,
                tier=tier, company_name=company_name,
                source_fingerprint=source_fingerprint,
            )
            if existing_date and existing_date != record_date:
                conn.execute(
                    "DELETE FROM events WHERE ticker = ? AND event_date = ?",
                    (ticker, existing_date),
                )
                conn.commit()
        elif tier <= 2 and gcal_id and cal_service:
            # Same date — restamp the calendar description with actuals.
            try:
                cached_call = existing.get("call_datetime_utc") if existing else None
                new_summary, new_description, _ = expected_calendar_state(
                    ticker, hour, eps_est, eps_act, rev_est, rev_act,
                    quarter=quarter_for_event, tier=tier,
                    source_fingerprint=source_fingerprint,
                    earnings_date=record_date,
                    call_datetime_utc=cached_call,
                )
                update_calendar_event_description(
                    cal_service, GOOGLE_CALENDAR_ID, gcal_id,
                    new_summary, new_description,
                    ticker=ticker,
                    quarter=quarter_for_event,
                    source_fingerprint=source_fingerprint,
                    tier=tier,
                )
                logger.info(f"Calendar updated with actuals for {ticker}")
            except CalendarError as exc:
                logger.error(f"Failed to update calendar for {ticker}: {exc}")

    logger.info(
        f"Results scan complete: {len(new_results)} new, "
        f"{skipped_already_reported} already reported, "
        f"{skipped_no_actuals} pending actuals"
    )

    def _emit_heartbeat():
        if skip_heartbeat or dry_run or not SLACK_WEBHOOK_EARNINGS:
            return
        post_heartbeat(
            SLACK_WEBHOOK_EARNINGS,
            "Results check",
            {
                "target": target_iso,
                "new": len(new_results),
                "already_reported": skipped_already_reported,
                "pending": skipped_no_actuals,
            },
            duration_sec=time.monotonic() - start_ts,
        )

    # Split into rows ready to post (have a stock move, or too old to keep
    # waiting) and rows to defer until the next sweep. AMC events on day X
    # need close X+1, which only becomes available at the post_earnings_check
    # 22:37 UTC sweep on day X+1.
    ready: list[ResultRow] = []
    deferred: list[ResultRow] = []
    for r in new_results:
        if _should_defer_post(r.move, r.event_date, target):
            deferred.append(r)
        else:
            ready.append(r)

    if deferred:
        logger.info(
            f"Deferring {len(deferred)} result(s) until move data available: "
            + ", ".join(r.ticker for r in deferred)
        )

    # Among ready rows, separate those whose move calc gave up. They still
    # post (with "Stock data unavailable" inline) but also trigger a separate
    # #status-reports alert so the failure is loud, not silent.
    gave_up = [r for r in ready if r.move is None]
    if gave_up:
        _alert_move_unavailable(gave_up, target)

    if not ready:
        logger.info(
            f"No ready results for {target_iso} "
            f"(deferred: {len(deferred)}, already reported: {skipped_already_reported}, "
            f"pending actuals: {skipped_no_actuals})"
        )
        conn.close()
        _emit_heartbeat()
        return

    # Build + post Slack — only ready rows go out. Season funnel stats: `ready`
    # rows aren't reported=1 in the DB yet (post-then-mark), so pass them as
    # `also_reported` so season-to-date includes the batch being announced.
    season_stats = compute_season_stats(
        conn,
        target,
        universe_tickers=all_tickers,
        also_reported={r.ticker for r in ready},
    )
    blocks = build_results_slack_blocks(ready, target, season_stats)
    fallback = build_results_fallback_text(ready, target)

    if dry_run:
        logger.info("=" * 50)
        logger.info("DRY RUN — Results Slack preview:")
        logger.info(fallback)
        for block in blocks:
            btype = block.get("type")
            if btype == "section":
                logger.info(f"  [section] {block['text']['text'][:400]}")
            elif btype == "header":
                logger.info(f"  [header] {block['text']['text']}")
            elif btype == "context":
                for el in block.get("elements", []):
                    logger.info(f"  [context] {el.get('text', '')}")
            elif btype == "divider":
                logger.info("  [divider]")
        logger.info("=" * 50)
        logger.info("(Dry run — no Slack post, no DB updates)")
        conn.close()
        return

    posted = notify_results(conn, ready, target)

    # Only mark reported=True after Slack has been handled. If the post failed,
    # leave records unmarked (reported=0) so the next run retries — AND raise so
    # the workflow goes red and the if:failure() Slack alert fires. The
    # beat/miss post is the channel's primary user-facing output; a silent
    # failure there must not pass as a green run (24h-awareness goal).
    if not posted:
        conn.close()
        raise RuntimeError(
            f"Results Slack post failed for {target_iso} "
            f"({len(ready)} result(s)) — left reported=0 for retry next run"
        )

    for r in ready:
        existing = find_existing_event(conn, r.ticker, r.event_date)
        upsert_event(
            conn,
            r.ticker,
            r.event_date,
            r.event_hour,
            existing.get("gcal_id") if existing else None,
            quarter=existing.get("quarter") if existing else date_to_quarter(r.event_date),
            eps_estimate=r.eps_estimate,
            eps_actual=r.eps_actual,
            rev_estimate=r.rev_estimate,
            rev_actual=r.rev_actual,
            reported=True,
            tier=r.tier,
            company_name=r.company_name,
        )

    logger.info(f"Marked {len(ready)} results as reported in DB")
    conn.close()
    _emit_heartbeat()


# ---------------------------------------------------------------------------
# EDGAR results fallback — catch Tier 1/2 names that reported but Finnhub
# hasn't produced actuals for (the FIVE-class silent miss).
# ---------------------------------------------------------------------------

# How many days past the expected date we keep probing EDGAR for a missing
# Tier 1/2 result before giving up (covers a Fri report not seen until Mon +
# typical Finnhub backfill lag).
_MISSED_RESULTS_LOOKBACK_DAYS = 10

# Window for the DB-independent Tier-1 blind sweep: probe every Tier-1 name's
# 8-K Item 2.02 filings over the last N days, regardless of whether Finnhub
# ever created a DB row. Catches the worst miss — a name Finnhub never lists.
_TIER1_SWEEP_DAYS = 6


def run_edgar_results_fallback(dry_run: bool = False, skip_heartbeat: bool = False):
    """Detect Tier 1/2 earnings that have happened (confirmed by an SEC 8-K
    Item 2.02 filing) but for which Finnhub still has no actuals, and alert
    loudly to #earnings.

    Even with the Finnhub+FMP merge feeding `run_check_results`, both are
    commercial aggregators that can lag or park an event on the wrong date, so
    a name can report and the agent stay silent (e.g. FIVE: reported
    2026-06-03, Finnhub stuck at 2026-06-02 with no actuals — the merge fixed
    that specific case, but the failure mode remains for any name both
    providers miss). SEC EDGAR is authoritative and free — an Item 2.02 filing
    IS the earnings release. We use it as the independent backstop so important
    names can't be silently missed (see `feedback_no_silent_failures.md`).

    Alert-only by design: EDGAR confirms *that* a company reported and *when*,
    but the beat/miss figures still come from Finnhub on a later sweep (the
    daily sync's 14-day look-back posts them once Finnhub backfills). Dedup'd
    per ticker+quarter via kv_store so it alerts once, not every run.
    """
    start_ts = time.monotonic()
    today = date.today()

    coverage = load_coverage()
    if not coverage:
        logger.error("No tickers loaded. Cannot run EDGAR results fallback.")
        sys.exit(1)
    coverage_map = {t.ticker: t for t in coverage}

    conn = init_db()

    # Track EDGAR request health for this run. A systemic SEC outage makes every
    # probe return "no filing", which would make a clean "no misses" result a
    # lie. We reset here and check the failure rate at the end.
    edgar_reset_request_stats()

    # Tier 1/2 events that are overdue (date has passed, within the lookback
    # window), not yet reported, and have no actuals from Finnhub.
    lookback_iso = (today - timedelta(days=_MISSED_RESULTS_LOOKBACK_DAYS)).isoformat()
    cur = conn.execute(
        "SELECT ticker, quarter, event_date, tier, company_name "
        "FROM events "
        f"WHERE tier <= 2 AND {OPEN_EVENT_SQL} "
        "AND eps_actual IS NULL AND rev_actual IS NULL "
        "AND event_date <= ? AND event_date >= ? "
        "ORDER BY event_date",
        (today.isoformat(), lookback_iso),
    )
    candidates = cur.fetchall()
    logger.info(
        f"EDGAR results fallback: {len(candidates)} overdue Tier 1/2 "
        f"event(s) with no Finnhub actuals to probe"
    )

    confirmed_missed: list[dict] = []
    db_probed: set[str] = set()  # tickers FOUND in pass 1 (skip in pass 2); a
    #                              probed-but-EMPTY name is intentionally NOT
    #                              added, so the wider pass-2 sweep re-probes it.

    # --- Pass 1: DB candidates (Finnhub listed the event but no actuals). ---
    for ticker, quarter, event_date, tier, company_name in candidates:
        # Only probe names still in coverage (avoid noise from dropped tickers).
        if ticker not in coverage_map:
            continue
        # Dedup: alert once per ticker+quarter.
        dedup_key = f"missed_results_alerted:{ticker}:{quarter}"
        if kv_get(conn, dedup_key):
            continue
        try:
            ed = date.fromisoformat(event_date)
        except ValueError:
            continue
        # Search a small window around the expected date: a few days early
        # (companies sometimes pre-announce) through today.
        filing = find_earnings_release_filing(
            ticker, ed - timedelta(days=3), today
        )
        if not filing:
            # Foreign filer? Try the 6-K results heuristic before concluding
            # the name hasn't reported (ICLR-class).
            filing = find_results_6k(ticker, ed - timedelta(days=3), today)
        if not filing:
            # Probed-EMPTY. Pass 1's window is narrow (event_date-3 .. today).
            # If Finnhub parked the event on the WRONG (later) date, the real
            # 8-K sits BEFORE this window and pass 1 misses it. Do NOT add this
            # ticker to db_probed here — leave it for the wider Tier-1 blind
            # sweep (pass 2, _TIER1_SWEEP_DAYS window) to re-probe. Suppressing
            # it would recreate the exact "Finnhub parked it on the wrong date"
            # silent miss the sweep exists to catch.
            continue  # No filing in this window — let pass 2 re-probe if Tier 1.

        # Probed-and-FOUND: this name is handled here, so suppress the wider
        # pass-2 sweep for it (avoids a duplicate probe + a double-add).
        db_probed.add(ticker)
        confirmed_missed.append({
            "ticker": ticker,
            "company_name": company_name or (
                coverage_map[ticker].company_name if ticker in coverage_map else ""
            ),
            "quarter": quarter,
            "event_date": event_date,
            "tier": tier,
            "filing_date": filing.filing_date,
            "filing_url": _edgar_filing_url(ticker, filing.accession),
            "dedup_key": dedup_key,
            "blind_sweep": False,
        })

    # --- Pass 2: DB-independent Tier-1 blind sweep. ---
    # Pass 1 can only see names Finnhub already wrote to SQLite. A Tier-1 name
    # that Finnhub never lists (or parks on a future/wrong date) has no
    # candidate row and would slip through entirely. Probe EVERY Tier-1
    # ticker's recent 8-K Item 2.02 filings directly; if one exists and no
    # reported event covers that quarter, the company reported and we have NO
    # record — the worst silent miss the "never miss" goal must catch.
    tier1_tickers = sorted(t.ticker for t in coverage if t.tier == 1)
    sweep_start = today - timedelta(days=_TIER1_SWEEP_DAYS)
    swept = 0
    for ticker in tier1_tickers:
        if ticker in db_probed:
            continue  # already handled in pass 1
        swept += 1
        try:
            filing = find_earnings_release_filing(ticker, sweep_start, today)
            if not filing:
                filing = find_results_6k(ticker, sweep_start, today)  # foreign filers
        except Exception as exc:
            logger.debug(f"Tier-1 sweep EDGAR probe failed for {ticker}: {exc}")
            continue
        if not filing:
            continue
        quarter = date_to_quarter(filing.filing_date)
        # Already recorded as reported for that quarter ⇒ handled elsewhere.
        if find_reported_event_for_quarter(conn, ticker, quarter):
            continue
        dedup_key = f"missed_results_alerted:{ticker}:{quarter}"
        if kv_get(conn, dedup_key):
            continue
        info = coverage_map.get(ticker)
        confirmed_missed.append({
            "ticker": ticker,
            "company_name": info.company_name if info else "",
            "quarter": quarter,
            "event_date": filing.filing_date,
            "tier": 1,
            "filing_date": filing.filing_date,
            "filing_url": _edgar_filing_url(ticker, filing.accession),
            "dedup_key": dedup_key,
            "blind_sweep": True,
        })
    logger.info(
        f"EDGAR results fallback: Tier-1 blind sweep probed {swept} name(s) "
        f"not already covered by DB candidates"
    )

    # Degradation guard: if a large fraction of EDGAR requests hard-failed
    # (network/SEC-block/malformed — NOT 404s), this run's "no misses" verdict
    # is untrustworthy. Raise so the workflow goes red + the if:failure() Slack
    # fires, rather than emitting a falsely-reassuring all-clear + heartbeat.
    edgar_made, edgar_failed = edgar_get_request_stats()
    if edgar_made >= 5 and edgar_failed / edgar_made >= 0.5:
        conn.close()
        raise RuntimeError(
            f"EDGAR degraded: {edgar_failed}/{edgar_made} requests hard-failed "
            f"this run — missed-results backstop is unreliable; not trusting the "
            f"'no misses' result. Check SEC reachability / user-agent."
        )

    def _emit_heartbeat():
        if skip_heartbeat or dry_run or not (SLACK_WEBHOOK_STATUS or SLACK_WEBHOOK_EARNINGS):
            return
        # §4.2 abnormal-counts: an EMPTY Tier-1 universe means the coverage load
        # came back with nothing — the blind sweep covered nothing, which must
        # not read as green. (swept==0 alone is NOT the tell — Codex round-1
        # High: pass 2 skips tickers already DB-probed in pass 1, so a healthy
        # fully-probed run legitimately sweeps 0.)
        hb_status, hb_warnings = "ok", []
        if not tier1_tickers:
            hb_status = "partial"
            hb_warnings.append("Tier-1 universe is EMPTY — coverage load broken?")
        post_heartbeat(
            SLACK_WEBHOOK_STATUS or SLACK_WEBHOOK_EARNINGS,
            "Missed-results check",
            {
                "db_probed": len(candidates),
                "t1_swept": swept,
                "confirmed_missed": len(confirmed_missed),
            },
            duration_sec=time.monotonic() - start_ts,
            status=hb_status,
            warnings=hb_warnings,
        )

    if not confirmed_missed:
        logger.info("EDGAR results fallback: no silently-missed results found")
        conn.close()
        _emit_heartbeat()
        return

    logger.warning(
        f"EDGAR results fallback: {len(confirmed_missed)} Tier 1/2 name(s) "
        f"reported (per SEC) but Finnhub has no actuals: "
        + ", ".join(r["ticker"] for r in confirmed_missed)
    )

    if dry_run:
        for r in confirmed_missed:
            logger.info(
                f"  [dry-run] would alert: {r['ticker']} {r['quarter']} — "
                f"8-K 2.02 filed {r['filing_date']}, Finnhub actuals missing "
                f"({r['filing_url']})"
            )
        conn.close()
        return

    webhook = SLACK_WEBHOOK_EARNINGS or SLACK_WEBHOOK_STATUS
    if not webhook:
        logger.warning("Missed-results alert suppressed (no webhook configured)")
        conn.close()
        return

    try:
        post_slack(
            webhook,
            _build_missed_results_blocks(confirmed_missed, today),
            _build_missed_results_fallback(confirmed_missed),
        )
    except NotificationError as exc:
        # The alert IS the entire output of this safeguard — if it didn't reach
        # Slack, a green run would hide a real missed result. Leave dedup unset
        # (retry next run) and raise so the workflow goes red. (_run_safeguard
        # also posts a degraded-health alert.)
        logger.error(f"Missed-results Slack post failed: {exc}")
        conn.close()
        raise RuntimeError(
            f"Missed-results alert delivery failed for "
            f"{len(confirmed_missed)} name(s) — not silently dropping a real miss"
        ) from exc
    # Only set dedup keys after a successful post so a failed post retries.
    for r in confirmed_missed:
        kv_set(conn, r["dedup_key"], f"alerted:{today.isoformat()}")
    logger.info(
        f"Posted missed-results alert for {len(confirmed_missed)} name(s)"
    )

    conn.close()
    _emit_heartbeat()


def _edgar_filing_url(ticker: str, accession: str) -> str:
    """Build a clickable SEC filing-index URL from a ticker + accession."""
    cik = get_cik(ticker)
    acc_nodash = accession.replace("-", "")
    if cik:
        cik_int = cik.lstrip("0") or "0"
        return (
            f"https://www.sec.gov/cgi-bin/browse-edgar?action=getcompany"
            f"&CIK={cik_int}&type=8-K"
        ) if not acc_nodash else (
            f"https://www.sec.gov/Archives/edgar/data/{cik_int}/{acc_nodash}/"
            f"{accession}-index.htm"
        )
    return "https://www.sec.gov/cgi-bin/browse-edgar?action=getcompany&type=8-K"


def _build_missed_results_blocks(rows: list[dict], as_of: date) -> list[dict]:
    """Block Kit for the missed-results alert (#earnings)."""
    # Cross-platform "Wed Jun 4" (no %-d / %#d portability headache).
    header = (
        f":rotating_light: *Possible missed results* — "
        f"{as_of.strftime('%a %b ')}{as_of.day}"
    )
    lines = []
    for r in rows:
        tier_tag = "T1" if r["tier"] == 1 else "T2"
        # Blind-sweep hits are worse than DB-candidate lags: Finnhub never
        # even tracked the event, so flag them explicitly.
        gap = (
            "Finnhub never listed this event"
            if r.get("blind_sweep")
            else "Finnhub actuals still missing"
        )
        lines.append(
            f"{tier_tag} `{r['ticker']}` {_short_company_name(r['company_name'])} "
            f"({r['quarter']}) — SEC 8-K 2.02 filed *{r['filing_date']}*, "
            f"{gap} · <{r['filing_url']}|filing>"
        )
    body = (
        "These names filed an earnings release with the SEC but Finnhub hasn't "
        "published actuals, so the beat/miss post is delayed. Verify manually; "
        "the figures will auto-post once Finnhub backfills.\n\n" + "\n".join(lines)
    )
    return [
        {"type": "section", "text": {"type": "mrkdwn", "text": header}},
        {"type": "section", "text": {"type": "mrkdwn", "text": body}},
    ]


def _build_missed_results_fallback(rows: list[dict]) -> str:
    return "Possible missed results: " + ", ".join(
        f"{r['ticker']} ({r['quarter']}, 8-K {r['filing_date']})" for r in rows
    )


# ---------------------------------------------------------------------------
# Calendar reconcile (lightweight drift detection + auto-repair)
# ---------------------------------------------------------------------------


def run_reconcile_calendar(dry_run: bool = False):
    """
    Compare tagged Calendar events against Finnhub's current view and
    auto-fix any date drift. Only touches existing Tier 1/2 events —
    new-event creation is the daily sync's job.

    Posts to Slack only when drift was detected (silent no-op otherwise),
    so this job can run every few hours during market hours without
    spamming the channel.
    """
    from config import CALENDAR_PAGE_SIZE

    coverage = load_coverage()
    if not coverage:
        logger.error("No tickers loaded. Cannot reconcile.")
        sys.exit(1)
    coverage_map = {t.ticker: t for t in coverage}
    all_tickers = [t.ticker for t in coverage]

    if not FINNHUB_API_KEY or not GOOGLE_CALENDAR_ID:
        logger.error("FINNHUB_API_KEY and GOOGLE_CALENDAR_ID are required.")
        sys.exit(1)

    try:
        fh_client = get_finnhub_client()
    except FinnhubError as exc:
        logger.error(f"Failed to initialize Finnhub client: {exc}")
        sys.exit(1)

    conn = init_db()
    _alert_coverage_stale_if_needed(conn, compute_coverage_freshness())

    try:
        cal_service = get_calendar_service()
    except Exception as exc:
        logger.error(f"Failed to initialize Calendar service: {exc}")
        sys.exit(1)

    today = date.today()
    from_date = today.isoformat()
    to_date = (today + timedelta(days=45)).isoformat()

    # Finnhub's current view of the next 45 days
    earnings = fetch_earnings(fh_client, all_tickers, from_date, to_date)
    finnhub_map: dict[str, dict] = {}
    for e in earnings:
        t = e.get("symbol", "").upper()
        if t:
            finnhub_map[t] = e

    # Tagged calendar events in the same window
    cal_events: dict[str, tuple[str, str]] = {}  # ticker -> (gcal_id, start_date)
    time_min = today.isoformat() + "T00:00:00Z"
    time_max = (today + timedelta(days=45)).isoformat() + "T00:00:00Z"
    page_token = None
    while True:
        r = cal_service.events().list(
            calendarId=GOOGLE_CALENDAR_ID,
            privateExtendedProperty="earningsAgent=true",
            timeMin=time_min,
            timeMax=time_max,
            singleEvents=True,
            maxResults=CALENDAR_PAGE_SIZE,
            pageToken=page_token,
        ).execute()
        for ev in r.get("items", []):
            props = ev.get("extendedProperties", {}).get("private", {})
            ticker = props.get("ticker")
            if not ticker:
                continue
            start = ev.get("start", {})
            d = start.get("date") or start.get("dateTime", "")[:10]
            if d:
                cal_events[ticker] = (ev["id"], d)
        page_token = r.get("nextPageToken")
        if not page_token:
            break
    logger.info(f"Reconcile: indexed {len(cal_events)} tagged calendar events")

    # Detect drift. Locked events are skipped but reported as "respected"
    # so we never silently move a date the user has overridden.
    drift: list[tuple[str, str, dict, str]] = []  # (ticker, old_date, fh_event, gcal_id)
    locked_drift: list[tuple[str, str, str]] = []  # (ticker, cal_date, fh_date)
    for ticker, (gcal_id, cal_date) in cal_events.items():
        fh = finnhub_map.get(ticker)
        if not fh:
            # Finnhub dropped this ticker from the window. Unseen-ticker
            # alerting is phase B2; here we skip to stay narrow.
            continue
        fh_date = fh.get("date")
        if cal_date == fh_date:
            continue
        # Ticker-wide lock check handles the case where DB and calendar
        # have drifted and an exact-date lookup would miss the locked row.
        if is_ticker_date_locked(conn, ticker, cal_date):
            locked_drift.append((ticker, cal_date, fh_date))
            continue
        drift.append((ticker, cal_date, fh, gcal_id))

    for ticker, cal_date, fh_date in locked_drift:
        logger.warning(
            f"Reconcile: {ticker} locked at {cal_date}, Finnhub says {fh_date}. "
            f"Skipping auto-fix."
        )

    if not drift:
        if locked_drift:
            logger.info(
                f"Reconcile: no actionable drift ({len(locked_drift)} locked event(s) "
                f"disagree with Finnhub, but overrides are in place)"
            )
        else:
            logger.info("Reconcile: no drift detected — calendar matches Finnhub")
        conn.close()
        return

    logger.info(f"Reconcile: {len(drift)} drifted event(s) to fix")

    fixed: list[DriftRow] = []
    urgent_moves: list[UrgentMoveRow] = []
    for ticker, old_date, fh, old_gcal_id in drift:
        new_date = fh["date"]
        hour = fh.get("hour")
        eps_est = fh.get("epsEstimate")
        eps_act = fh.get("epsActual")
        rev_est = fh.get("revenueEstimate")
        rev_act = fh.get("revenueActual")
        has_actuals = eps_act is not None or rev_act is not None
        quarter = date_to_quarter(new_date)
        info = coverage_map.get(ticker)
        tier = info.tier if info else 3
        company_name = info.company_name if info else None
        source_fingerprint = f"{ticker}:{new_date}"

        # yfinance hour fallback for upcoming events whose Finnhub hour is empty.
        hour_yf = None
        call_dt_iso: str | None = None
        call_source_val: str | None = None
        is_upcoming = (not has_actuals) and new_date >= today.isoformat()
        if not hour and is_upcoming and tier <= 2:
            try:
                inferred = fetch_yfinance_hour_for_date(ticker, new_date)
                if inferred:
                    hour_yf = inferred
                    logger.info(
                        f"yfinance fallback timing for {ticker} {new_date}: {hour_yf}"
                    )
            except Exception as exc:
                logger.debug(f"yfinance hour fallback failed for {ticker}: {exc}")
        if is_upcoming and tier <= 2:
            try:
                call_dt = fetch_yfinance_call_for_date(ticker, new_date)
                if call_dt is not None:
                    call_dt_iso = call_dt.isoformat()
                    call_source_val = "yfinance"
            except Exception as exc:
                logger.debug(f"yfinance call fetch failed for {ticker}: {exc}")

        if dry_run:
            logger.info(
                f"  [dry-run] {ticker} (T{tier}): {old_date} -> {new_date} ({hour or hour_yf or 'TBD'})"
            )
            fixed.append(DriftRow(
                ticker=ticker, old_date=old_date, new_date=new_date,
                hour=hour, tier=tier,
            ))
            continue

        # Preserve the prior reported flag — reconcile fixes DATES, it must
        # never transition a result to reported (that's _record_actuals /
        # run_check_results only). Recomputing has_actuals here could mark an
        # event reported during a market-hours drift fix, before the
        # post-earnings notification path posts it.
        existing_old = find_existing_event(conn, ticker, old_date)
        prior_reported = bool(existing_old["reported"]) if existing_old else False

        # Create-first/delete-second (via _move_calendar_event) so a failed
        # create can't orphan the event. Date move: created=False is safe to
        # persist — next reconcile/sync sees the date mismatch and re-moves it.
        new_gcal_id, _ = _move_calendar_event(
            cal_service, ticker, old_gcal_id, new_date, hour,
            quarter=quarter, eps_est=eps_est, eps_act=eps_act,
            rev_est=rev_est, rev_act=rev_act, tier=tier,
            source_fingerprint=source_fingerprint, hour_yf=hour_yf,
            call_dt_iso=call_dt_iso,
        )

        upsert_event(
            conn, ticker, new_date, hour, new_gcal_id,
            quarter=quarter,
            eps_estimate=eps_est, eps_actual=eps_act,
            rev_estimate=rev_est, rev_actual=rev_act,
            reported=prior_reported, tier=tier,
            company_name=company_name,
            source_fingerprint=source_fingerprint,
            event_hour_yf=hour_yf,
            call_datetime_utc=call_dt_iso,
            call_source=call_source_val,
        )
        # Remove the old-date row (the moved event now lives at new_date). The
        # upsert's same-quarter cleanup only drops reported=0 rows, so delete
        # explicitly to cover a (rare) reported old row too.
        if old_date != new_date:
            conn.execute(
                "DELETE FROM events WHERE ticker = ? AND event_date = ?",
                (ticker, old_date),
            )
            conn.commit()
        logger.info(f"  Fixed {ticker} (T{tier}): {old_date} -> {new_date}")
        fixed.append(DriftRow(
            ticker=ticker, old_date=old_date, new_date=new_date,
            hour=hour, tier=tier,
        ))

        # A3: flag Tier 1 moves within 5 business days for the urgent alert
        if tier == 1:
            biz_days = _business_days_until(new_date, today)
            if 0 <= biz_days <= A3_URGENT_BIZ_DAYS:
                info = coverage_map.get(ticker)
                urgent_moves.append(UrgentMoveRow(
                    ticker=ticker,
                    company_name=(info.company_name if info else "") or "",
                    old_date=old_date,
                    new_date=new_date,
                    hour=hour,
                    biz_days_until=biz_days,
                    source="reconcile",
                ))

    # Slack summary — only when we actually did something. Routes to the
    # status-reports channel; falls back to the earnings webhook if unset.
    # Keep conn OPEN until after the urgent path (its bot-token branch persists
    # thread_ts via open_question — closing first would hit a closed DB).
    reconcile_webhook = SLACK_WEBHOOK_STATUS or SLACK_WEBHOOK_EARNINGS
    summary_ok = True
    if fixed and not dry_run and reconcile_webhook:
        blocks = build_reconcile_blocks(fixed, today)
        fallback = build_reconcile_fallback(fixed, today)
        try:
            post_slack(reconcile_webhook, blocks, fallback)
        except NotificationError as exc:
            logger.error(f"Reconcile Slack post failed: {exc}")
            summary_ok = False

    # A3: separate urgent alert for T1 moves inside the 5-biz-day window
    urgent_ok = True
    if urgent_moves:
        logger.warning(
            f"A3: {len(urgent_moves)} Tier 1 date move(s) within "
            f"{A3_URGENT_BIZ_DAYS} business days"
        )
        if not dry_run:
            urgent_ok = _post_urgent_alert(urgent_moves, today, conn=conn)

    conn.close()

    # Date-correctness alerts (drift-fix summary + urgent T1 moves): fail the
    # workflow on delivery failure so it's visible within a day.
    if not summary_ok or not urgent_ok:
        failed = []
        if not summary_ok:
            failed.append(f"reconcile summary ({len(fixed)})")
        if not urgent_ok:
            failed.append(f"urgent T1 move ({len(urgent_moves)})")
        raise RuntimeError(f"Reconcile alert delivery failed: {', '.join(failed)}")


# ---------------------------------------------------------------------------
# Refresh calendar summaries + descriptions (one-shot backfill)
# ---------------------------------------------------------------------------


def run_refresh_descriptions(dry_run: bool = False, days_ahead: int = 90, days_back: int = 30):
    """
    Rewrite title + description for every tagged Calendar event in the window
    using current DB state. Useful after adding a field (like date_confirmed)
    so existing events pick up the new rendering without waiting for a natural
    date change.

    The window reaches ``days_back`` days into the past (default 30) as well as
    ``days_ahead`` forward, so recently-passed events drop a stale "(est.)"
    marker once their expected date has elapsed (an estimate only makes sense
    for a future date). The daily ``run()`` sync already re-renders events back
    ~14 days; this look-back lets the manual/daily refresh also clean events
    that passed without actuals ever being captured (e.g. delisted names).
    """
    from config import CALENDAR_PAGE_SIZE

    if not GOOGLE_CALENDAR_ID:
        logger.error("GOOGLE_CALENDAR_ID required")
        sys.exit(1)

    conn = init_db()
    try:
        cal_service = get_calendar_service()
    except Exception as exc:
        logger.error(f"Failed to init Calendar: {exc}")
        sys.exit(1)

    today = date.today()
    time_min = (today - timedelta(days=days_back)).isoformat() + "T00:00:00Z"
    time_max = (today + timedelta(days=days_ahead)).isoformat() + "T00:00:00Z"

    events = []
    page_token = None
    while True:
        r = cal_service.events().list(
            calendarId=GOOGLE_CALENDAR_ID,
            privateExtendedProperty="earningsAgent=true",
            timeMin=time_min, timeMax=time_max,
            singleEvents=True, maxResults=CALENDAR_PAGE_SIZE,
            pageToken=page_token,
        ).execute()
        events.extend(r.get("items", []))
        page_token = r.get("nextPageToken")
        if not page_token:
            break

    logger.info(f"Refresh: {len(events)} tagged calendar events in window")

    updated = 0
    skipped_no_db = 0
    failed = 0
    for ev in events:
        props = ev.get("extendedProperties", {}).get("private", {})
        ticker = props.get("ticker")
        if not ticker:
            continue
        start = ev.get("start", {})
        event_date = start.get("date") or start.get("dateTime", "")[:10]
        if not event_date:
            continue

        db_row = find_existing_event(conn, ticker, event_date)
        if not db_row:
            skipped_no_db += 1
            continue

        hour = db_row.get("event_hour")
        hour_yf = db_row.get("event_hour_yf")
        call_dt_iso = db_row.get("call_datetime_utc")
        eps_est = db_row.get("eps_estimate")
        eps_act = db_row.get("eps_actual")
        rev_est = db_row.get("rev_estimate")
        rev_act = db_row.get("rev_actual")
        quarter_for_event = db_row.get("quarter")
        tier_for_event = db_row.get("tier") or 3
        source_fingerprint = f"{ticker}:{event_date}"

        new_summary, new_description, exp_props = expected_calendar_state(
            ticker, hour, eps_est, eps_act, rev_est, rev_act,
            quarter=quarter_for_event, tier=tier_for_event,
            source_fingerprint=source_fingerprint,
            hour_yf=hour_yf,
            earnings_date=event_date,
            call_datetime_utc=call_dt_iso,
        )
        drift = calendar_event_drift_kind(
            ev, new_summary, new_description, exp_props,
            hour or hour_yf or "",
        )
        if drift == "fresh":
            continue

        if dry_run:
            verb = "recreate" if drift == "shape" else "patch"
            logger.info(
                f"  [dry-run] Would {verb} {ticker} {event_date} ({drift}): "
                f"'{ev.get('summary')}' -> '{new_summary}'"
            )
            updated += 1
            continue

        try:
            if drift == "shape":
                # update_calendar_event_description doesn't touch start/end,
                # so a TBD->amc/bmo or all-day<->timed transition needs a
                # full recreate to get the right time block. Create-first/
                # delete-second (shared helper) so a failed create can't orphan.
                new_gcal_id, created = _move_calendar_event(
                    cal_service, ticker, ev["id"], event_date, hour,
                    quarter=quarter_for_event, eps_est=eps_est, eps_act=eps_act,
                    rev_est=rev_est, rev_act=rev_act, tier=tier_for_event,
                    source_fingerprint=source_fingerprint,
                    hour_yf=hour_yf, call_dt_iso=call_dt_iso,
                )
                if not created:
                    # Same-date recreate failed; the live calendar event is
                    # still wrong-shape and the next refresh re-detects it.
                    # Don't touch the DB (gcal_id unchanged).
                    logger.warning(f"Shape recreate failed for {ticker} {event_date} — will retry")
                    continue
                # Persist the recreated event's id so the DB stops pointing at
                # the just-deleted event. Without this, the DB keeps the stale
                # gcal_id, the next daily sync can't find it and recreates the
                # event, and the following refresh sees "shape" drift again —
                # an every-run delete/recreate churn (observed: ~140 recreates
                # per run) that also multiplies duplicates for date-flapping
                # tickers like ICLR. Mirrors the main-sync recreate path.
                conn.execute(
                    "UPDATE events SET gcal_id = ? WHERE id = ?",
                    (new_gcal_id, db_row["id"]),
                )
                conn.commit()
            else:  # 'text'
                update_calendar_event_description(
                    cal_service, GOOGLE_CALENDAR_ID, ev["id"],
                    new_summary, new_description,
                    ticker=ticker,
                    quarter=quarter_for_event,
                    source_fingerprint=source_fingerprint,
                    tier=tier_for_event,
                )
            updated += 1
        except CalendarError as exc:
            logger.warning(f"  Failed to update {ticker} {event_date}: {exc}")
            failed += 1

    conn.close()

    logger.info(
        f"Refresh complete: {updated} updated, {skipped_no_db} skipped "
        f"(no DB row), {failed} failed"
    )


# ---------------------------------------------------------------------------
# Announcement check: scan configured IR RSS feeds (B1 bonus)
# ---------------------------------------------------------------------------


def run_check_ir_emails(
    dry_run: bool = False,
    days_ahead: int = 30,
    lookback_days: int = 14,
    max_messages: int = 200,
):
    """
    Scan Gmail for IR press-release emails that pre-announce upcoming
    earnings dates for Tier 1/2 estimated events.

    Query is bounded to known IR distribution platforms (Notified, Q4,
    GlobeNewswire, BusinessWire, PR Newswire) plus mail to the +ir
    alias if present. For each matching message, runs the same
    announcement-detection regex used by --check-announcements
    (rss_client.detect_announcement). On match, sets date_confirmed=1
    and stores the Gmail thread URL as announcement_url so future
    runs don't re-process and the user can click through to the
    original email.

    No-ops cleanly when gmail_token.json isn't present (e.g., the
    integration hasn't been configured for this environment yet).
    """
    try:
        from gmail_client import (
            get_gmail_service, list_message_ids, get_message,
            detect_earnings_announcement, extract_sender_email,
            GmailError,
        )
    except ImportError as exc:
        logger.error(f"gmail_client unavailable: {exc}")
        return

    try:
        svc = get_gmail_service()
    except GmailError as exc:
        logger.info(f"Gmail integration not configured (skipping): {exc}")
        return

    conn = init_db()
    today = date.today()
    horizon = (today + timedelta(days=days_ahead)).isoformat()

    # Pull Tier 1/2 estimated events that haven't been confirmed yet
    # AND haven't already been linked to an announcement.
    cur = conn.execute(
        "SELECT ticker, event_date, company_name, tier "
        "FROM events "
        f"WHERE tier <= 2 AND {OPEN_EVENT_SQL} AND date_confirmed = 0 "
        "AND announcement_url IS NULL "
        "AND event_date >= ? AND event_date <= ? "
        "ORDER BY event_date, ticker",
        (today.isoformat(), horizon),
    )
    candidates = cur.fetchall()
    if not candidates:
        logger.info("Gmail IR scan: no Tier 1/2 estimated events in window")
        conn.close()
        return

    logger.info(
        f"Gmail IR scan: {len(candidates)} Tier 1/2 estimated event(s) to check "
        f"against the last {lookback_days} days of mail"
    )

    # One broad Gmail query — IR alert platforms + the +ir alias.
    # Then we iterate per-event and match by ticker or company name in
    # subject/body. Cheaper than per-ticker queries when there are 100+
    # estimated events to check.
    query = (
        f"(from:(notified.com OR q4inc.com OR globenewswire.com OR "
        f"businesswire.com OR prnewswire.com OR investorroom.com) "
        f"OR to:floridabusinessman+ir@gmail.com) "
        f"newer_than:{lookback_days}d"
    )
    try:
        message_ids = list_message_ids(svc, query, max_results=max_messages)
    except GmailError as exc:
        logger.error(f"Gmail list failed: {exc}")
        conn.close()
        return

    logger.info(f"Gmail IR scan: {len(message_ids)} candidate message(s)")
    if not message_ids:
        conn.close()
        return

    # Pre-fetch all message bodies once. Each ticker iteration is a
    # cheap in-memory scan over this list.
    messages = []
    for mid in message_ids:
        try:
            msg = get_message(svc, mid)
            messages.append(msg)
        except GmailError as exc:
            logger.debug(f"Failed to fetch {mid}: {exc}")

    newly_confirmed: list[dict] = []
    for ticker, event_date, company_name, tier in candidates:
        ticker_pat = ticker.upper()
        # Match if subject OR body contains the ticker (whole word) or
        # the company name (case-insensitive). Company name match is a
        # fallback for emails that don't ticker-tag in the subject.
        company_lower = (company_name or "").lower()
        relevant = []
        for msg in messages:
            text = f"{msg.subject} {msg.body}"
            if re.search(rf"\b{re.escape(ticker_pat)}\b", text):
                relevant.append(msg)
            elif company_lower and len(company_lower) >= 5 and company_lower in text.lower():
                relevant.append(msg)

        if not relevant:
            continue

        evt_dt = date.fromisoformat(event_date)
        # Newest first — if multiple matching emails exist, use the most
        # recent one (a re-announcement supersedes the earlier one).
        relevant.sort(key=lambda m: m.received_date, reverse=True)
        for msg in relevant:
            announced, matched = detect_earnings_announcement(msg, evt_dt)
            if not matched:
                continue
            sender_addr = extract_sender_email(msg.sender)
            gmail_url = f"https://mail.google.com/mail/u/0/#inbox/{msg.thread_id}"
            logger.info(
                f"  {ticker}: IR email match [{msg.received_date}] from "
                f"{sender_addr} — {msg.subject[:80]}"
            )
            newly_confirmed.append({
                "ticker": ticker,
                "event_date": event_date,
                "company_name": company_name or "",
                "subject": msg.subject,
                "sender": sender_addr,
                "received_date": msg.received_date.isoformat(),
                "gmail_url": gmail_url,
                "announced_date": (
                    announced.isoformat() if announced else None
                ),
            })
            if not dry_run:
                conn.execute(
                    "UPDATE events SET date_confirmed = 1, announcement_url = ? "
                    "WHERE ticker = ? AND event_date = ?",
                    (gmail_url, ticker, event_date),
                )
            break  # one match per ticker is enough

    if not dry_run:
        conn.commit()
    conn.close()

    if not newly_confirmed:
        logger.info("Gmail IR scan: no new announcements detected")
        return

    logger.info(
        f"Gmail IR scan: confirmed {len(newly_confirmed)} event(s) via IR email"
    )

    if not dry_run and SLACK_WEBHOOK_EARNINGS:
        lines = []
        for r in newly_confirmed:
            co = f" — {r['company_name']}" if r["company_name"] else ""
            lines.append(
                f"• `{r['ticker']}`{co}  →  *confirmed* for {r['event_date']}"
                f"\n  <{r['gmail_url']}|{r['subject'][:90]}>"
            )
        blocks = [
            {
                "type": "header",
                "text": {
                    "type": "plain_text",
                    "text": (
                        f":email: {len(newly_confirmed)} event(s) newly confirmed via IR email"
                    ),
                },
            },
            {"type": "section", "text": {"type": "mrkdwn", "text": "\n".join(lines)}},
        ]
        try:
            post_slack(
                SLACK_WEBHOOK_EARNINGS, blocks,
                f"{len(newly_confirmed)} event(s) confirmed via IR email",
            )
        except NotificationError as exc:
            logger.warning(f"IR email Slack post failed: {exc}")


def run_check_announcements(dry_run: bool = False, days_ahead: int = 30):
    """
    For each upcoming Tier 1 estimated event that has an IR RSS URL
    configured in ir_feeds.json, scan the feed for a pre-announcement
    press release. When found, upgrade date_confirmed=1 and record the
    announcement URL.

    Tickers without an IR feed configured are silently skipped —
    aggregator RSS (Seeking Alpha, Nasdaq, Business Wire) don't
    reliably carry company earnings press releases, so we don't pretend
    to cover them.
    """
    from rss_client import (
        fetch_ticker_feed, detect_announcement, _load_ir_feeds,
    )

    ir_map = _load_ir_feeds()
    if not ir_map:
        logger.warning(
            "No IR feeds configured in ir_feeds.json — nothing to check. "
            "Populate the file with {TICKER: rss_url} entries."
        )
        return

    conn = init_db()
    today = date.today()
    horizon = (today + timedelta(days=days_ahead)).isoformat()

    cur = conn.execute(
        "SELECT ticker, event_date, company_name, tier "
        "FROM events "
        f"WHERE tier = 1 AND {OPEN_EVENT_SQL} AND date_confirmed = 0 "
        "AND announcement_url IS NULL "
        "AND event_date >= ? AND event_date <= ? "
        "ORDER BY event_date, ticker",
        (today.isoformat(), horizon),
    )
    candidates = cur.fetchall()
    if not candidates:
        logger.info("No Tier 1 estimated events in window")
        conn.close()
        return

    configured = [c for c in candidates if c[0].upper() in ir_map]
    skipped = len(candidates) - len(configured)
    logger.info(
        f"Checking {len(configured)} Tier 1 estimated event(s) with IR feeds "
        f"({skipped} without IR feed configured)"
    )

    newly_confirmed = []
    for ticker, event_date, company_name, tier in configured:
        try:
            result = fetch_ticker_feed(ticker)
        except Exception as exc:
            logger.warning(f"  {ticker}: feed fetch failed: {exc}")
            continue
        if not result:
            continue
        items, src = result
        evt_dt = date.fromisoformat(event_date)
        match = detect_announcement(items, evt_dt, source=src)
        if not match:
            logger.info(f"  {ticker}: no announcement found in {len(items)} IR items")
            continue
        logger.info(
            f"  {ticker}: announcement detected [{match.feed_item.pub_date}] "
            f"{match.feed_item.title[:100]}"
        )
        newly_confirmed.append({
            "ticker": ticker,
            "event_date": event_date,
            "company_name": company_name or "",
            "title": match.feed_item.title,
            "link": match.feed_item.link,
            "pub_date": (
                match.feed_item.pub_date.isoformat()
                if match.feed_item.pub_date else ""
            ),
            "announced_date": (
                match.announced_date.isoformat() if match.announced_date else None
            ),
        })

        if not dry_run:
            conn.execute(
                "UPDATE events SET date_confirmed = 1, announcement_url = ? "
                "WHERE ticker = ? AND event_date = ?",
                (match.feed_item.link, ticker, event_date),
            )

    if not dry_run:
        conn.commit()
    conn.close()

    if not newly_confirmed:
        logger.info("No new announcements detected")
        return

    logger.info(
        f"Upgraded {len(newly_confirmed)} Tier 1 event(s) from estimated to confirmed"
    )

    if not dry_run and SLACK_WEBHOOK_EARNINGS:
        lines = []
        for r in newly_confirmed:
            co = f" — {r['company_name']}" if r["company_name"] else ""
            lines.append(
                f"• `{r['ticker']}`{co}  →  *confirmed* for {r['event_date']}"
                + (f"\n  <{r['link']}|{r['title'][:90]}>" if r["link"] else "")
            )
        blocks = [
            {
                "type": "header",
                "text": {
                    "type": "plain_text",
                    "text": f":newspaper: {len(newly_confirmed)} Tier 1 event(s) newly confirmed via IR RSS",
                },
            },
            {"type": "section", "text": {"type": "mrkdwn", "text": "\n".join(lines)}},
        ]
        try:
            post_slack(
                SLACK_WEBHOOK_EARNINGS,
                blocks,
                f"{len(newly_confirmed)} IR-announced earnings dates confirmed",
            )
        except NotificationError as exc:
            logger.error(f"Slack post failed: {exc}")


# ---------------------------------------------------------------------------
# Cross-check: Finnhub vs yfinance (B1)
# ---------------------------------------------------------------------------


def _yfinance_agrees(finnhub_date: str, yf_dates: list[date], tolerance_days: int = 1) -> bool:
    """True if Finnhub's date falls within yfinance's date/range ± tolerance."""
    fh_d = date.fromisoformat(finnhub_date)
    if not yf_dates:
        return True  # yfinance unknown — don't call it a disagreement
    lo = min(yf_dates) - timedelta(days=tolerance_days)
    hi = max(yf_dates) + timedelta(days=tolerance_days)
    return lo <= fh_d <= hi


def _yf_dates_signature(yf_dates: list[date]) -> str:
    """Stable string key for a sorted list of yfinance dates."""
    return ",".join(d.isoformat() for d in sorted(yf_dates))


def _edgar_date_corroborated(
    edgar_date: str, yf_dates: list[date], tolerance_days: int = 1
) -> bool:
    """Whether an EDGAR 8-K Item 2.02 filing date is corroborated as the true
    press-release date by an independent source (yfinance).

    An Item 2.02 is almost always filed the same day as the release, so the
    filing date is a strong signal — but it is NOT guaranteed (a company can
    file the 8-K a day or more after the actual release). Before we LOCK the
    calendar to the EDGAR date (overriding Finnhub for good), require that an
    independent source — a yfinance earnings date within ±tolerance — agrees.
    When EDGAR is a third, uncorroborated date, we still surface it for manual
    review but do not auto-lock a possibly-wrong date.
    """
    try:
        ed = date.fromisoformat(edgar_date)
    except ValueError:
        return False
    return any(abs((ed - d).days) <= tolerance_days for d in (yf_dates or []))


def _alert_uncorroborated_edgar(
    conn, ticker: str, company_name: str | None,
    stored_date: str, edgar_date: str, yf_dates: list[date],
) -> bool:
    """Surface (to #status-reports) an EDGAR 2.02 whose date disagrees with the
    stored date and isn't corroborated by yfinance — i.e. the company reported
    but the exact press-release date is unverified, so we deliberately did NOT
    auto-lock it. Deduped per ticker+EDGAR-date via kv_store. Returns True when
    a fresh alert was emitted, False when suppressed as a duplicate.
    Best-effort: swallows its own post errors.
    """
    dedup_key = f"edgar_uncorroborated_alerted:{ticker}:{edgar_date}"
    if kv_get(conn, dedup_key):
        return False
    yf_str = ", ".join(d.isoformat() for d in yf_dates) or "none"
    name = _short_company_name(company_name or "")
    text = (
        f":mag: *EDGAR date needs review* — `{ticker}` {name}\n"
        f"SEC 8-K Item 2.02 filed *{edgar_date}*, but the stored date is "
        f"{stored_date} and yfinance ({yf_str}) doesn't corroborate it. The "
        f"company has reported; the press-release date is unverified, so it was "
        f"*not auto-locked*. If {edgar_date} is right, pin it with "
        f"`python main.py --lock {ticker}:{edgar_date}`."
    )
    webhook = SLACK_WEBHOOK_STATUS or SLACK_WEBHOOK_EARNINGS
    if webhook:
        try:
            post_slack(
                webhook,
                [{"type": "section", "text": {"type": "mrkdwn", "text": text}}],
                f"EDGAR date needs review: {ticker} 2.02 {edgar_date} vs stored {stored_date}",
            )
        except NotificationError as exc:
            logger.error(f"Uncorroborated-EDGAR alert failed for {ticker}: {exc}")
            return False
    kv_set(conn, dedup_key, f"alerted:{date.today().isoformat()}")
    return True


def _apply_edgar_auto_correction(
    conn,
    cal_service,
    ticker: str,
    old_event_date: str,
    new_event_date: str,
    reason: str = "EDGAR auto-correction",
) -> bool:
    """Move an event from old_event_date to new_event_date and lock it.

    Shared by EDGAR cross-check auto-correction and the Slack `lock <date>`
    reply (which also needs to move the calendar before locking the DB, or it
    would create the same stuck locked-mismatch). `reason` only labels logs.

    Used when SEC EDGAR Item 2.02 confirms a press-release date that differs
    from what's stored. Because the corrected row is `date_locked=1`,
    reconcile/daily-sync will refuse to move its calendar event afterward — so
    unlike an ordinary date move, a calendar failure here is NOT self-healing.
    Therefore we do the CALENDAR FIRST and only commit the DB move + lock once
    the calendar event is actually at the new date. If the calendar can't be
    updated (create fails, or unavailable while an event exists), we leave the
    old DB row untouched and return False so the next cross-check retries —
    rather than freezing a locked DB/calendar date mismatch.

    Idempotent: if old_event_date == new_event_date, no-op.
    Returns True only if the correction (calendar + DB) was fully applied.
    """
    if old_event_date == new_event_date:
        return False
    existing = find_existing_event(conn, ticker, old_event_date)
    if not existing:
        return False

    # Re-query yfinance for the new date so the new row carries fresh
    # hour and call signals.
    new_hour_yf = None
    new_call_iso = None
    new_call_source = None
    try:
        new_hour_yf = fetch_yfinance_hour_for_date(ticker, new_event_date)
    except Exception:
        pass
    try:
        call_dt = fetch_yfinance_call_for_date(ticker, new_event_date)
        if call_dt is not None:
            new_call_iso = call_dt.isoformat()
            new_call_source = "yfinance"
    except Exception:
        pass

    # --- Calendar FIRST. Only proceed to the DB move+lock if the calendar
    #     event ends up at the new date (the lock would otherwise freeze a
    #     mismatch reconcile can't fix). ---
    old_gcal_id = existing.get("gcal_id")
    tier = existing.get("tier", 3)
    new_gcal_id = None
    if tier <= 2:
        # Tier 1/2 MUST have a calendar event, and the lock will stop
        # reconcile/daily-sync from creating or moving one afterward — so a
        # locked Tier 1/2 row with a missing/stale calendar event is
        # unrecoverable. Require calendar availability NOW and defer (retry) if
        # it's down, even when there's no old event id to move.
        if not cal_service:
            logger.error(
                f"{reason} for {ticker}: calendar unavailable — "
                f"deferring DB move+lock (old row intact, will retry)"
            )
            return False
        if old_gcal_id:
            new_gcal_id, created = _move_calendar_event(
                cal_service, ticker, old_gcal_id, new_event_date,
                existing.get("event_hour"),
                quarter=existing.get("quarter"),
                eps_est=existing.get("eps_estimate"),
                eps_act=existing.get("eps_actual"),
                rev_est=existing.get("rev_estimate"),
                rev_act=existing.get("rev_actual"),
                tier=tier,
                source_fingerprint=f"{ticker}:{new_event_date}",
                hour_yf=new_hour_yf, call_dt_iso=new_call_iso,
            )
            if not created:
                logger.error(
                    f"{reason} for {ticker}: calendar create failed "
                    f"— deferring DB move+lock (old row intact, will retry)"
                )
                return False
        else:
            # No existing calendar event to move — create one at the new date.
            try:
                new_gcal_id = create_calendar_event(
                    cal_service, GOOGLE_CALENDAR_ID, ticker, new_event_date,
                    existing.get("event_hour"),
                    quarter=existing.get("quarter"),
                    eps_estimate=existing.get("eps_estimate"),
                    eps_actual=existing.get("eps_actual"),
                    revenue_estimate=existing.get("rev_estimate"),
                    revenue_actual=existing.get("rev_actual"),
                    tier=tier,
                    source_fingerprint=f"{ticker}:{new_event_date}",
                    hour_yf=new_hour_yf, call_datetime_utc=new_call_iso,
                )
            except CalendarError as exc:
                logger.error(
                    f"{reason} for {ticker}: calendar create failed "
                    f"({exc}) — deferring DB move+lock (old row intact, will retry)"
                )
                return False
    # else: Tier 3 has no calendar responsibility (no calendar events are ever
    # created for it), so nothing can get stuck — move+lock the DB directly.

    # --- Calendar is at the new date (or N/A). Commit the DB move + lock. ---
    upsert_event(
        conn, ticker, new_event_date, existing.get("event_hour"),
        gcal_id=new_gcal_id,
        quarter=existing.get("quarter"),
        eps_estimate=existing.get("eps_estimate"),
        eps_actual=existing.get("eps_actual"),
        rev_estimate=existing.get("rev_estimate"),
        rev_actual=existing.get("rev_actual"),
        reported=existing.get("reported", False),
        tier=existing.get("tier", 3),
        company_name=existing.get("company_name"),
        source_fingerprint=f"{ticker}:{new_event_date}",
        event_hour_yf=new_hour_yf,
        call_datetime_utc=new_call_iso,
        call_source=new_call_source,
    )
    set_date_lock(conn, ticker, new_event_date, locked=True)
    conn.execute(
        "DELETE FROM events WHERE ticker = ? AND event_date = ?",
        (ticker, old_event_date),
    )
    conn.commit()

    logger.info(
        f"{reason}: {ticker} moved {old_event_date} -> {new_event_date} "
        f"(date_locked=1)"
    )
    return True


def _web_reresolve_key(ticker: str, event_date: str) -> str:
    return f"web_reresolve:{ticker.upper()}:{event_date}"


def _web_reresolve_note_key(ticker: str, event_date: str) -> str:
    return f"web_reresolve_note:{ticker.upper()}:{event_date}"


def _web_evidence_mark(r) -> str | None:
    if not (r.web_announced_date and r.web_confidence):
        return None
    return (f"{r.web_announced_date}|{r.web_confidence}|"
            f"{'v' if r.web_source_verified else 'u'}")


def _mark_web_evidence_delivered(conn, r) -> None:
    mark = _web_evidence_mark(r)
    key = _web_reresolve_note_key(r.ticker, r.finnhub_date)
    if mark:
        kv_set(conn, key, mark)
    else:
        # A card with no evidence supersedes any older delivered mark.
        conn.execute("DELETE FROM kv_store WHERE key = ?", (key,))
        conn.commit()


def _surface_web_reresolve(conn, r, dry_run: bool) -> str:
    """Reply new web-resolver evidence into an open cross-check thread.

    Used when a re-resolution found a company date it may not act on (medium
    confidence, or a third date). Posts only when the date+confidence differs
    from what the thread already carries; the dedup mark is written only after
    a successful post. Never raises. Returns "posted", "skipped" (nothing
    new to say, or no bot path), or "failed" - on failure the day's attempt
    stamp is cleared so the next run retries, and the caller fails the run.
    """
    rec = _web_verdict_recommendation(r)
    if not rec or dry_run or not SLACK_BOT_TOKEN:
        return "skipped"
    key = _web_reresolve_note_key(r.ticker, r.finnhub_date)
    mark = _web_evidence_mark(r)
    if kv_get(conn, key) == mark:
        return "skipped"
    snap = get_question_snapshot(conn, r.ticker, r.finnhub_date) or {}
    thread_ts = snap.get("slack_thread_ts")
    channel = snap.get("slack_channel_id") or SLACK_CHANNEL_ID
    text = f":mag: Web re-check: {rec}"
    if not thread_ts or not channel:
        # Eligibility requires an xcheck question, which always records its
        # thread - so this is a broken row, surfaced loudly, not skipped.
        logger.error(f"Web re-resolve: {r.ticker} has no thread to reply into")
        return "failed"
    try:
        slack_post_message(
            SLACK_BOT_TOKEN, channel,
            blocks=[{"type": "section", "text": {"type": "mrkdwn", "text": text}}],
            text=text, thread_ts=thread_ts,
        )
    except Exception as exc:  # noqa: BLE001 — retried next run, run fails
        logger.error(f"Web re-resolve reply failed for {r.ticker}: {exc}")
        conn.execute("DELETE FROM kv_store WHERE key = ?",
                     (_web_reresolve_key(r.ticker, r.finnhub_date),))
        conn.commit()
        return "failed"
    kv_set(conn, key, mark)
    return "posted"


def _has_unread_operator_reply(conn, ticker: str, event_date: str) -> bool:
    """True when the question thread holds a human reply newer than the
    reply watermark (i.e. not yet applied by --check-replies), or when that
    cannot be determined. Fails CLOSED: an unreadable thread means the web
    re-resolver must not act. No bot token -> replies cannot drive state at
    all, so there is nothing to pre-empt."""
    if not SLACK_BOT_TOKEN:
        return False
    snap = get_question_snapshot(conn, ticker, event_date) or {}
    thread_ts = snap.get("slack_thread_ts")
    channel = snap.get("slack_channel_id") or SLACK_CHANNEL_ID
    if not thread_ts or not channel:
        return False
    try:
        replies = fetch_thread_replies(
            SLACK_BOT_TOKEN, channel, thread_ts,
            oldest=snap.get("slack_last_reply_ts"),
        )
    except Exception as exc:  # noqa: BLE001 — fail closed
        logger.warning(f"Web re-resolve: {ticker} reply check failed ({exc})")
        return True
    return any(not rep.is_bot for rep in replies)


def _web_reresolve_eligible(conn, ticker: str, event_date: str, today: date) -> bool:
    """True when an already-alerted disagreement may be re-sent to the web
    resolver this run: its cross-check question is still unanswered (open, or
    `wait`/monitoring) and it has not been re-tried today. Snoozed, dismissed
    and resolved questions are the operator's call and are left alone."""
    snap = get_question_snapshot(conn, ticker, event_date)
    if not snap or snap.get("slack_question_kind") != "xcheck":
        return False
    if snap.get("question_state") not in ("open", "monitoring"):
        return False
    return kv_get(conn, _web_reresolve_key(ticker, event_date)) != today.isoformat()


def run_cross_check(dry_run: bool = False, days_ahead: int = 14):
    """
    Compare Finnhub's date against yfinance for upcoming Tier 1/2 events.

    Alert-only: Finnhub has already been applied by the time this runs.
    The goal is to surface "two sources disagree, verify manually".
    Date-locked events are skipped — the user has already decided to
    override auto-updates for those.

    Dedup: only Slacks when the set of yfinance dates has changed since
    the last alert (or this is the first alert). Prevents daily spam
    when yfinance is persistently stale.

    yfinance is scrapy and sometimes stale; a disagreement is a hint to
    check the IR page, not an automatic override.
    """
    conn = init_db()
    today = date.today()
    horizon_iso = (today + timedelta(days=days_ahead)).isoformat()

    cur = conn.execute(
        "SELECT ticker, event_date, tier, company_name, last_xcheck_yf_dates, "
        "date_confirmed "
        "FROM events "
        f"WHERE tier <= 2 AND {OPEN_EVENT_SQL} AND date_locked = 0 "
        "AND event_date >= ? AND event_date <= ? "
        "ORDER BY event_date, ticker",
        (today.isoformat(), horizon_iso),
    )
    upcoming = cur.fetchall()

    if not upcoming:
        logger.info("Cross-check: no upcoming Tier 1/2 events in window")
        conn.close()
        return

    logger.info(
        f"Cross-check: verifying {len(upcoming)} Tier 1/2 event(s) in the "
        f"next {days_ahead} day(s) against yfinance"
    )

    # Set up calendar service once for the auto-correction path. NOTE: EDGAR
    # auto-correction is calendar-first — for Tier 1/2 it will DEFER (leave the
    # DB unchanged, retry next run) if the calendar is unavailable, rather than
    # lock a DB row whose calendar event it couldn't move. So a down calendar
    # means corrections wait, not that the DB moves without the calendar.
    cal_service = None
    if not dry_run and GOOGLE_CALENDAR_ID:
        try:
            cal_service = get_calendar_service()
        except Exception as exc:
            logger.warning(f"Calendar service unavailable for cross-check: {exc}")

    new_disagreements = []  # list[tuple[DisagreementRow, signature_str]]
    # Already-alerted rows with an unanswered question: web re-resolution only.
    reresolve_candidates: list[tuple[DisagreementRow, str]] = []
    suppressed_count = 0
    yf_missing = 0
    edgar_corrections = 0
    edgar_uncorroborated = 0
    for ticker, event_date, tier, company_name, last_sig, date_confirmed in upcoming:
        yf_dates = fetch_yfinance_earnings_date(ticker)
        if yf_dates is None:
            yf_missing += 1
            continue

        # EDGAR 8-K Item 2.02 tiebreaker runs FIRST — before
        # _yfinance_agrees and before the suppression filter — so
        # authoritative SEC evidence overrides every heuristic. This
        # catches UFPT-class cases where Finnhub picked the call day
        # and yfinance picked the release day (1-day diff falls within
        # _yfinance_agrees' tolerance, so it'd otherwise be silently
        # treated as agreement).
        edgar_release: str | None = None
        try:
            fh_d = date.fromisoformat(event_date)
            yf_d_min = min(yf_dates) if yf_dates else fh_d
            yf_d_max = max(yf_dates) if yf_dates else fh_d
            window_start = min(fh_d, yf_d_min) - timedelta(days=1)
            window_end = max(fh_d, yf_d_max) + timedelta(days=1)
            if window_start <= today:
                # Cap upper bound at today — EDGAR can't have a filing
                # for a future date.
                edgar_window_end = min(window_end, today)
                filing = find_earnings_release_filing(
                    ticker, window_start, edgar_window_end
                )
                if filing is None:
                    # Foreign private issuers furnish results on a 6-K (no 8-K,
                    # no Item 2.02 taxonomy), so the primary path is blind to
                    # them — the ICLR-class phantom/flapping date never gets
                    # corrected. Fall back to the 6-K filename heuristic. The
                    # date still passes through the SAME corroboration gate
                    # below (auto-locks only when yfinance agrees ±1d; else
                    # surfaced), so this adds coverage, not a new lock risk.
                    filing = find_results_6k(ticker, window_start, edgar_window_end)
                if filing is not None:
                    edgar_release = filing.filing_date
                    logger.info(
                        f"EDGAR {filing.form} earnings filing for {ticker} filed "
                        f"{filing.filing_date} (accession {filing.accession})"
                    )
        except Exception as exc:
            logger.debug(f"EDGAR tiebreaker failed for {ticker}: {exc}")

        # When EDGAR contradicts what's stored, decide whether to act on it.
        # EDGAR 8-K Item 2.02 is authoritative that the company REPORTED, but
        # the filing date is not a guaranteed proxy for the press-release date
        # (an 8-K can be filed late). So we only auto-move+LOCK the calendar
        # when the EDGAR date is corroborated by an independent source
        # (yfinance ±1d). An uncorroborated third date is surfaced for manual
        # review instead of silently locking a possibly-wrong date.
        if edgar_release and edgar_release != event_date and not dry_run:
            if _edgar_date_corroborated(edgar_release, yf_dates):
                try:
                    applied = _apply_edgar_auto_correction(
                        conn, cal_service, ticker, event_date, edgar_release
                    )
                    if applied:
                        edgar_corrections += 1
                        continue
                except Exception as exc:
                    logger.error(f"EDGAR auto-correction failed for {ticker}: {exc}")
            else:
                # EDGAR shows a 2.02 on a date neither corroborated by
                # yfinance — report happened, but don't auto-lock. Alert once.
                logger.warning(
                    f"EDGAR 2.02 for {ticker} filed {edgar_release} differs from "
                    f"stored {event_date} and is NOT corroborated by yfinance "
                    f"{[d.isoformat() for d in yf_dates]} — surfacing, not locking"
                )
                if _alert_uncorroborated_edgar(
                    conn, ticker, company_name, event_date, edgar_release, yf_dates
                ):
                    edgar_uncorroborated += 1
                # fall through: still run the normal disagreement path below

        if _yfinance_agrees(event_date, yf_dates):
            # Agreement restored — clear any stale alert state
            if last_sig:
                conn.execute(
                    "UPDATE events SET last_xcheck_yf_dates = NULL "
                    "WHERE ticker = ? AND event_date = ?",
                    (ticker, event_date),
                )
            continue

        current_sig = _yf_dates_signature(yf_dates)
        if last_sig == current_sig and not edgar_release:
            # Already alerted with these yf dates AND no new EDGAR signal.
            suppressed_count += 1
            # ...but an UNANSWERED question is still a live disagreement the
            # web resolver may now be able to settle (board #515). The
            # resolver used to get exactly one shot, at first detection; a
            # flaky or premature miss then left the row on the vendor's date
            # until a human replied - ABT sat on Finnhub's wrong Oct 13 while
            # a re-run of the same resolver returned Abbott's own release
            # (Oct 21) at high confidence. Re-try once per row per day; only
            # a HIGH-confidence match acts, and nothing is re-posted.
            if _web_reresolve_eligible(conn, ticker, event_date, today):
                reresolve_candidates.append((DisagreementRow(
                    ticker=ticker,
                    company_name=company_name or "",
                    finnhub_date=event_date,
                    yf_dates=yf_dates,
                    tier=tier,
                    finnhub_confirmed=bool(date_confirmed),
                ), current_sig))
            continue

        # Enrich with EDGAR cadence signal. Fail silently if EDGAR has no
        # data — it's a bonus hint, not a blocker.
        edgar_ref: str | None = None
        edgar_fh_offset: int | None = None
        edgar_yf_offset: int | None = None
        try:
            sig = infer_cadence_signal(ticker, event_date)
            if sig:
                edgar_ref = sig.reference_date
                edgar_fh_offset = sig.days_from_ref
                # Re-use same reference by recomputing offset for yfinance
                yf_primary = min(yf_dates)  # earliest yf candidate
                sig_yf = infer_cadence_signal(ticker, yf_primary.isoformat())
                if sig_yf and sig_yf.reference_date == sig.reference_date:
                    edgar_yf_offset = sig_yf.days_from_ref
        except Exception as exc:
            logger.debug(f"EDGAR cadence lookup failed for {ticker}: {exc}")

        # Split-day detection: if yfinance's CALL timestamp lands on
        # Finnhub's date (while the release timestamp lands on a
        # different day), this is a release/call split-day pattern, not
        # a true source conflict. UFPT pattern: AMC release Mon (yf
        # release date), BMO call Tue (yf call date == Finnhub date).
        split_day_call: str | None = None
        try:
            from zoneinfo import ZoneInfo
            call_dt = fetch_yfinance_call_for_date(ticker, event_date)
            if call_dt is not None:
                local_call_date = call_dt.astimezone(ZoneInfo("America/New_York")).date().isoformat()
                if local_call_date == event_date:
                    split_day_call = local_call_date
        except Exception as exc:
            logger.debug(f"split-day detection failed for {ticker}: {exc}")

        new_disagreements.append((DisagreementRow(
            ticker=ticker,
            company_name=company_name or "",
            finnhub_date=event_date,
            yf_dates=yf_dates,
            tier=tier,
            finnhub_confirmed=bool(date_confirmed),
            edgar_ref_date=edgar_ref,
            edgar_finnhub_offset=edgar_fh_offset,
            edgar_yf_offset=edgar_yf_offset,
            split_day_call_date=split_day_call,
            edgar_release_date=edgar_release,
        ), current_sig))

    logger.info(
        f"Cross-check: {len(new_disagreements)} new disagreement(s), "
        f"{edgar_corrections} EDGAR auto-correction(s), "
        f"{edgar_uncorroborated} uncorroborated-EDGAR alert(s), "
        f"{suppressed_count} suppressed (already alerted), "
        f"{yf_missing} tickers with no yfinance data"
    )

    # B4 fail-loud: a partial yfinance miss is expected (it's a scrapy source),
    # but if EVERY event in the window returned no yfinance data, that's a
    # systemic outage (429/empty) — the cross-check verified NOTHING, and a
    # green "no disagreements" run would be a lie. Raise so _run_safeguard posts
    # a degraded alert + the workflow goes red. Only the total-failure case
    # trips this; a single live yfinance response clears it (no partial alarm).
    if upcoming and yf_missing == len(upcoming):
        conn.close()
        raise RuntimeError(
            f"yfinance returned no data for ALL {len(upcoming)} cross-checked "
            f"Tier 1/2 event(s) — systemic yfinance outage; cross-check verified "
            f"nothing this run (not trusting the 'no disagreements' result)."
        )

    if not new_disagreements and not reresolve_candidates:
        conn.close()
        return

    # Always log the disagreement detail so it shows up in CI artifacts
    for r, _ in new_disagreements:
        logger.warning(
            f"  T{r.tier} {r.ticker}: Finnhub={r.finnhub_date} "
            f"yfinance={[d.isoformat() for d in r.yf_dates]}"
        )

    # --- Web-search resolution stage (JP 2026-07-08) -----------------------
    # Before asking the operator, search the web for the COMPANY'S OWN
    # announced date (web_resolver.py). A high-confidence announcement that
    # matches one candidate auto-locks it through the same machinery as a
    # Slack `lock` reply; anything weaker becomes a hint line on the question
    # thread. Sits between EDGAR (authoritative, post-hoc) and the operator
    # in the source-priority hierarchy. Capped per run to bound cost; never
    # raises (the resolver returns None on any failure -> ask-the-operator).
    web_resolved: list[tuple[DisagreementRow, str, str, "WebVerdict"]] = []
    still_open: list[tuple[DisagreementRow, str]] = []
    # Rows whose auto-resolution matched but whose calendar move FAILED: their
    # dedup signature must NOT be persisted, or the unchanged yfinance dates
    # would suppress the row next run and "will retry" would be a lie
    # (codex 2026-07-08). Cost: the question re-posts daily until the calendar
    # is back — loud beats silently stuck.
    web_retry_keys: set[tuple[str, str]] = set()
    web_attempts = 0
    reresolve_delivery_failures: list[str] = []
    # New disagreements first (they are about to be posted); re-resolution of
    # already-open questions only spends whatever is left of the per-run cap.
    # Re-checks go least-recently-attempted first (never-tried = ""), so
    # rows beyond the per-run cap rotate in instead of starving (codex r3).
    reresolve_candidates.sort(key=lambda rs: (
        kv_get(conn, _web_reresolve_key(rs[0].ticker, rs[0].finnhub_date)) or "",
        rs[0].finnhub_date, rs[0].ticker,
    ))
    web_work = [(r, sig, False) for r, sig in new_disagreements] + [
        (r, sig, True) for r, sig in reresolve_candidates
    ]
    for r, sig, is_reresolve in web_work:
        verdict = None
        if is_reresolve and not dry_run and _has_unread_operator_reply(
            conn, r.ticker, r.finnhub_date
        ):
            # The operator has answered since the last poll; the reply poller
            # runs AFTER this step, so acting now would pre-empt (and then
            # silently discard) the human's command (codex r4).
            logger.info(
                f"Web re-resolve: {r.ticker} skipped - unread operator reply"
            )
            continue
        if not dry_run and ANTHROPIC_API_KEY and web_attempts < _WEB_RESOLVE_MAX:
            web_attempts += 1
            if is_reresolve:
                kv_set(conn, _web_reresolve_key(r.ticker, r.finnhub_date),
                       today.isoformat())
            verdict = resolve_disagreement(
                r.ticker, r.company_name, r.finnhub_date, r.yf_dates, today
            )
        if verdict and verdict.announced_date:
            # Structured verdict for the Read line (board #515) - set for
            # every confidence; _xcheck_verdict decides what it may drive.
            r.web_announced_date = verdict.announced_date
            r.web_confidence = verdict.confidence
            r.web_source_verified = bool(getattr(verdict, "source_verified", False))
        if verdict and verdict.confidence == "high" and verdict.announced_date:
            ann = verdict.announced_date
            if is_reresolve and _has_unread_operator_reply(
                conn, r.ticker, r.finnhub_date
            ):
                # Re-checked AFTER the (slow) web search, immediately before
                # mutating: a reply posted during the lookup must win (r5).
                logger.info(
                    f"Web re-resolve: {r.ticker} not applied - operator "
                    f"replied during the lookup"
                )
                continue
            if ann == r.finnhub_date:
                # Company confirms Finnhub's date: lock in place, no move.
                set_date_lock(conn, r.ticker, ann, True)
                conn.execute(
                    "UPDATE events SET date_confirmed = 1, "
                    "updated_at = datetime('now') "
                    "WHERE ticker = ? AND event_date = ?",
                    (r.ticker, ann),
                )
                conn.commit()
                if is_reresolve:
                    # The open question is answered - close it so the reply
                    # poller and the open-question count stop carrying it.
                    update_question_state(conn, r.ticker, ann, "resolved")
                logger.info(
                    f"Web resolver: {r.ticker} locked at Finnhub date {ann} "
                    f"({verdict.source_url})"
                )
                web_resolved.append((r, ann, "Finnhub", verdict))
                continue
            if any(ann == d.isoformat() for d in r.yf_dates):
                # Company confirms yfinance's date: calendar-first move + lock
                # (same path as a Slack `lock <date>` reply).
                try:
                    moved = _apply_edgar_auto_correction(
                        conn, cal_service, r.ticker, r.finnhub_date, ann,
                        reason="web-search auto-resolution",
                    )
                except Exception as exc:
                    logger.error(f"Web resolver lock failed for {r.ticker}: {exc}")
                    moved = False
                if moved:
                    # The move carries the question fields to the new row;
                    # close the question there, or a stale reply in the old
                    # thread could still drive the verified, locked date.
                    _snap = get_question_snapshot(conn, r.ticker, ann)
                    if _snap and _snap.get("question_state") in (
                        "open", "monitoring", "snoozed"
                    ):
                        update_question_state(conn, r.ticker, ann, "resolved")
                    logger.info(
                        f"Web resolver: {r.ticker} moved+locked at yfinance "
                        f"date {ann} ({verdict.source_url})"
                    )
                    web_resolved.append((r, ann, "yfinance", verdict))
                    continue
                if is_reresolve:
                    # Already has an open question; the kv stamp retries
                    # tomorrow. Never re-post the thread.
                    logger.warning(
                        f"Web re-resolve: {r.ticker} company date {ann} matches "
                        f"yfinance but the calendar move failed - retry next day"
                    )
                    # Still tell the thread (codex r6): the evidence must
                    # not vanish while the calendar is down.
                    if _surface_web_reresolve(conn, r, dry_run) == "failed":
                        reresolve_delivery_failures.append(r.ticker)
                    continue
                r.web_note = (
                    f"company announced {ann} (matches yfinance) but the "
                    f"calendar move failed — will retry next run"
                )
                web_retry_keys.add((r.ticker, r.finnhub_date))
            else:
                # A third date neither source has: never auto-lock (mirrors
                # the uncorroborated-EDGAR rule) — surface for the operator.
                if is_reresolve:
                    if _surface_web_reresolve(conn, r, dry_run) == "failed":
                        reresolve_delivery_failures.append(r.ticker)
                    continue
                r.web_note = (
                    f"company announced *{ann}* — matches NEITHER source; "
                    f"{verdict.note}"
                )
        elif verdict and (verdict.note or verdict.announced_date):
            r.web_note = (
                f"{verdict.confidence} confidence — "
                f"{verdict.note or verdict.announced_date}"
            )
        if is_reresolve:
            # Its question thread is already posted: no move, no new thread,
            # but NEW company evidence is replied into that thread (once per
            # distinct date+confidence) so it is never silently discarded.
            if _surface_web_reresolve(conn, r, dry_run) == "failed":
                reresolve_delivery_failures.append(r.ticker)
            continue
        still_open.append((r, sig))

    if web_resolved:
        logger.info(
            f"Cross-check web resolver: {len(web_resolved)} auto-resolved, "
            f"{len(still_open)} still open ({web_attempts} searched)"
        )

    disagreement_rows = [r for r, _ in still_open]
    posted = True
    # Cross-check disagreements route to the status-reports channel so
    # the earnings channel stays focused on actual earnings updates.
    # Falls back to the earnings channel if status secrets are unset.
    target_channel = SLACK_STATUS_CHANNEL_ID or SLACK_CHANNEL_ID
    target_webhook = SLACK_WEBHOOK_STATUS or SLACK_WEBHOOK_EARNINGS
    bot_path = bool(SLACK_BOT_TOKEN and target_channel)

    # Auto-resolved FYIs (no open question — the date is already locked).
    # Best-effort: the lock is committed either way; a failed FYI is logged,
    # never retried, and never fails the run (unlike question delivery).
    if not dry_run and web_resolved:
        for r, ann, src, verdict in web_resolved:
            try:
                blocks = build_web_resolution_blocks(
                    r, ann, src, verdict.source_url, verdict.note
                )
                fb = build_web_resolution_fallback(r, ann, src)
                if bot_path:
                    slack_post_message(
                        SLACK_BOT_TOKEN, target_channel, blocks=blocks, text=fb
                    )
                elif target_webhook:
                    post_slack(target_webhook, blocks, fb)
            except (SlackAPIError, NotificationError) as exc:
                logger.error(f"Web-resolution FYI post failed for {r.ticker}: {exc}")

    if not dry_run and disagreement_rows and bot_path:
        # v9 per-thread path: summary header + one thread parent per row.
        # Persist each thread_ts back to the event row so --check-replies
        # can later poll for resolution.
        try:
            slack_post_message(
                SLACK_BOT_TOKEN,
                target_channel,
                blocks=build_crosscheck_summary_blocks(disagreement_rows, today),
                text=build_crosscheck_summary_fallback(disagreement_rows),
            )
            for r in disagreement_rows:
                ts = slack_post_message(
                    SLACK_BOT_TOKEN,
                    target_channel,
                    blocks=build_crosscheck_thread_blocks(r, today),
                    text=build_crosscheck_thread_fallback(r),
                )
                open_question(
                    conn,
                    r.ticker,
                    r.finnhub_date,
                    thread_ts=ts,
                    kind="xcheck",
                    first_seen_iso=today.isoformat(),
                    channel_id=target_channel,
                )
                # Delivered: the card carries this web evidence, so a later
                # re-resolve must not repeat it. Marked only AFTER the post
                # succeeds - a failed card must not gag the evidence (r2).
                _mark_web_evidence_delivered(conn, r)
        except SlackAPIError as exc:
            logger.error(f"Cross-check Slack post failed (bot path): {exc}")
            posted = False
    elif not dry_run and disagreement_rows and target_webhook:
        # Legacy webhook fallback: single batched message, no replies.
        try:
            post_slack(
                target_webhook,
                build_crosscheck_blocks(disagreement_rows, today),
                build_crosscheck_fallback(disagreement_rows, today),
            )
        except NotificationError as exc:
            logger.error(f"Cross-check Slack post failed: {exc}")
            posted = False

    # Only update the dedup state if the alert actually went out (or if
    # there's no webhook configured — in which case we'd suppress forever
    # anyway). On Slack failure, leave the state untouched so the next
    # run retries.
    if not dry_run and posted:
        for r, sig in new_disagreements:
            if (r.ticker, r.finnhub_date) in web_retry_keys:
                # Auto-resolution matched but the calendar move failed — leave
                # the signature unset so the next run reaches the resolver
                # again instead of being dedup-suppressed (codex 2026-07-08).
                continue
            conn.execute(
                "UPDATE events SET last_xcheck_yf_dates = ? "
                "WHERE ticker = ? AND event_date = ?",
                (sig, r.ticker, r.finnhub_date),
            )
        conn.commit()
    conn.close()

    # Date-disagreement alerts are part of the date-correctness layer; if
    # delivery failed, fail the workflow (dedup left untouched → retry next
    # run). run_cross_check runs under _run_safeguard, so this also posts a
    # degraded-health alert.
    if not dry_run and not posted:
        raise RuntimeError(
            f"Cross-check disagreement alert delivery failed for "
            f"{len(disagreement_rows)} row(s) — left for retry"
        )
    if not dry_run and reresolve_delivery_failures:
        # Same fail-loud rule for re-resolution evidence: its attempt stamp
        # was cleared, so the next run retries; this run must not look green.
        raise RuntimeError(
            f"Web re-resolution evidence undeliverable for "
            f"{', '.join(reresolve_delivery_failures)} — left for retry"
        )


# ---------------------------------------------------------------------------
# Slack reply polling (v9): drive resolution from in-thread commands
# ---------------------------------------------------------------------------


def _yf_dates_from_signature(sig: str | None) -> list[str]:
    """Recover the list of yfinance ISO dates from a stored signature."""
    if not sig:
        return []
    return [s for s in sig.split(",") if s]


def _ack_in_thread(thread_ts: str, text: str, channel_id: str | None = None) -> None:
    """Post a short text-only ack in the thread. Logs but does not raise."""
    if not SLACK_BOT_TOKEN:
        return
    target = channel_id or SLACK_CHANNEL_ID
    if not target:
        return
    try:
        slack_post_message(
            SLACK_BOT_TOKEN,
            target,
            text=text,
            thread_ts=thread_ts,
        )
    except SlackAPIError as exc:
        logger.error(f"Ack post failed: {exc}")


# --- B2 re-alert policy ------------------------------------------------------
# States that mean the operator has ALREADY answered this question. Re-posting
# would contradict the ack we gave them (`ignore` promises "won't re-alert for
# this event") and would mint a fresh thread, orphaning the reply they left in
# the old one. See test_unseen_questions.py.
_ANSWERED_QUESTION_STATES = frozenset({"dismissed", "resolved", "monitoring"})

# An UNANSWERED question still deserves visibility, but not a new thread every
# morning. Escalate on a doubling backoff instead — the operator sees it come
# back at 2, 4, 8, 16 ... missed runs, in the SAME thread they can reply to.
_UNSEEN_FIRST_ALERT = 2


def _unseen_escalation_key(ticker: str, event_date: str) -> str:
    return f"unseen_escalated:{ticker}:{event_date}"


def _unseen_alert_suppressed(
    q: dict | None,
    today: date,
    *,
    date_locked: int | None = 0,
    date_confirmed: int | None = 0,
    announcement_url: str | None = None,
) -> str | None:
    """Reason this unseen alert must not fire, or None to let it through.

    TWO independent lanes can answer "we already know when this reports", and until
    2026-08-03 only one of them was consulted.

    **Lane 1 — the DB's own date truth.** The 2026-07-25 fix taught this guard to read
    `question_state`, which closes the loop when the operator replies IN SLACK. But a
    date can be settled without any Slack reply ever existing: `--lock TICKER:DATE` from
    the CLI, a corroborated EDGAR 8-K 2.02 auto-correction, an IR RSS/email
    announcement, or the web resolver. None of those touch `question_state`, so the
    alert kept firing with `Status: New` against a date the system had already pinned.
    `HCAT` did exactly this the day after its 2026-08-06 lock — the alert body quoted
    the very date the lock had set.

    * `date_locked` suppresses outright. D2 makes daily sync and reconcile SKIP a locked
      event by design, so "Finnhub stopped returning it" is the expected consequence of
      the lock, not news.
    * `date_confirmed` suppresses **only with an `announcement_url`**, and the
      distinction is load-bearing. With a URL the confirmation came from the COMPANY
      (IR feed, IR email, high-confidence web resolver) — tiers 2-4 of the documented
      source hierarchy, all of which outrank Finnhub at tier 5, so Finnhub's silence
      says nothing. Without one, `date_confirmed` was derived from Finnhub's own `hour`
      field; Finnhub confirming a date and THEN dropping the event is a genuine anomaly
      and must still be surfaced.

    **Lane 2 — an answered Slack question.** Only an UNSEEN question may suppress an
    unseen alert: `question_state` and `slack_thread_ts` live on the event row and are
    shared by all three question kinds, so gating on state alone would let a resolved
    cross-check question silence a real, unrelated missing-from-Finnhub condition
    (Codex R1 P1, 2026-07-25).
    """
    if date_locked:
        return "date is locked (sync and reconcile skip locked events by design)"
    if date_confirmed and announcement_url:
        return "date confirmed by the company itself (announcement on file)"
    if not q or q.get("slack_question_kind") != "unseen":
        return None
    state = q.get("question_state")
    if state in _ANSWERED_QUESTION_STATES:
        return f"question already {state}"
    if state == "snoozed":
        until = q.get("question_snooze_until")
        if until and until > today.isoformat():
            return f"snoozed until {until}"
    return None


def _unseen_escalation_due(miss_count: int, last_escalated: int | None) -> bool:
    """True when an already-open unseen question should re-surface.

    Anchored to the last SUCCESSFUL post, not to the raw counter. Testing
    exact membership of a doubling set (`miss_count in {2,4,8,...}`) silently
    lost alerts: the counter is committed before the Slack post, so a post
    that FAILED at count 4 left the next run at count 5 — not a member — and
    nothing surfaced until 8 (Codex R2 P1, 2026-07-25). Comparing against the
    last delivered count makes a missed delivery still due on the next run.
    """
    if miss_count < _UNSEEN_FIRST_ALERT:
        return False
    if not last_escalated:
        return True
    return miss_count >= last_escalated * 2


def _live_unseen_thread(q: dict | None) -> tuple[str, str] | None:
    """`(thread_ts, channel_id)` to escalate into, or None to open fresh.

    Must be an OPEN thread of kind `unseen`. Posting the unseen card into an
    xcheck/urgent thread would leave `--check-replies` parsing replies with
    the wrong grammar, so unseen-only commands (`reported`) would be rejected
    (Codex R1 P1).

    The channel comes from the THREAD, not from current config: a `thread_ts`
    is only valid in the channel it was created in, so escalating into the
    live `unseen_channel` after a channel change would raise
    `thread_not_found` and red the daily run (Codex R2 P1). A row with no
    recorded channel (legacy) is treated as having no live thread — opening a
    fresh question is strictly safer than guessing.
    """
    if not q or q.get("slack_question_kind") != "unseen":
        return None
    if q.get("question_state") != "open":
        return None
    ts = q.get("slack_thread_ts")
    channel = q.get("slack_channel_id")
    if not ts or not channel:
        return None
    return ts, channel


def _apply_action(
    conn,
    q: dict,
    action: ParsedAction,
    today: date,
    cal_service=None,
) -> str | None:
    """Apply a ParsedAction to DB state. No-ops on UNKNOWN/HELP.

    Returns an OVERRIDE ack string to post in-thread instead of the parser's
    default `action.ack`, or None to use the default. Used so a deferred date-
    changing lock doesn't post the parser's success text ("locked …") when the
    lock wasn't actually applied.
    """
    from storage import kv_set  # local import to keep the top of file tidy
    ticker = q["ticker"]
    event_date = q["event_date"]

    if action.action == ACT_LOCK:
        new_date = action.payload["date"]
        if new_date != event_date:
            # Locking a DIFFERENT date is a date move + lock. Route through the
            # shared calendar-FIRST helper so the Calendar event actually moves
            # before the DB row is locked — a bare DB update here would lock the
            # row at the new date while Calendar stayed on the old one, and the
            # lock then blocks reconcile/daily-sync from ever fixing it (the
            # same stuck state EDGAR auto-correction guards against).
            moved = _apply_edgar_auto_correction(
                conn, cal_service, ticker, event_date, new_date,
                reason="Slack lock reply",
            )
            if not moved:
                # Calendar unavailable/failed (Tier 1/2) — lock NOT applied;
                # leave the question open and tell the user (don't let the
                # parser's success ack imply the date is pinned).
                logger.warning(
                    f"Slack lock for {ticker} {event_date}->{new_date} deferred "
                    f"(calendar move failed); not locking — will retry"
                )
                return (
                    f":warning: Calendar unavailable — *lock not applied* for "
                    f"`{ticker}` → {new_date}. This reply is now consumed; "
                    f"reply `lock {new_date}` again once Calendar is back."
                )
            update_question_state(conn, ticker, new_date, "resolved")
            return None
        # Locking the CURRENT date: no calendar move needed.
        set_date_lock(conn, ticker, new_date, True)
        update_question_state(conn, ticker, new_date, "resolved")
        return None

    if action.action == ACT_CONFIRM_FH:
        conn.execute(
            "UPDATE events SET date_confirmed = 1, updated_at = datetime('now') "
            "WHERE ticker = ? AND event_date = ?",
            (ticker, event_date),
        )
        conn.commit()
        update_question_state(conn, ticker, event_date, "resolved")
        return

    if action.action == ACT_WAIT:
        update_question_state(conn, ticker, event_date, "monitoring")
        return

    if action.action == ACT_SNOOZE:
        days = action.payload["days"]
        until = (today + timedelta(days=days)).isoformat()
        update_question_state(
            conn, ticker, event_date, "snoozed", snooze_until_iso=until
        )
        return

    if action.action == ACT_IGNORE:
        update_question_state(conn, ticker, event_date, "dismissed")
        return

    if action.action == ACT_REPORTED:
        conn.execute(
            "UPDATE events SET reported = 1, unseen_run_count = 0, "
            "updated_at = datetime('now') "
            "WHERE ticker = ? AND event_date = ?",
            (ticker, event_date),
        )
        conn.commit()
        update_question_state(conn, ticker, event_date, "resolved")
        return

    if action.action == ACT_IR:
        kv_set(conn, f"ir_feed:{ticker}", action.payload["url"])
        update_question_state(conn, ticker, event_date, "resolved")
        return

    if action.action == ACT_NOTE:
        # Store as a numbered note under note:TICKER:DATE:N. Keeps history.
        from storage import kv_list_prefix
        existing = kv_list_prefix(conn, f"note:{ticker}:{event_date}:")
        next_n = len(existing) + 1
        kv_set(
            conn,
            f"note:{ticker}:{event_date}:{next_n}",
            f"{today.isoformat()} {action.payload['text']}",
        )
        return

    # HELP/STATUS/UNKNOWN have no DB side effects — caller already handled ack.


def run_check_replies(dry_run: bool = False, days_lookback: int = 14):
    """
    Poll Slack threads for replies on open questions and apply them.

    For each event with slack_thread_ts set and a non-terminal state,
    this fetches replies posted after the watermark, parses each, applies
    the resulting action to DB state, and posts a short ack in-thread.

    Snoozed questions whose snooze window has expired transition back to
    `open` so the next disagreement detection can re-alert.
    """
    if not SLACK_BOT_TOKEN or not (SLACK_CHANNEL_ID or SLACK_STATUS_CHANNEL_ID):
        logger.info(
            "--check-replies: SLACK_BOT_TOKEN and at least one of "
            "SLACK_CHANNEL_ID/SLACK_STATUS_CHANNEL_ID must be set; skipping"
        )
        return

    conn = init_db()
    today = date.today()
    questions = list_open_questions(conn)
    if not questions:
        logger.info("--check-replies: no open questions")
        conn.close()
        return

    # Calendar service for `lock <date>` replies that MOVE an event (the move
    # must go through the calendar before the DB row is locked). Best-effort:
    # if it's down, a date-changing lock defers and the user retries.
    cal_service = None
    if not dry_run and GOOGLE_CALENDAR_ID:
        try:
            cal_service = get_calendar_service()
        except Exception as exc:
            logger.warning(f"Calendar service unavailable for --check-replies: {exc}")

    processed = 0
    acked = 0
    deferred = 0
    snoozed_reopened = 0
    fetch_attempts = 0
    fetch_failures = 0
    for q in questions:
        # Snooze expiry → reopen so next detection fires fresh
        if q["question_state"] == "snoozed":
            until = q["question_snooze_until"]
            if until and until <= today.isoformat():
                update_question_state(conn, q["ticker"], q["event_date"], "open")
                snoozed_reopened += 1
                q["question_state"] = "open"

        thread_ts = q["slack_thread_ts"]
        oldest = q["slack_last_reply_ts"]
        # Per-thread channel (v10). NULL on legacy rows posted before the
        # status-reports split — fall back to SLACK_CHANNEL_ID for those.
        channel_id = q.get("slack_channel_id") or SLACK_CHANNEL_ID
        if not channel_id:
            continue
        fetch_attempts += 1
        try:
            replies = fetch_thread_replies(
                SLACK_BOT_TOKEN, channel_id, thread_ts, oldest=oldest
            )
        except SlackAPIError as exc:
            logger.error(
                f"Reply fetch failed for {q['ticker']}@{q['event_date']}: {exc}"
            )
            fetch_failures += 1
            continue
        if not replies:
            continue

        kind = q["slack_question_kind"] or "xcheck"
        ctx = ReplyContext(
            ticker=q["ticker"],
            event_date=q["event_date"],
            kind=kind,
            finnhub_date=q["event_date"] if kind == "xcheck" else None,
            yf_dates=_yf_dates_from_signature(q["last_xcheck_yf_dates"]),
        )

        latest_ts = oldest
        for reply in replies:
            if reply.is_bot:
                latest_ts = reply.ts
                continue
            action = parse_reply(reply.text, ctx)

            # `acked` counts acks ACTUALLY posted (incremented next to each
            # _ack_in_thread, only when not dry-run) so the summary matches
            # reality rather than the parser's intent.
            if action.action == ACT_HELP:
                if not dry_run:
                    _ack_in_thread(thread_ts, format_help(kind), channel_id)
                    acked += 1
            elif action.action == ACT_STATUS:
                if not dry_run:
                    _ack_in_thread(thread_ts, format_status(q, today), channel_id)
                    acked += 1
            elif action.action == ACT_UNKNOWN:
                if not dry_run:
                    _ack_in_thread(thread_ts, f":x: {action.error}", channel_id)
                    acked += 1
            else:
                if not dry_run:
                    override_ack = _apply_action(
                        conn, q, action, today, cal_service=cal_service
                    )
                    # An override (e.g. a deferred lock) replaces the parser's
                    # default success ack so we never tell the user a date is
                    # pinned when it isn't — and it means the action did NOT
                    # mutate state, so track it separately for the summary.
                    if override_ack is not None:
                        deferred += 1
                    ack_text = override_ack if override_ack is not None else action.ack
                    if ack_text:
                        _ack_in_thread(thread_ts, ack_text, channel_id)
                        acked += 1

            latest_ts = reply.ts
            processed += 1

        if not dry_run and latest_ts and latest_ts != oldest:
            advance_reply_watermark(conn, q["ticker"], q["event_date"], latest_ts)

    # B5 fail-loud: an isolated thread-fetch failure is tolerable (skip it, retry
    # next run), but if EVERY reply fetch we attempted failed, the Slack
    # token/scope is broken (e.g. conversations.replies revoked) — no operator
    # command (lock/confirm/snooze/...) can land, and a green run would hide it.
    # Raise so _run_safeguard alerts + the workflow goes red. Partial failures
    # pass (one broken thread must not block the others).
    if fetch_attempts and fetch_failures == fetch_attempts:
        conn.close()
        raise RuntimeError(
            f"Slack reply fetch failed for ALL {fetch_attempts} open question(s) "
            f"— conversations.replies is unavailable; no reply commands could be "
            f"applied this run (not trusting a green --check-replies)."
        )

    logger.info(
        f"--check-replies: {processed} reply(ies) processed, "
        f"{acked} ack(s) posted ({deferred} deferred), "
        f"{snoozed_reopened} snoozed reopened"
    )
    conn.close()


# ---------------------------------------------------------------------------
# Date-lock management (D2)
# ---------------------------------------------------------------------------


def _parse_lock_arg(value: str) -> tuple[str, str]:
    """Parse a TICKER:YYYY-MM-DD argument. Raises ValueError on bad input."""
    if ":" not in value:
        raise ValueError(f"Expected TICKER:YYYY-MM-DD, got {value!r}")
    ticker, event_date = value.split(":", 1)
    ticker = ticker.strip().upper()
    event_date = event_date.strip()
    # Validate date
    date.fromisoformat(event_date)
    if not ticker:
        raise ValueError("Ticker cannot be empty")
    return ticker, event_date


def run_set_lock(target: str, locked: bool):
    """Set or clear the date-lock on an event. target format: TICKER:YYYY-MM-DD."""
    try:
        ticker, event_date = _parse_lock_arg(target)
    except ValueError as exc:
        logger.error(f"Invalid lock argument: {exc}")
        sys.exit(1)

    conn = init_db()
    ok = set_date_lock(conn, ticker, event_date, locked)
    conn.close()

    if not ok:
        logger.error(
            f"No event found for {ticker} on {event_date}. "
            f"Nothing to {'lock' if locked else 'unlock'}."
        )
        sys.exit(1)

    verb = "Locked" if locked else "Unlocked"
    logger.info(f"{verb} {ticker} {event_date}")


def run_list_locks():
    """Print currently-locked events."""
    conn = init_db()
    locks = list_locked_events(conn)
    conn.close()

    if not locks:
        print("No events are currently date-locked.")
        return
    print(f"{len(locks)} event(s) currently date-locked:")
    for lock in locks:
        ticker = lock["ticker"]
        ev_date = lock["event_date"]
        hour = lock["event_hour"] or "TBD"
        tier = lock["tier"]
        co = f" — {lock['company_name']}" if lock["company_name"] else ""
        print(f"  {ticker} (T{tier}) {ev_date} {hour}{co}")


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def main():
    parser = argparse.ArgumentParser(
        description="Earnings Intelligence System — earnings calendar sync and workflow"
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Preview external writes (Calendar/TickTick/Slack) and skip the "
             "reported flag. NOT fully side-effect-free: still upserts events + "
             "estimate snapshots into SQLite.",
    )
    parser.add_argument(
        "--populate-db-only",
        action="store_true",
        help="Alias for --dry-run, named for the CI use of seeding the SQLite "
             "DB with events/estimates without any external writes.",
    )
    parser.add_argument(
        "--backfill",
        action="store_true",
        help="Also check the past 30 days for any missed earnings",
    )
    parser.add_argument(
        "--cleanup",
        action="store_true",
        help="Scan calendar for duplicate events and delete extras",
    )
    parser.add_argument(
        "--no-ticktick",
        action="store_true",
        help="Skip TickTick task creation",
    )
    parser.add_argument(
        "--ticktick-status",
        action="store_true",
        help="Show TickTick earnings review queue status",
    )
    parser.add_argument(
        "--reconcile-ticktick",
        action="store_true",
        help="Reconcile Tier 1/2 TickTick tasks against DB truth: fix stale "
             "dates, mark reported names [REPORTED], backfill lost pointers. "
             "Use with --dry-run to preview changes without writing.",
    )
    parser.add_argument(
        "--weekly-digest",
        action="store_true",
        help="Build and send the weekly earnings digest (Slack + email HTML for MCP draft)",
    )
    parser.add_argument(
        "--season-progress",
        action="store_true",
        help="Post the portfolio earnings-season progress card (Portfolio + "
             "Researching): who has reported, the post-earnings reaction, and "
             "who is still to come. Silent unless a name newly reported since "
             "the last post; use --force to post anyway.",
    )
    parser.add_argument(
        "--forward-calendar",
        action="store_true",
        help="With --season-progress: also append the Sunday forward calendar "
             "(the week ahead day by day, then the rest of the season) and post "
             "unconditionally, even when nothing new has reported.",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="With --season-progress: post the full standings even when no "
             "name has newly reported.",
    )
    parser.add_argument(
        "--check-results",
        action="store_true",
        help="Check for newly-reported earnings on --date (default: today); post results to Slack",
    )
    parser.add_argument(
        "--check-missed-results",
        action="store_true",
        help="EDGAR backstop: alert when a Tier 1/2 name reported (SEC 8-K "
             "Item 2.02) but Finnhub has no actuals yet (the FIVE-class miss)",
    )
    parser.add_argument(
        "--daily-summary",
        action="store_true",
        help="Post same-day NARRATIVE summaries (guidance + what moved the story, "
             "sourced from the SEC 8-K EX-99 press release) for Tier 1/2 names "
             "reporting on --date. Complements --check-results, which posts the numbers.",
    )
    parser.add_argument(
        "--no-llm",
        action="store_true",
        help="For --daily-summary: skip the LLM narrative pass (guidance extraction "
             "is deterministic and still runs). Zero metered API spend.",
    )
    parser.add_argument(
        "--date",
        type=str,
        default=None,
        help="Target date (YYYY-MM-DD) for --check-results / --daily-summary. "
             "Defaults to today.",
    )
    parser.add_argument(
        "--no-heartbeat",
        action="store_true",
        help="Skip the Slack success heartbeat at the end of the run",
    )
    parser.add_argument(
        "--reconcile-calendar",
        action="store_true",
        help="Detect and fix calendar/Finnhub date drift; silent no-op if in sync",
    )
    parser.add_argument(
        "--lock",
        metavar="TICKER:YYYY-MM-DD",
        help="Lock an event's date so sync/reconcile won't overwrite it with Finnhub",
    )
    parser.add_argument(
        "--unlock",
        metavar="TICKER:YYYY-MM-DD",
        help="Remove a date lock",
    )
    parser.add_argument(
        "--list-locks",
        action="store_true",
        help="Show all currently date-locked events",
    )
    parser.add_argument(
        "--cross-check",
        action="store_true",
        help="Compare Finnhub's upcoming Tier 1/2 dates against yfinance; alert on disagreement",
    )
    parser.add_argument(
        "--refresh-descriptions",
        action="store_true",
        help="Rewrite title + description for all tagged upcoming calendar events from current DB state",
    )
    parser.add_argument(
        "--check-announcements",
        action="store_true",
        help="Scan configured IR RSS feeds (ir_feeds.json) for earnings-date announcements; upgrade estimated Tier 1 events to confirmed when found",
    )
    parser.add_argument(
        "--check-ir-emails",
        action="store_true",
        help="Scan Gmail (via gmail_token.json) for IR-alert emails on Tier 1/2 estimated events; upgrade to confirmed and store the Gmail thread URL",
    )
    parser.add_argument(
        "--check-replies",
        action="store_true",
        help="Poll Slack threads for replies on open questions; apply commands (lock/wait/snooze/ignore/etc) to DB state",
    )
    parser.add_argument(
        "--consensus-preview",
        action="store_true",
        help="Build the pre-earnings consensus-metrics preview (StreetAccount §9A) "
             "for upcoming Tier-1 reporters and post to #street-account",
    )
    parser.add_argument(
        "--snapshot-consensus",
        action="store_true",
        help="Snapshot FMP's forward ANNUAL consensus for every open event whose "
             "release is still ahead (all tiers) into consensus_snapshot -- the "
             "pre-print figure board #298's guidance square compares against. "
             "With --dry-run: list the window, make zero FMP calls.",
    )
    parser.add_argument(
        "--merge-consensus-snapshots",
        action="store_true",
        help="Merge the restored consensus-snapshots side file "
             "(CONSENSUS_SNAPSHOT_FILE) into consensus_snapshot, then exit. CI runs "
             "it before any results step so the guidance square sees snapshots "
             "whose earnings-db save was lost. No FMP calls.",
    )
    parser.add_argument(
        "--preview-ticker",
        type=str,
        default=None,
        metavar="TICKER",
        help="Restrict --consensus-preview to a single ticker's next upcoming event (any tier)",
    )
    parser.add_argument(
        "--preview-days",
        type=int,
        default=3,
        help="Look-ahead window (days) for --consensus-preview reporter selection (default: 3)",
    )
    args = parser.parse_args()

    # --populate-db-only is a self-documenting alias for --dry-run (DB writes
    # only, no external side effects). Fold it in so all downstream checks of
    # args.dry_run see it.
    if getattr(args, "populate_db_only", False):
        args.dry_run = True

    if args.list_locks:
        run_list_locks()
    elif args.lock:
        run_set_lock(args.lock, locked=True)
    elif args.unlock:
        run_set_lock(args.unlock, locked=False)
    elif args.ticktick_status:
        config = get_ticktick_config()
        if not config:
            logger.error("TickTick not configured. Set TICKTICK_ACCESS_TOKEN in .env")
            sys.exit(1)
        show_ticktick_status(config["token"])
    elif args.reconcile_ticktick:
        run_reconcile_ticktick(dry_run=args.dry_run)
    elif args.weekly_digest:
        run_weekly_digest(dry_run=args.dry_run)
    elif args.season_progress:
        run_season_progress(
            dry_run=args.dry_run,
            as_of=date.fromisoformat(args.date) if args.date else None,
            forward_calendar=args.forward_calendar,
            force=args.force,
        )
    elif args.check_results:
        run_check_results(
            target_date=args.date,
            dry_run=args.dry_run,
            skip_heartbeat=args.no_heartbeat,
        )
    elif args.daily_summary:
        run_daily_summary(
            target_date=args.date,
            dry_run=args.dry_run,
            with_narrative=not args.no_llm,
        )
    elif args.check_missed_results:
        _run_safeguard(
            "EDGAR missed-results backstop",
            lambda: run_edgar_results_fallback(
                dry_run=args.dry_run,
                skip_heartbeat=args.no_heartbeat,
            ),
        )
    elif args.reconcile_calendar:
        run_reconcile_calendar(dry_run=args.dry_run)
    elif args.cross_check:
        _run_safeguard(
            "cross-check (Finnhub vs yfinance + EDGAR)",
            lambda: run_cross_check(dry_run=args.dry_run),
        )
    elif args.refresh_descriptions:
        run_refresh_descriptions(dry_run=args.dry_run)
    elif args.check_announcements:
        run_check_announcements(dry_run=args.dry_run)
    elif args.check_ir_emails:
        run_check_ir_emails(dry_run=args.dry_run)
    elif args.check_replies:
        _run_safeguard(
            "Slack reply processing",
            lambda: run_check_replies(dry_run=args.dry_run),
        )
    elif args.snapshot_consensus:
        run_snapshot_consensus(dry_run=args.dry_run)
    elif args.merge_consensus_snapshots:
        run_merge_consensus_snapshots()
    elif args.consensus_preview:
        run_consensus_preview(
            dry_run=args.dry_run,
            days_ahead=args.preview_days,
            ticker=args.preview_ticker,
        )
    elif args.cleanup:
        conn = init_db()
        cleanup_duplicates(conn, dry_run=args.dry_run)
        conn.close()
    else:
        run(
            dry_run=args.dry_run,
            backfill=args.backfill,
            skip_ticktick=args.no_ticktick,
            skip_heartbeat=args.no_heartbeat,
        )


if __name__ == "__main__":
    main()
