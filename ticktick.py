"""
TickTick integration — the execution surface for earnings review work.

Creates quarterly task lists and per-company review tasks for Tier 1+2 names.
Calendar answers "when is this happening?" — TickTick answers "what do I need
to do about it?"

Uses the TickTick Open API v1:
  - POST /open/v1/project  — create a list
  - GET  /open/v1/project  — list all projects
  - POST /open/v1/task     — create a task
  - GET  /open/v1/task/{projectId}/{taskId} — get task details
"""

import os
import logging
import re
from datetime import datetime, timezone

import requests

from config import TIMEZONE, TIMING_LABELS, UNSEEN_STALE_RUNS
from storage import date_to_quarter, get_last_sync_completed, OPEN_EVENT_SQL
import classification_tags

logger = logging.getLogger("earnings_agent")

TICKTICK_API_BASE = "https://api.ticktick.com/open/v1"


class TickTickError(Exception):
    """Raised when TickTick API operations fail."""
    pass


class TickTickTokenExpired(TickTickError):
    """Raised when the TickTick access token has expired (401)."""
    pass


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------


def get_ticktick_config() -> dict | None:
    """
    Load TickTick configuration from environment.
    Returns dict with token and list_id, or None if not configured.
    """
    token = os.environ.get("TICKTICK_ACCESS_TOKEN")
    if not token:
        return None

    return {
        "token": token,
        "list_id": os.environ.get("TICKTICK_LIST_EARNINGS"),
    }


def _headers(token: str) -> dict:
    return {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json",
    }


# ---------------------------------------------------------------------------
# List (project) management
# ---------------------------------------------------------------------------


TIER_LIST_LABELS = {
    # All Tier 1 consolidated here. "Core Watchlist - " dropped 2026-10-21 (JP:
    # "lets not call it Core Watchlist since it's really just
    # Positions/Researching"); the existing 1Q26-4Q26 lists were renamed in
    # TickTick the same day, so find_or_create_list finds them by this name.
    # earnings_review_coverage/seasons.py parses this suffix and accepts both.
    1: "Positions/Researching",
    2: "HC Svcs, MedTech & Biopharma",
}


def _reporting_quarter(event_date: str) -> str:
    """
    Derive the reporting quarter from an earnings release date.

    Earnings released in Jan-Mar report Q4 of prior year,
    Apr-Jun report Q1, Jul-Sep report Q2, Oct-Dec report Q3.

    Returns e.g. "1Q26" for April 2026 releases.
    """
    from datetime import date as date_type
    dt = date_type.fromisoformat(event_date)
    month = dt.month

    if month <= 3:
        q = 4
        year = dt.year - 1
    elif month <= 6:
        q = 1
        year = dt.year
    elif month <= 9:
        q = 2
        year = dt.year
    else:
        q = 3
        year = dt.year

    return f"{q}Q{year % 100}"


def _quarter_list_name(event_date: str, tier: int = 2, position: str = "") -> str:
    """
    Generate the quarterly list name from an event date and tier.

    Uses the reporting quarter (what period results cover), not the
    calendar quarter of the release date.

    `position` is accepted for backwards compatibility with callers but is
    no longer used — all Tier 1 names land in the same "Positions/Researching"
    list regardless of Portfolio/Researching designation.

    Examples:
      tier=1 -> "1Q26 Earnings - Positions/Researching"
      tier=2 -> "1Q26 Earnings - HC Svcs, MedTech & Biopharma"
      tier=3 -> "1Q26 Earnings"
    """
    rq = _reporting_quarter(event_date)
    tier_label = TIER_LIST_LABELS.get(tier)
    if tier_label:
        return f"{rq} Earnings - {tier_label}"
    return f"{rq} Earnings"


# TickTick folders ("project groups"). JP 2026-10-21: earnings lists live in the
# "Earnings" folder; the IR-signup lists stay in "Work - Investing".
EARNINGS_GROUP_ID = "6ad8d3ee3cd5b51cb6a204b6"
WORK_INVESTING_GROUP_ID = "6887c72473800767fff51d51"


def find_or_create_list(token: str, list_name: str,
                        group_id: str | None = None) -> str | None:
    """
    Find an existing TickTick list by name, or create it.
    Returns the list/project ID, or None on failure.

    A created list goes into `group_id`, defaulting to the Earnings folder
    (override via TICKTICK_EARNINGS_GROUP_ID). A list that already exists is
    returned wherever it sits -- this never moves one.
    """
    # First, try to find existing list
    try:
        resp = requests.get(
            f"{TICKTICK_API_BASE}/project",
            headers=_headers(token),
            timeout=15,
        )
        if resp.status_code == 401:
            raise TickTickTokenExpired("TickTick access token expired")
        if resp.status_code == 200:
            projects = resp.json()
            for p in projects:
                if p.get("name") == list_name:
                    logger.info(f"Found existing TickTick list: {list_name} (id={p['id']})")
                    return p["id"]
    except TickTickTokenExpired:
        raise
    except requests.RequestException as exc:
        logger.warning(f"Failed to list TickTick projects: {exc}")

    # List not found — try to create it
    if group_id is None:
        group_id = os.environ.get("TICKTICK_EARNINGS_GROUP_ID", EARNINGS_GROUP_ID)
    try:
        payload = {"name": list_name}
        if group_id:
            payload["groupId"] = group_id
        resp = requests.post(
            f"{TICKTICK_API_BASE}/project",
            headers=_headers(token),
            json=payload,
            timeout=15,
        )
        if resp.status_code == 401:
            raise TickTickTokenExpired("TickTick access token expired")
        if resp.status_code == 200:
            project = resp.json()
            project_id = project.get("id")
            logger.info(f"Created TickTick list: {list_name} (id={project_id})")
            return project_id
        else:
            logger.warning(
                f"Failed to create TickTick list '{list_name}': "
                f"HTTP {resp.status_code} — {resp.text}"
            )
    except TickTickTokenExpired:
        raise
    except requests.RequestException as exc:
        logger.warning(f"Failed to create TickTick list: {exc}")

    return None


# ---------------------------------------------------------------------------
# Task content builders
# ---------------------------------------------------------------------------


# ⛑ THE MOVE SUFFIX, AND WHY IT NEEDS A REGEX (board #297, 2026-09-08).
#
# JP: "Append the stock's one-day post-earnings move to the end of the TickTick
# entry header ... The size of the move is how JP decides which calls are worth
# reading." It already went into the task BODY ("Stock reaction: +5.2%"), which
# requires opening the task -- the point of the title is that it is visible in
# the list.
#
# The move is NOT IN THE DATABASE. It is computed live from yfinance at
# result-detection time (`main.py` passes `r.move.move_pct`), and there is no
# column for it in `events` (36 columns, none of them a move). So
# `reconcile_ticktick_tasks` -- which runs 3x a day off the DB and deliberately
# does not touch a price feed -- CANNOT reconstruct a title carrying one.
#
# That is why this is a regex and not just a formatter. The reconcile compares
# the task's title against `build_task_title(...)`; without stripping the suffix
# first, every reported task would read as title-stale and the reconcile would
# rewrite the move straight back OFF, on every run, for ever. And when the
# reconcile does have a real reason to rewrite (a date correction), it must
# CARRY THE SUFFIX ACROSS rather than drop it -- a date fix silently deleting the
# move is the same defect wearing a different hat.
_MOVE_SUFFIX_RE = re.compile(r"\s+[+-]\d+(?:\.\d+)?%$")


def strip_move_suffix(title: str) -> str:
    """The title without any trailing one-day move. Comparison happens here."""
    return _MOVE_SUFFIX_RE.sub("", title or "")


def move_suffix_of(title: str) -> str:
    """The trailing move suffix, or "" -- so a rewrite can carry it across."""
    m = _MOVE_SUFFIX_RE.search(title or "")
    return m.group(0) if m else ""


def build_task_title(
    ticker: str,
    event_date: str,
    hour: str | None,
    confirmed: bool = True,
    move_pct: float | None = None,
) -> str:
    """Build the TickTick task title. e.g. 'UNH Q1 2026 Earnings (Apr 21 BMO)'.

    JP 2026-07-24: "I don't want ANY date in TickTick until the date is
    confirmed. Estimated dates are worse than nothing." `confirmed=False`
    therefore returns a DATELESS title ('UNH Q1 2026 Earnings') — no date
    parenthetical, no timing, no marker; the absence of a date IS the signal.
    `event_date` is still required: it derives the reporting-quarter label.
    Default True keeps the mark-reported path unchanged — a reported date is
    real.
    """
    quarter = date_to_quarter(event_date)
    # Format quarter for display: "2025Q4" -> "Q4 2025"
    q_label = f"Q{quarter[-1]} {quarter[:4]}"

    # An unconfirmed row never carries a date, and never a move either: with no
    # confirmed report date there is no reported move to speak of.
    if not confirmed:
        return f"{ticker} {q_label} Earnings"

    from datetime import date as date_type
    dt = date_type.fromisoformat(event_date)
    date_str = dt.strftime("%b %d")  # e.g. "Apr 21"

    timing = ""
    if hour == "bmo":
        timing = " BMO"
    elif hour == "amc":
        timing = " AMC"

    title = f"{ticker} {q_label} Earnings ({date_str}{timing})"
    if move_pct is not None:
        # One decimal, always signed, so +0.0% and -0.0% stay distinguishable
        # from "no move recorded" -- a rounded-away move is still a measurement.
        title += f" {move_pct:+.1f}%"
    return title


def preview_url(ticker: str) -> str:
    """The task's public preview page. Mirrors preview_pages.page_url without
    importing it (that module pulls in yfinance)."""
    import re
    from config import PREVIEW_PAGES_BASE_URL
    safe = re.sub(r"[^A-Za-z0-9.\-]", "_", ticker.upper()).lstrip(".") or "_"
    return f"{PREVIEW_PAGES_BASE_URL}{safe}.html"


def preview_line(ticker: str) -> str:
    return f"Earnings preview: {preview_url(ticker)}"


def ensure_note_line(token: str, list_id: str, task_id: str, line: str) -> bool | None:
    """Append `line` to a task's note if it is not already there.

    Appends to BOTH `content` and `desc`: a CHECKLIST-kind task shows `desc`,
    and that is where JP's own typed notes live, so rebuilding it from
    `content` would erase them. Returns None when nothing needed writing.
    """
    task = _find_task_in_project(token, list_id, task_id)
    if task is None:
        logger.warning(f"  Task {task_id} not found in project {list_id}; note not updated")
        return False
    if task.get("status") == 2:
        return None
    changed = False
    for key in ("content", "desc"):
        if key == "desc" and not task.get("items"):
            continue
        cur = task.get(key) or ""
        if line not in cur:
            task[key] = (cur.rstrip() + "\n\n" + line) if cur.strip() else line
            changed = True
    if not changed:
        return None
    task["id"] = task_id
    task["projectId"] = list_id
    try:
        resp = requests.post(f"{TICKTICK_API_BASE}/task/{task_id}",
                             headers=_headers(token), json=task, timeout=15)
        if resp.status_code == 401:
            raise TickTickTokenExpired("TickTick access token expired")
        return resp.status_code == 200
    except TickTickTokenExpired:
        raise
    except requests.RequestException as exc:
        logger.warning(f"  Failed to add note line to {task_id}: {exc}")
        return False


def build_task_content(
    ticker: str,
    hour: str | None,
    eps_estimate: float | None = None,
    revenue_estimate: float | None = None,
    eps_actual: float | None = None,
    revenue_actual: float | None = None,
    company_name: str | None = None,
    tier: int = 3,
) -> str:
    """Build the TickTick task body: consensus estimates, results, and (Tier 1
    only) the model/thesis follow-ups. The review checklist proper is NOT here --
    it is the task's TickTick `items` array (SUBTASK_TITLES), so it is tickable."""
    lines = []

    if company_name:
        lines.append(f"**{company_name}** ({ticker})")
    else:
        lines.append(f"**{ticker}**")

    timing_str = TIMING_LABELS.get(hour, "Time TBD")
    lines.append(f"Timing: {timing_str}")
    lines.append("")

    # Consensus estimates
    est_parts = []
    if eps_estimate is not None:
        est_parts.append(f"EPS ${eps_estimate:.2f}")
    if revenue_estimate is not None:
        rev_b = revenue_estimate / 1_000_000_000
        est_parts.append(f"Rev ${rev_b:.2f}B")
    if est_parts:
        lines.append(f"Consensus: {' | '.join(est_parts)}")
        lines.append("")

    # JP 2026-10-15: the preview page is linked from the task note. It is in
    # the BUILT body, not only appended once, because mark_task_reported
    # rebuilds the body at report time and would otherwise drop it.
    lines.append(preview_line(ticker))
    lines.append("")

    # The review checklist itself lives in the task's TickTick `items` array
    # (SUBTASK_TITLES) so every line is actually tickable — JP 2026-07-28. Only
    # the Tier 1 follow-ups stay in the body, under their own header, because
    # they are tier-specific and the items array is uniform across companies.
    if tier == 1:
        lines.append("**Tier 1 follow-ups:**")
        lines.append("- [ ] Update model if relevant")
        lines.append("- [ ] Update thesis / investment view")
        lines.append("")

    # Results section (populated post-earnings via update)
    if eps_actual is not None or revenue_actual is not None:
        lines.append("---")
        lines.append("**Results:**")
        if eps_actual is not None and eps_estimate is not None:
            diff = eps_actual - eps_estimate
            pct = (diff / abs(eps_estimate) * 100) if eps_estimate != 0 else 0
            direction = "Beat" if diff > 0 else ("Miss" if diff < 0 else "Inline")
            lines.append(f"EPS: ${eps_actual:.2f} vs ${eps_estimate:.2f} est ({direction} {abs(pct):.1f}%)")
        if revenue_actual is not None and revenue_estimate is not None:
            act_b = revenue_actual / 1_000_000_000
            est_b = revenue_estimate / 1_000_000_000
            diff = revenue_actual - revenue_estimate
            pct = (diff / abs(revenue_estimate) * 100) if revenue_estimate != 0 else 0
            direction = "Beat" if diff > 0 else ("Miss" if diff < 0 else "Inline")
            lines.append(f"Rev: ${act_b:.2f}B vs ${est_b:.2f}B est ({direction} {abs(pct):.1f}%)")

    return "\n".join(lines)


# ---------------------------------------------------------------------------
# Read existing tasks
# ---------------------------------------------------------------------------


def list_tasks_in_project(token: str, project_id: str) -> list[dict]:
    """
    Fetch all tasks in a TickTick project/list.
    Returns list of task dicts with id, title, status, dueDate, etc.
    """
    try:
        resp = requests.get(
            f"{TICKTICK_API_BASE}/project/{project_id}/data",
            headers=_headers(token),
            timeout=30,
        )
        if resp.status_code == 401:
            raise TickTickTokenExpired("TickTick access token expired")
        if resp.status_code == 200:
            data = resp.json()
            # The /data endpoint returns {"tasks": [...], ...}
            return data.get("tasks", [])
        else:
            logger.warning(f"Failed to list tasks in project {project_id}: HTTP {resp.status_code}")
            return []
    except TickTickTokenExpired:
        raise
    except requests.RequestException as exc:
        logger.warning(f"Failed to list tasks in project {project_id}: {exc}")
        return []


def _list_tasks_strict(token: str, project_id: str) -> list[dict]:
    """Like list_tasks_in_project but RAISES TickTickError on a read failure
    instead of returning [] — so callers can tell "empty list" from "read
    failed". Used by the reconcile gather, where a swallowed failure would look
    like a deleted task and could drive a wrong-sibling adoption."""
    try:
        resp = requests.get(
            f"{TICKTICK_API_BASE}/project/{project_id}/data",
            headers=_headers(token),
            timeout=30,
        )
    except requests.RequestException as exc:
        raise TickTickError(f"read of project {project_id} failed: {exc}") from exc
    if resp.status_code == 401:
        raise TickTickTokenExpired("TickTick access token expired")
    if resp.status_code == 200:
        return resp.json().get("tasks", [])
    raise TickTickError(f"read of project {project_id} failed: HTTP {resp.status_code}")


def find_existing_task_by_ticker(tasks: list[dict], ticker: str) -> dict | None:
    """
    Search a list of TickTick tasks for one matching a ticker.
    Matches on the task title starting with the ticker symbol.
    """
    for task in tasks:
        title = task.get("title", "")
        # Task titles look like "UNH Q1 2026 Earnings (Apr 21 BMO)"
        # or "[REPORTED] UNH Q1 2026 Earnings (Apr 21 BMO)"
        if _ticker_from_task_title(title) == ticker:
            return task
    return None


def _ticker_from_task_title(title: str) -> str | None:
    """
    Extract the ticker symbol from a TickTick task title.
    Handles both plain titles ('UNH Q1 ...') and reported-prefix titles
    ('[REPORTED] UNH Q1 ...').
    """
    if not title:
        return None
    parts = title.split(" ", 2)
    if not parts:
        return None
    first = parts[0]
    if first.startswith("[") and len(parts) >= 2:
        return parts[1] or None
    return first or None


def _list_all_projects(token: str) -> list[dict]:
    """Fetch all TickTick projects once. Returns [] on failure."""
    try:
        resp = requests.get(
            f"{TICKTICK_API_BASE}/project",
            headers=_headers(token),
            timeout=15,
        )
        if resp.status_code == 401:
            raise TickTickTokenExpired("TickTick access token expired")
        if resp.status_code == 200:
            return resp.json()
        logger.warning(f"Failed to list TickTick projects: HTTP {resp.status_code}")
    except TickTickTokenExpired:
        raise
    except requests.RequestException as exc:
        logger.warning(f"Failed to list TickTick projects: {exc}")
    return []


def _gather_quarter_existing_tasks(
    token: str,
    projects: list[dict],
    quarters: set[str],
) -> dict[str, dict[str, tuple[str, str, str]]]:
    """
    Build a per-quarter ticker -> (project_id, project_name, task_id) map by
    scanning every TickTick list whose name starts with '<RQ> Earnings'.

    Used by sync_ticktick_tasks to avoid creating a duplicate task when the
    same ticker already has one in a sibling list (e.g. tier promoted from
    HC Svcs to Core Watchlist mid-quarter).
    """
    result: dict[str, dict[str, tuple[str, str, str]]] = {q: {} for q in quarters}
    for p in projects:
        name = p.get("name", "")
        for q in quarters:
            if name.startswith(f"{q} Earnings"):
                pid = p["id"]
                tasks = list_tasks_in_project(token, pid)
                # A COMPLETED task must not block creation of a new one, and
                # must not be adopted as the pointer. This dedup exists to stop
                # a DUPLICATE live task, not to stop a live task existing at
                # all. It matters because closing an event completes its task:
                # after a reopen (a transient coverage dropout, then the ticker
                # returns) the creation path would find that completed task,
                # skip the create, and backfill the pointer straight back to
                # it -- leaving the reopened event with no live task and no way
                # to get one. That defeats the pointer-clearing on reopen.
                # A completed task with no live sibling is simply not recorded.
                for t in tasks:
                    if t.get("status", 0) == 2:
                        continue
                    ticker = _ticker_from_task_title(t.get("title", ""))
                    if ticker and ticker not in result[q]:
                        result[q][ticker] = (pid, name, t["id"])
                break
    return result


def _gather_quarter_tasks_full(
    token: str,
    projects: list[dict],
    quarters: set[str],
) -> tuple[dict[str, dict[str, list[tuple[str, str, dict]]]], set[str]]:
    """
    Like `_gather_quarter_existing_tasks` but keeps the FULL task object (not
    just its id) and ALL candidates per ticker, so the caller can (a) inspect
    the live title / status / date and (b) honor an existing DB pointer instead
    of arbitrarily picking one when a ticker has tasks in two sibling lists of
    the same quarter (a mid-quarter tier promotion leaves a task in the old
    list). Caller does candidate selection — see reconcile_ticktick_tasks.

    Returns `(result, degraded)` where:
      result = { quarter: { ticker: [(project_id, project_name, task_dict), ...] } }
      degraded = set of quarters where a list read FAILED. A failed read looks
        like an empty list, so those quarters' candidate sets may be incomplete —
        the caller must not adopt a NULL-pointer task there (it could pick a
        stale sibling in a still-readable list while the real task's list failed).
    """
    result: dict[str, dict[str, list[tuple[str, str, dict]]]] = {q: {} for q in quarters}
    degraded: set[str] = set()
    for p in projects:
        name = p.get("name", "")
        for q in quarters:
            if name.startswith(f"{q} Earnings"):
                pid = p["id"]
                try:
                    tasks = _list_tasks_strict(token, pid)
                except TickTickTokenExpired:
                    raise
                except TickTickError as exc:
                    logger.warning(
                        f"  TickTick: read of '{name}' failed ({exc}); "
                        f"quarter {q} marked degraded (no NULL-pointer adoption)"
                    )
                    degraded.add(q)
                    break
                for t in tasks:
                    ticker = _ticker_from_task_title(t.get("title", ""))
                    if not ticker:
                        continue
                    result[q].setdefault(ticker, []).append((pid, name, t))
                break
    return result, degraded


def _task_date_stale(task: dict, event_date: str) -> bool:
    """True if the task's startDate OR dueDate (date part) differs from
    event_date. Both matter: TickTick snaps dueDate back to startDate, so a
    task whose dueDate looks right but startDate is stale will silently revert.

    An UNDATED task (neither field set) is also stale: this is only called for
    confirmed rows, and the confirmation transition must SET the date on a task
    that was deliberately kept undated while unconfirmed (JP 2026-07-24 rule)."""
    vals = [(task.get(field) or "")[:10] for field in ("startDate", "dueDate")]
    present = [v for v in vals if v]
    if not present:
        return True  # undated task, confirmed row -> date needs to be set
    return any(v != event_date for v in present)


def get_all_earnings_lists(token: str) -> list[dict]:
    """Find all TickTick lists that look like earnings lists."""
    try:
        resp = requests.get(
            f"{TICKTICK_API_BASE}/project",
            headers=_headers(token),
            timeout=15,
        )
        if resp.status_code == 401:
            raise TickTickTokenExpired("TickTick access token expired")
        if resp.status_code == 200:
            projects = resp.json()
            return [p for p in projects if "arning" in p.get("name", "")]
        return []
    except TickTickTokenExpired:
        raise
    except requests.RequestException as exc:
        logger.warning(f"Failed to list TickTick projects: {exc}")
        return []


def show_ticktick_status(token: str):
    """
    Show the status of all earnings-related TickTick lists and tasks.
    Prints a summary of completed vs. pending review tasks.
    """
    earnings_lists = get_all_earnings_lists(token)
    if not earnings_lists:
        logger.info("No earnings lists found in TickTick")
        return

    for project in sorted(earnings_lists, key=lambda p: p.get("name", "")):
        name = project["name"]
        project_id = project["id"]
        tasks = list_tasks_in_project(token, project_id)

        completed = [t for t in tasks if t.get("status", 0) == 2]
        pending = [t for t in tasks if t.get("status", 0) != 2]

        print(f"\n{name} ({len(tasks)} tasks: {len(completed)} done, {len(pending)} pending)")
        print("-" * 60)

        if pending:
            # Sort by due date
            pending.sort(key=lambda t: t.get("dueDate", ""))
            for t in pending:
                title = t.get("title", "Unknown")
                due = t.get("dueDate", "")[:10] if t.get("dueDate") else "no date"
                print(f"  [ ] {title} (due {due})")

        if completed:
            completed.sort(key=lambda t: t.get("dueDate", ""))
            for t in completed[:5]:  # Show last 5 completed
                title = t.get("title", "Unknown")
                print(f"  [x] {title}")
            if len(completed) > 5:
                print(f"  ... and {len(completed) - 5} more completed")


# ---------------------------------------------------------------------------
# Task creation
# ---------------------------------------------------------------------------


def create_task(
    token: str,
    list_id: str,
    title: str,
    content: str,
    due_date: str | None,
    tags: list[str] | None = None,
) -> str | None:
    """
    Create a task in TickTick. Returns the task ID on success, None on failure.

    Args:
        due_date: YYYY-MM-DD format earnings date, or None to create the task
              UNDATED (JP 2026-07-24: no date in TickTick until the date is
              company-confirmed/locked — probe-verified that omitting the date
              fields on create yields an undated task).
        tags: optional workspace tags to attach (e.g. the coverage sector,
              "Healthcare Services" / "MedTech", the Position, "Reported").
              **The API LOWERCASES these** — probe-verified 2026-08-12 — so
              never compare a stored tag case-sensitively. See `_merge_tags`.
    """
    payload = {
        "title": title,
        "content": content,
        # JP's review checklist (SUBTASK_TITLES) — the same items for every
        # company. Items make the task CHECKLIST-kind, whose visible note is
        # `desc`, so mirror the body there and it renders either way.
        "items": [{"title": t, "status": 0} for t in SUBTASK_TITLES],
        "desc": content,
        "projectId": list_id,
    }
    if due_date:
        # TickTick expects ISO 8601 with timezone. Set startDate == dueDate so
        # a later date correction (which must move BOTH) has a start to move.
        due_datetime = f"{due_date}T09:00:00.000+0000"
        payload["startDate"] = due_datetime
        payload["dueDate"] = due_datetime
    if tags:
        payload["tags"] = tags

    try:
        resp = requests.post(
            f"{TICKTICK_API_BASE}/task",
            headers=_headers(token),
            json=payload,
            timeout=15,
        )
        if resp.status_code == 401:
            raise TickTickTokenExpired("TickTick access token expired")
        if resp.status_code == 200:
            task_data = resp.json()
            task_id = task_data.get("id", "")
            logger.info(f"  Created TickTick task: {title}")
            return task_id
        else:
            logger.warning(f"  Failed to create TickTick task '{title}': HTTP {resp.status_code} — {resp.text}")
            return None
    except TickTickTokenExpired:
        raise
    except requests.RequestException as exc:
        logger.warning(f"  Failed to create TickTick task '{title}': {exc}")
        return None


def move_task(token: str, task_id: str, from_list_id: str, to_list_id: str) -> bool:
    """Move a task to another list, keeping its id, title, dates, tags, checklist
    and ticks. Verified live 2026-10-21 (ISRG, then six more) via
    `POST /open/v1/task/move` — the endpoint the CLAUDE.md note "projectId
    updates are stripped" predates. Updating `projectId` in a task POST is still
    silently ignored; this endpoint is the only Open API move.
    """
    try:
        resp = requests.post(
            f"{TICKTICK_API_BASE}/task/move",
            headers=_headers(token),
            json=[{"fromProjectId": from_list_id, "toProjectId": to_list_id,
                   "taskId": task_id}],
            timeout=30,
        )
    except requests.RequestException as exc:
        logger.warning(f"  TickTick move failed for task {task_id}: {exc}")
        return False
    if resp.status_code == 401:
        raise TickTickTokenExpired("TickTick access token expired")
    if resp.status_code != 200:
        logger.warning(f"  TickTick move of {task_id} -> HTTP {resp.status_code}: {resp.text}")
        return False
    try:
        return any(r.get("id") == task_id for r in resp.json())
    except (ValueError, AttributeError, TypeError):
        return False


def complete_task(token: str, task_id: str, ticker: str, event_date: str,
                  tier: int, list_id: str | None = None,
                  position: str | None = None) -> bool:
    """Tick a task off. TickTick has a dedicated /complete endpoint.

    Used when an event reaches a terminal state that is NOT reporting -- the
    company was acquired or delisted, so the task will never be actioned.
    **Complete, never delete**: the tick is the durable record that this was
    resolved, and a deleted task would simply be recreated by a later sync as
    though nothing had happened. Same rule `ir_ticktick.--reconcile` follows.
    """
    if list_id is None:
        list_name = _quarter_list_name(event_date, tier, position=position)
        try:
            list_id = find_or_create_list(token, list_name)
        except TickTickTokenExpired:
            raise
        if not list_id:
            logger.warning(
                f"  Could not resolve TickTick list '{list_name}' — "
                f"{ticker} task {task_id} not completed")
            return False
    try:
        resp = requests.post(
            f"https://api.ticktick.com/open/v1/project/{list_id}/task/{task_id}/complete",
            headers=_headers(token), timeout=30,
        )
    except requests.RequestException as e:
        logger.warning(f"  TickTick complete failed for {ticker}: {e}")
        return False
    if resp.status_code == 401:
        raise TickTickTokenExpired("TickTick access token expired")
    return resp.status_code in (200, 204)


def _find_task_in_project(token: str, project_id: str, task_id: str) -> dict | None:
    """
    Fetch one task by scanning its project's `/data` payload.

    The Open API's documented single-task GET (`/task/{projectId}/{taskId}`)
    returns HTTP 404 for every task in practice — verified 2026-07-22 across
    8/8 tasks in two lists using ids taken straight from `/project/{id}/data`
    (so both ids were provably correct). `/project/{id}/data` is the only
    reliable read, so every task read routes through it.
    """
    for t in list_tasks_in_project(token, project_id):
        if t.get("id") == task_id:
            return t
    return None


def _due_iso(event_date: str) -> str:
    """Format a YYYY-MM-DD date as the TickTick ISO timestamp used on create."""
    return f"{event_date}T09:00:00.000+0000"


# JP's earnings review checklist, carried as TickTick checklist sub-items (the
# Open API `items` array — verified live 2026-07-24: items round-trip on create,
# a TEXT task upgrades to CHECKLIST via the full-object POST with `content`
# preserved, and appending items leaves existing items' ticked status alone).
#
# ONE checklist, the SAME for every company (JP 2026-07-28): "Why does review
# checklist not include all 6 items? Lets have it include all of those things.
# Read transcript is the same thing as 'earnings call' so get rid of 'earnings
# call'. Move Press release up and also 10-Q. into the review checklist for all
# companies." Until then the card carried two half-checklists — three real
# sub-items (Earnings call / Press release / 10-Q) plus three more that were
# only markdown text inside the body, so they weren't tickable. JP's "6 items"
# is the six checkboxes visible on that card; the Earnings-call dedup he asks
# for in the same breath collapses them to these five.
#
# Order is JP's: Press release first, 10-Q next ("Move Press release up and
# also 10-Q"), then the rest. It is also exactly what an existing task
# converges to under the retire-then-append merge below, so no task needs its
# items resequenced.
SUBTASK_TITLES = (
    "Press release",
    "10-Q",
    "Read transcript",
    "Review company documents / IR materials",
    "Read sell-side take",
)

# Sub-items to drop on sight. "Earnings call" is the same artifact as "Read
# transcript" (JP 2026-07-28). Retiring is the one exception to append-only,
# so a ticked one hands its tick to its replacement rather than losing it.
RETIRED_SUBTASK_TITLES: dict[str, str | None] = {
    "earnings call": "Read transcript",
}


def _merge_subtasks(existing: list[dict] | None) -> list[dict] | None:
    """
    Reconcile a task's checklist items to SUBTASK_TITLES. Returns the new items
    list, or None when the task is already correct (no write).

    Surviving item dicts pass through UNTOUCHED — ids and ticked statuses are
    preserved — and missing titles are appended. The one mutation is
    RETIRED_SUBTASK_TITLES: a retired item is dropped, and if it was ticked its
    status is carried onto its replacement so no completed work disappears.
    Matching is case-insensitive throughout.
    """
    existing = list(existing or [])
    changed = False

    kept: list[dict] = []
    inherited_ticks: set[str] = set()
    for item in existing:
        title = (item.get("title") or "").strip().lower()
        if title in RETIRED_SUBTASK_TITLES:
            successor = RETIRED_SUBTASK_TITLES[title]
            if successor and item.get("status"):
                inherited_ticks.add(successor.lower())
            changed = True
            continue
        kept.append(item)

    have = {(i.get("title") or "").strip().lower() for i in kept}
    merged = list(kept)
    for title in SUBTASK_TITLES:
        if title.lower() not in have:
            merged.append({
                "title": title,
                "status": 1 if title.lower() in inherited_ticks else 0,
            })
            changed = True

    # A successor that already existed unticked inherits the retired tick.
    for item in merged:
        title = (item.get("title") or "").strip().lower()
        if title in inherited_ticks and not item.get("status"):
            item["status"] = 1
            changed = True

    return merged if changed else None


# Coverage sectors we surface as TickTick tags (JP's request). Other sectors are
# left untagged rather than guessed.
#
# Biopharma added 2026-08-06 at JP's request ("add a tag for biopharma ... just
# like you do for MedTech and healthcare services"). Note the tag alone was NOT
# enough: TickTick only syncs `tier <= 2`, and biopharma was Tier 3 for every
# name outside a position list, so no biopharma task existed to carry a tag.
# The companion change is `TIER_2_CORE_ONLY_SECTORS` in config.py, which admits
# biopharma to Tier 2 **only when Core=Y** — sector alone would have enrolled all
# 687 biopharma rows against MedTech's 139.
_SECTOR_TAGS = {"Healthcare Services", "MedTech", "Biopharma"}


def sector_tag(sector: str | None) -> str | None:
    """Return the TickTick tag for a coverage sector, or None if not tagged."""
    return sector if sector in _SECTOR_TAGS else None


# JP 2026-10-21: "Add a REIT tag". Keyed on the SUBSECTOR, the same field that
# admits healthcare REITs to Tier 2 (config.TIER_2_SUBSECTORS): CM files them
# under sector `Real Estate`, which carries no sector tag, so without this a
# REIT task had nothing to sort on. (TickTick stores it lowercased: `reit`.)
REIT_TAG = "REIT"
_REIT_SUBSECTORS = {"Healthcare Real Estate"}


def subsector_tag(subsector: str | None) -> str | None:
    """Return the TickTick tag for a coverage subsector, or None if not tagged."""
    return REIT_TAG if subsector in _REIT_SUBSECTORS else None


# Position tags (JP 2026-08-12: "lets tag entries as portfolio or researching
# so I can sort by that"). All five Position values get one, not just the two he
# named: `Ready to Buy` / `Ready to Short` names sit in the SAME Core Watchlist
# list as Portfolio and Researching, so tagging only two would leave holes in
# the exact sort he asked for — an untagged row in a tag-sorted list reads as a
# missing answer rather than a different one.
_POSITION_TAGS = {
    "Portfolio", "Researching", "Ready to Buy", "Ready to Short",
    "Following for Interest",
}

# JP 2026-08-12: "Instead of having [Reported] at the front as a text lets just
# add it as a tag that the stock has reported." The title now carries only the
# company + quarter + date, and reported-ness is a filterable/sortable facet
# rather than a string that has to be parsed back off the front of the title.
REPORTED_TAG = "Reported"

# The legacy marker. `_ticker_from_task_title` still strips it, and
# `task_is_reported` still honours it, because every task minted before
# 2026-08-12 carries it and they migrate lazily as the reconcile reaches them.
_LEGACY_REPORTED_PREFIX = "[REPORTED]"


def position_tag(position: str | None) -> str | None:
    """Return the TickTick tag for a coverage Position, or None if untracked."""
    return position if position in _POSITION_TAGS else None


def task_is_reported(task: dict) -> bool:
    """Has this task already been marked reported?

    Reads the tag first and falls back to the legacy `[REPORTED] ` title
    prefix. The fallback is what makes the migration lazy and idempotent: a
    pre-2026-08-12 task answers True here, so the reconcile routes it down the
    cheap title-repair branch (which strips the prefix and adds the tag in one
    write) instead of the mark-reported branch, which would rewrite the body
    and re-count the task as newly reported on every pass until it converged.
    """
    if any((t or "").lower() == REPORTED_TAG.lower() for t in (task.get("tags") or [])):
        return True
    return _LEGACY_REPORTED_PREFIX in (task.get("title") or "")


def _merge_tags(existing: list[str] | None, *adds: str | None) -> list[str] | None:
    """Add each of `adds` to `existing` if not already present.

    Returns the merged list, or None when nothing needs adding — callers use
    that None as the "no write required" signal.

    **Comparison is case-insensitive because TickTick LOWERCASES tags.**
    Probe-verified 2026-08-12: POSTing `tags: ["MixedCase", "Portfolio"]` reads
    back as `["portfolio", "mixedcase"]`. (The earlier note in this file's
    history claiming tags are "case-preserved" was wrong.) A case-sensitive
    check would therefore find `Portfolio` "missing" from `['portfolio']` on
    every single reconcile pass and rewrite every managed task forever.
    """
    existing = existing or []
    have = {(t or "").lower() for t in existing}
    new: list[str] = []
    for a in adds:
        # `have` accumulates, so a tag repeated WITHIN `adds` is added once.
        # Not hypothetical: `mark_task_reported` appends REPORTED_TAG to a list
        # the reconcile had already put it in, and without this the task ends
        # up tagged `['Reported', 'Healthcare Services', 'Reported']`.
        if a and a.lower() not in have:
            new.append(a)
            have.add(a.lower())
    if not new:
        return None
    return existing + new


def _tags_after(existing: list[str] | None, ensure: list[str] | None,
                facet_tags: tuple[str, str] | None) -> list[str] | None:
    """The tag list a task should carry, or None when it is already right.

    Two different operations, in this order:
      1. `facet_tags` — the (classification, review-type) pair from
         `classification_tags`. A MANAGED facet: a stale tag of either kind is
         removed and the right one added, so exactly one of each is present.
         `None` means unknown and touches nothing.
      2. `ensure` — sector / Position / `Reported`. Added if missing, never
         removed.
    Everything else on the task (JP's own tags) passes through untouched. Used
    for BOTH the reconcile's change detection and the write itself, so the two
    cannot disagree about whether a task is converged.
    """
    step = classification_tags.converge(existing, facet_tags)
    merged = _merge_tags(step if step is not None else existing, *(ensure or []))
    return merged if merged is not None else step


def update_task_content(
    token: str,
    list_id: str,
    task_id: str,
    new_content: str | None = None,
    new_title: str | None = None,
    new_date: str | None = None,
    new_tags: list[str] | None = None,
    allow_completed: bool = False,
    ensure_subtasks: bool = False,
    clear_date: bool = False,
    ensure_tags: list[str] | None = None,
    facet_tags: tuple[str, str] | None = None,
) -> bool:
    """
    Update a task's title / content / date in place. Returns success.

    `facet_tags` is the (classification tag, review-type tag) pair for a task
    whose classification is KNOWN; it replaces any other tag of those two kinds.
    Leave it None for unknown — the task's existing pair is then untouched.

    Reads the task via the project `/data` endpoint (the single-task GET is
    dead — see `_find_task_in_project`), mutates ONLY the provided fields, and
    POSTs the full object back.

    `new_date` (YYYY-MM-DD) sets BOTH `startDate` AND `dueDate`. TickTick snaps
    `dueDate` back to `startDate` server-side, so writing `dueDate` alone
    silently reverts within ~a minute (verified 2026-07-22 on the UNH task:
    title moved but the date bounced back to the stale `startDate`). Both must
    move together.

    Pass `new_content=None` (the default) to leave the body untouched — this is
    what preserves the user's checklist ticks and notes during a pre-report
    date correction. Only `mark_task_reported` rewrites the body (at report
    time, when the checklist is spent).

    A COMPLETED task (status==2) is left untouched unless `allow_completed=True`:
    reopening/rewriting a task the user ticked off is the worst clobber, and this
    is the single write chokepoint, so the invariant is enforced here for every
    caller (reconcile AND the notify_results/--check-results path). Returns True
    (a no-op success) so callers don't treat the intentional skip as a failure.
    """
    task = _find_task_in_project(token, list_id, task_id)
    if task is None:
        logger.warning(f"  Task {task_id} not found in project {list_id}; cannot update")
        return False

    if task.get("status") == 2 and not allow_completed:
        logger.info(f"  Task {task_id} is completed — leaving it untouched")
        return True

    if new_content is not None:
        task["content"] = new_content
    if new_title is not None:
        task["title"] = new_title
    if new_date is not None:
        iso = _due_iso(new_date)
        task["startDate"] = iso
        task["dueDate"] = iso
    elif clear_date:
        # Remove the task's dates (JP 2026-07-24: unconfirmed = undated).
        # Probe-verified: OMITTING the fields does NOT clear them (per-field
        # partial-update semantics) — explicit nulls DO, and leave content /
        # items / tags untouched.
        task["startDate"] = None
        task["dueDate"] = None
    if new_tags is not None:
        task["tags"] = new_tags
    if ensure_tags or facet_tags:
        # Merge against the JUST-READ task rather than a list the caller
        # computed from an earlier read. `new_tags` replaces wholesale, which
        # silently drops any tag the user added in the interim — and the
        # reconcile's read-then-write gap is wide enough to matter now that
        # three tags (sector, position, reported) converge on the same task.
        merged = _tags_after(task.get("tags"), ensure_tags, facet_tags)
        if merged is not None:
            task["tags"] = merged
    if ensure_subtasks:
        # Reconcile the review checklist to SUBTASK_TITLES: append what is
        # missing, retire "Earnings call" (carrying its tick to "Read
        # transcript"). Surviving items pass through with ids/status intact.
        merged = _merge_subtasks(task.get("items"))
        if merged is not None:
            task["items"] = merged
    # A task with checklist items is CHECKLIST-kind, whose visible note in the
    # TickTick UI is `desc`, not `content`. Keep desc mirrored so the body
    # (consensus / actuals) stays visible: a fresh content rewrite wins;
    # otherwise backfill an empty desc from the existing content.
    if task.get("items"):
        if new_content is not None:
            task["desc"] = new_content
        elif not task.get("desc") and task.get("content"):
            task["desc"] = task["content"]
    # POST /task/{taskId} requires the id + projectId in the body.
    task["id"] = task_id
    task["projectId"] = list_id

    try:
        resp = requests.post(
            f"{TICKTICK_API_BASE}/task/{task_id}",
            headers=_headers(token),
            json=task,
            timeout=15,
        )
        if resp.status_code == 401:
            raise TickTickTokenExpired("TickTick access token expired")
        if resp.status_code == 200:
            logger.info(f"  Updated TickTick task {task_id}")
            return True
        else:
            logger.warning(
                f"  Failed to update task {task_id}: HTTP {resp.status_code} — {resp.text}"
            )
            return False
    except TickTickTokenExpired:
        raise
    except requests.RequestException as exc:
        logger.warning(f"  Failed to update task {task_id}: {exc}")
        return False


def mark_task_reported(
    token: str,
    task_id: str,
    *,
    ticker: str,
    event_date: str,
    hour: str | None,
    tier: int,
    company_name: str | None,
    eps_estimate: float | None,
    eps_actual: float | None,
    revenue_estimate: float | None,
    revenue_actual: float | None,
    move_pct: float | None = None,
    position: str = "",
    move_label: str | None = None,
    list_id: str | None = None,
    tags: list[str] | None = None,
    facet_tags: tuple[str, str] | None = None,
) -> bool:
    """
    Mark a TickTick task as reported: attach the `Reported` TAG, embed actuals
    (beat/miss) in the content, and correct the due date to the actual report
    `event_date` (projected dates are routinely wrong — this is the same write
    that fixes the stale date).

    **The title no longer carries a `[REPORTED] ` prefix** (JP 2026-08-12).
    Reported-ness is a tag, so it sorts and filters natively instead of being a
    string every reader has to parse back off the front of the title — which is
    what `_ticker_from_task_title` existed to undo. Legacy tasks keep the
    prefix until the reconcile reaches them; `task_is_reported` reads both.

    `tags` are ENSURED (merged), never assigned — `main.py`'s `notify_results`
    call passes none at all, so assigning would strip the sector and position
    tags off every task it touched.

    `list_id` is the project the task actually lives in. When known (the caller
    located the task by scanning the quarter's lists), pass it so we fetch the
    RIGHT list. When None (legacy callers) we reconstruct the list name from
    (event_date, tier) — but that reconstruction can miss a sibling/legacy list
    and, worse, `find_or_create_list` would then CREATE a spurious empty list,
    so prefer passing `list_id`.
    """
    if list_id is None:
        list_name = _quarter_list_name(event_date, tier, position=position)
        try:
            list_id = find_or_create_list(token, list_name)
        except TickTickTokenExpired:
            raise
        if not list_id:
            logger.warning(f"  Could not resolve TickTick list '{list_name}' — task {task_id} not updated")
            return False

    new_title = build_task_title(ticker, event_date, hour, move_pct=move_pct)
    new_content = build_task_content(
        ticker=ticker,
        hour=hour,
        eps_estimate=eps_estimate,
        revenue_estimate=revenue_estimate,
        eps_actual=eps_actual,
        revenue_actual=revenue_actual,
        company_name=company_name,
        tier=tier,
    )
    if move_pct is not None:
        sign = "+" if move_pct >= 0 else ""
        suffix = f"\nStock reaction: {sign}{move_pct:.1f}%"
        if move_label:
            suffix += f" ({move_label})"
        new_content += suffix

    return update_task_content(
        token, list_id, task_id, new_content, new_title=new_title,
        new_date=event_date, ensure_subtasks=True,
        # Caller's tags lead so sector/Position keep their natural order;
        # REPORTED_TAG trails and is deduped if the caller already included it.
        ensure_tags=[*(tags or []), REPORTED_TAG],
        # None from every caller but the reconcile, so the results path never
        # touches the classification / review pair.
        facet_tags=facet_tags,
    )


# ---------------------------------------------------------------------------
# Orchestrator — called from main.py after calendar sync
# ---------------------------------------------------------------------------


def sync_ticktick_tasks(
    conn,
    events: list[dict],
    dry_run: bool = False,
    classification: "classification_tags.Classification | None" = None,
) -> dict:
    """
    Create TickTick tasks for Tier 1+2 earnings events that don't already
    have a task. Returns stats dict.

    Args:
        conn: SQLite connection
        events: list of event dicts from the current run (with ticker, event_date,
                hour, eps_estimate, rev_estimate, tier, company_name, etc.)
        dry_run: if True, log what would be created but don't call API
    """
    config = get_ticktick_config()
    if not config:
        logger.info("TickTick not configured — skipping task creation")
        return {"created": 0, "skipped": 0, "errors": 0}

    token = config["token"]
    stats = {"created": 0, "skipped": 0, "errors": 0}

    # Group events by reporting quarter + tier (separate lists per tier)
    events_by_list: dict[str, list[dict]] = {}
    quarters_needed: set[str] = set()
    for event in events:
        tier = event.get("tier", 3)
        if tier > 2:
            continue  # Skip Tier 3
        if event.get("ticktick_task_id"):
            stats["skipped"] += 1
            continue  # Already has a task

        position = event.get("position", "") or ""
        list_name = _quarter_list_name(event["event_date"], tier, position=position)
        events_by_list.setdefault(list_name, []).append(event)
        quarters_needed.add(_reporting_quarter(event["event_date"]))

    if not events_by_list:
        logger.info("TickTick: No new tasks needed")
        return stats

    logger.info(f"TickTick: {sum(len(v) for v in events_by_list.values())} tasks to create across {len(events_by_list)} list(s)")

    # Cross-list dedup: scan ALL of each quarter's lists once, so a ticker
    # already tracked in any sibling list (Core Watchlist / HC Svcs / legacy
    # Portfolio / legacy Researching) blocks a duplicate write.
    quarter_ticker_map: dict[str, dict[str, tuple[str, str, str]]] = {q: {} for q in quarters_needed}
    projects: list[dict] = []
    if not dry_run:
        try:
            projects = _list_all_projects(token)
            quarter_ticker_map = _gather_quarter_existing_tasks(token, projects, quarters_needed)
            sibling_count = sum(
                1 for p in projects
                for q in quarters_needed
                if p.get("name", "").startswith(f"{q} Earnings")
            )
            total_existing = sum(len(m) for m in quarter_ticker_map.values())
            logger.info(
                f"  Quarter-wide dedup: {total_existing} existing task(s) found "
                f"across {sibling_count} sibling list(s)"
            )
        except TickTickTokenExpired:
            logger.error(
                "TickTick access token expired. Re-run the OAuth flow at "
                "developer.ticktick.com and update TICKTICK_ACCESS_TOKEN."
            )
            stats["errors"] = sum(len(v) for v in events_by_list.values())
            return stats

    # Process each quarterly list
    list_id_cache: dict[str, str] = {p.get("name", ""): p["id"] for p in projects}

    # If a default list ID is configured, use it as fallback
    default_list_id = config.get("list_id")

    for list_name, list_events in events_by_list.items():
        # Resolve list ID
        list_id = list_id_cache.get(list_name)

        if not list_id and not dry_run:
            try:
                list_id = find_or_create_list(token, list_name)
            except TickTickTokenExpired:
                logger.error(
                    "TickTick access token expired. Re-run the OAuth flow at "
                    "developer.ticktick.com and update TICKTICK_ACCESS_TOKEN."
                )
                stats["errors"] = len(list_events)
                return stats

            if list_id:
                list_id_cache[list_name] = list_id
            elif default_list_id:
                logger.warning(f"Could not find/create list '{list_name}', using default list")
                list_id = default_list_id
            else:
                logger.error(
                    f"Could not find/create TickTick list '{list_name}' and no "
                    f"TICKTICK_LIST_EARNINGS fallback configured. "
                    f"Please create the list manually in TickTick and set "
                    f"TICKTICK_LIST_EARNINGS in .env."
                )
                stats["errors"] += len(list_events)
                continue

        if dry_run:
            list_id = "dry-run"

        # Load existing tasks from TickTick to avoid duplicates
        # (handles case where DB lost its ticktick_task_id but task exists)
        existing_tasks = []
        if not dry_run and list_id:
            try:
                existing_tasks = list_tasks_in_project(token, list_id)
                if existing_tasks:
                    logger.info(f"  Found {len(existing_tasks)} existing tasks in '{list_name}'")
            except TickTickTokenExpired:
                raise

        # Create tasks for each event in this list
        for event in list_events:
            ticker = event["ticker"]
            event_date = event["event_date"]
            hour = event.get("event_hour") or event.get("hour")
            # Confirmed = company-announced (date_confirmed / a bmo-amc-dmh hour)
            # or operator-locked. Anything else is a cadence projection: the
            # task is created UNDATED with a dateless title (JP 2026-07-24 —
            # no date in TickTick until confirmed).
            confirmed = bool(
                event.get("date_confirmed") or event.get("date_locked")
            ) or (hour or "").lower() in ("bmo", "amc", "dmh")
            title = build_task_title(ticker, event_date, hour, confirmed=confirmed)
            content = build_task_content(
                ticker=ticker,
                hour=hour,
                eps_estimate=event.get("eps_estimate"),
                revenue_estimate=event.get("rev_estimate"),
                company_name=event.get("company_name"),
                tier=event.get("tier", 3),
            )

            if dry_run:
                logger.info(f"  [dry-run] Would create TickTick task: {title}")
                stats["created"] += 1
                continue

            # Cross-list dedup: did this ticker already get a task in any
            # sibling list for this quarter? (e.g. legacy Portfolio task or a
            # tier-promoted HC Svcs task)
            quarter = _reporting_quarter(event_date)
            cross_existing = quarter_ticker_map.get(quarter, {}).get(ticker)
            if cross_existing:
                src_pid, src_name, src_tid = cross_existing
                logger.info(f"  Task for {ticker} already exists in '{src_name}', backfilling DB")
                conn.execute(
                    "UPDATE events SET ticktick_task_id = ?, updated_at = datetime('now') "
                    "WHERE ticker = ? AND event_date = ?",
                    (src_tid, ticker, event_date),
                )
                conn.commit()
                stats["skipped"] += 1
                continue

            # Check if task already exists in this specific list
            # (covers cases where the cross-list scan didn't run, e.g. dry_run path)
            existing = find_existing_task_by_ticker(existing_tasks, ticker)
            if existing:
                logger.info(f"  Task already exists in TickTick for {ticker}, backfilling DB")
                conn.execute(
                    "UPDATE events SET ticktick_task_id = ?, updated_at = datetime('now') "
                    "WHERE ticker = ? AND event_date = ?",
                    (existing["id"], ticker, event_date),
                )
                conn.commit()
                stats["skipped"] += 1
                continue

            # Sector + Position from birth, so a task is sortable the moment it
            # exists rather than only after the next reconcile touches it.
            # `Reported` is deliberately NOT set here: the creation query is
            # forward-dated, so a task minted by this path has not reported yet.
            tags = [t for t in (sector_tag(event.get("sector")),
                                subsector_tag(event.get("subsector")),
                                position_tag(event.get("position"))) if t]
            # Classification + review type from birth too (board #800), under
            # the same two gates as the reconcile: a usable export AND the
            # switch. Unknown adds nothing; the reconcile sets the pair later.
            if classification is not None and classification_tags.writes_enabled():
                facets = classification.facets(ticker)
                if facets:
                    tags = _tags_after(tags, None, facets) or tags
            try:
                task_id = create_task(
                    token, list_id, title, content,
                    event_date if confirmed else None,
                    tags=tags or None,
                )
            except TickTickTokenExpired:
                logger.error(
                    "TickTick access token expired. Re-run the OAuth flow at "
                    "developer.ticktick.com and update TICKTICK_ACCESS_TOKEN."
                )
                stats["errors"] += 1
                return stats

            if task_id:
                # Store task ID in the events table
                conn.execute(
                    "UPDATE events SET ticktick_task_id = ?, updated_at = datetime('now') "
                    "WHERE ticker = ? AND event_date = ?",
                    (task_id, ticker, event_date),
                )
                conn.commit()
                # Register in cross-list map so dedup catches same-quarter twins
                quarter_ticker_map.setdefault(quarter, {})[ticker] = (list_id, list_name, task_id)
                stats["created"] += 1
            else:
                stats["errors"] += 1

    logger.info(
        f"TickTick sync: {stats['created']} created, "
        f"{stats['skipped']} already had tasks, {stats['errors']} errors"
    )
    return stats


# ---------------------------------------------------------------------------
# Reconcile — make TickTick a projection of DB truth (self-healing)
# ---------------------------------------------------------------------------


def reconcile_ticktick_tasks(
    conn,
    today,
    *,
    sector_by_ticker: dict | None = None,
    position_by_ticker: dict | None = None,
    subsector_by_ticker: dict | None = None,
    lookback_days: int = 14,
    lookahead_days: int = 45,
    max_db_staleness_days: int = 4,
    dry_run: bool = False,
    classification: "classification_tags.Classification | None" = None,
    apply_class_tags: bool | None = None,
) -> dict:
    """
    Idempotent desired-state pass over Tier 1/2 TickTick tasks.

    `classification` (board #800) is Coverage Manager's earnings-classification
    export as loaded by `classification_tags.load()`. When it is usable AND
    `apply_class_tags` is on (default: the `EARNINGS_CLASS_TAGS=1` switch), each
    task carries exactly one classification tag and one review-type tag, and a
    changed classification replaces the old pair. A ticker the export cannot
    classify keeps whatever pair it has. With the switch off the pass still
    counts what it would change (`class_tags_held`) and writes none of it.

    `sync_ticktick_tasks` only CREATES tasks (and only for `event_date >= today`)
    and never edits an existing one. So two things drift and never self-correct:
      1. A task's due date/title, when the projected earnings date was wrong
         (Finnhub cadence projections routinely miss by a week+). The pointer to
         the task also gets destroyed when `upsert_event` collapses the
         projected-date row into the actual-date row, so the one-shot
         reported-marking in `notify_results` can't find the task and skips it
         silently — leaving the task open, unmarked, at the stale date forever.
      2. Any Tier 1/2 name that reported while its task pointer was lost.

    This pass fixes both by treating the DB as truth and the TickTick tasks as a
    projection to be reconciled each run. It is keyed on (ticker, reporting
    quarter): task IDENTITY comes from scanning the quarter's lists live (only
    two lists per quarter, so ~2-4 API calls amortized across the whole run),
    and the DB `ticktick_task_id` is treated as a cache that gets backfilled.

    For each Tier 1/2 event in [today-lookback, today+lookahead]:
      - locate the task by scanning the quarter's lists; backfill the DB pointer;
      - NEVER touch a completed task (`status == 2`) — reopening/rewriting a task
        the user ticked off is the worst possible clobber;
      - if the DB row is reported and the task isn't `[REPORTED]` yet → mark it
        reported (rewrites title + body with actuals AND corrects the date);
      - else (pre-report) if the task's due date != the event's current date →
        correct the title + start/due date ONLY, leaving the body (checklist
        ticks / notes) intact.

    The window is quarter-scoped in effect: only quarters that the window's
    events map to are scanned, so long-closed quarters are never re-touched
    regardless of `lookback_days`.

    Set `dry_run=True` to log every change it WOULD make without writing — used
    for the first run so the bulk repair can be eyeballed before it writes.
    """
    from datetime import timedelta, date

    stats = {
        "checked": 0,
        "moved": 0,
        "date_fixed": 0,
        "title_fixed": 0,
        "marked_reported": 0,
        "tag_added": 0,
        "date_cleared": 0,
        "items_added": 0,
        "pointer_backfilled": 0,
        "skipped_done": 0,
        "skipped_phantom": 0,
        "skipped_stale": 0,
        "skipped_ambiguous": 0,
        "no_task": 0,
        "errors": 0,
        # Classification / review-type pair (board #800). `set` = changed (or
        # would be, in a dry run); `held` = would change but the switch is off;
        # `ok` = already right; `unclassified` = the export could not say.
        "class_tags_set": 0,
        "class_tags_held": 0,
        "class_tags_ok": 0,
        "class_tags_unclassified": 0,
    }
    if apply_class_tags is None:
        apply_class_tags = classification_tags.writes_enabled()
    # Which tags tasks gain / lose, and which tickers could not be classified
    # and why. A count is not a finding: the summary names them.
    class_gain: dict[str, int] = {}
    class_drop: dict[str, int] = {}
    class_unknown: dict[str, list[str]] = {}
    sector_by_ticker = sector_by_ticker or {}
    position_by_ticker = position_by_ticker or {}
    subsector_by_ticker = subsector_by_ticker or {}
    # (ticker, event_date, reported) for tracked rows with NO task and no
    # terminal reason to lack one. Named at the end rather than per-row so the
    # list reads as one finding instead of scrolling past in the per-task log.
    no_task_open: list[tuple[str, str, bool]] = []
    from storage import find_reported_event_for_quarter

    config = get_ticktick_config()
    if not config:
        logger.info("TickTick not configured — skipping reconcile")
        return stats
    token = config["token"]

    lo = (today - timedelta(days=lookback_days)).isoformat()
    hi = (today + timedelta(days=lookahead_days)).isoformat()

    # Staleness guard. Reconcile pushes DB truth ONTO TickTick, so a stale DB
    # (e.g. a frozen local copy, or a failed CI-artifact restore that fell back
    # to an old snapshot) would faithfully corrupt TickTick — reverting a correct
    # date to an old projection, or un-reporting a name. Refuse rather than act on
    # input we can't trust. Scope the freshness check to the rows reconcile
    # actually mutates by date: UNREPORTED Tier 1/2 events in-window. A live CI
    # sync stamps updated_at=now on these every run; a reported past row is
    # legitimately old (sync stops touching it) so it must NOT count toward
    # staleness, and an unrelated fresh row elsewhere must NOT mask a frozen
    # target set. NULL (no unreported targets) → nothing risky to write → proceed.
    # date_locked rows are operator overrides: intentionally pinned and
    # legitimately old, so they must NOT count toward staleness (one old lock
    # would otherwise abort the whole reconcile).
    # CORRECTED 2026-09-17. The row-level check below is kept only as a
    # fallback, because it answers the wrong question. `updated_at` is stamped
    # by UPDATE statements, so it moves only when a row's DATA changes. Between
    # earnings seasons the upcoming-quarter rows are correct and unchanging,
    # nothing writes them, and their timestamps age while the DB is refreshed
    # daily — so the check cannot separate "the sync ran and found nothing to
    # change" from "this DB is a frozen snapshot", and in a quiet period it
    # reports the second while the first is true.
    #
    # It did exactly that: the reconcile refused to run for four days
    # (2026-09-14 through 09-17) because the newest of its 110 in-window target
    # rows was stamped 2026-09-10, while the database as a whole had been
    # written 2026-09-16. Nothing was wrong with the data.
    #
    # `last_sync_completed` moves when the SYNC completes, changed rows or not,
    # so it distinguishes the two. It still catches every case this guard was
    # built for: a restored old snapshot carries an old heartbeat, and a sync
    # that fails or returns nothing never stamps one.
    synced = get_last_sync_completed(conn)
    if synced:
        try:
            synced_date = date.fromisoformat(str(synced)[:10])
            age = (today - synced_date).days
            if age > max_db_staleness_days:
                logger.error(
                    "TickTick reconcile ABORTED: the calendar sync has not completed "
                    "since %s (%d days ago > %d). This DB may be a stale snapshot, and "
                    "reconcile would push its dates onto TickTick. Refusing.",
                    synced_date, age, max_db_staleness_days,
                )
                stats["errors"] += 1
                return stats
        except ValueError:
            pass  # unparseable heartbeat — fall through rather than block
    else:
        # No heartbeat: a DB written before this key existed. Fall back to the
        # old row-level check so a genuinely ancient artifact is still caught.
        newest = conn.execute(
            "SELECT MAX(updated_at) FROM events "
            f"WHERE tier <= 2 AND {OPEN_EVENT_SQL} AND date_locked = 0 "
            "AND event_date BETWEEN ? AND ?",
            (lo, hi),
        ).fetchone()[0]
        if newest:
            try:
                newest_date = date.fromisoformat(str(newest)[:10])
                age = (today - newest_date).days
                if age > max_db_staleness_days:
                    logger.error(
                        "TickTick reconcile ABORTED: no sync heartbeat, and "
                        "reconcile-target rows look stale (newest unreported Tier 1/2 "
                        "event updated %s, %d days old > %d). Refusing.",
                        newest_date, age, max_db_staleness_days,
                    )
                    stats["errors"] += 1
                    return stats
            except ValueError:
                pass  # unparseable timestamp — don't block on it
    rows = conn.execute(
        "SELECT ticker, event_date, event_hour, quarter, reported, "
        "eps_estimate, eps_actual, rev_estimate, rev_actual, tier, "
        "company_name, ticktick_task_id, updated_at, date_locked, "
        "date_confirmed, closed_reason, unseen_run_count "
        # unseen_run_count is appended LAST on purpose: canonicalisation below
        # indexes this tuple by position (r[1], r[4], r[15]).
        # This pass SEES closed rows on purpose, and `closed_reason` is
        # selected so it can act on them. Hiding them here (which is what the
        # first fix did) is worse than not filtering at all: an already-created
        # task is then never completed, never cleared, never retitled -- it
        # just stays overdue and keeps nagging about a company that no longer
        # exists. That is the exact cross-consumer inconsistency the terminal
        # state exists to remove. The CREATION query in main.py is the one that
        # must not see them; this one has to, to finish what creation started.
        # The window bounds the OPEN population, but a closure reaches back as
        # far as the backlog goes -- the oldest measured was 98 days, and the
        # default lookback is 14. Selecting closed rows regardless of the window
        # is the difference between this completing the backlog's tasks and
        # completing almost none of them. Codex round 4.
        "FROM events WHERE tier <= 2 "
        "AND (closed_reason IS NOT NULL OR event_date BETWEEN ? AND ?) "
        "ORDER BY event_date, ticker",
        (lo, hi),
    ).fetchall()
    if not rows:
        logger.info("TickTick reconcile: no Tier 1/2 events in window")
        return stats

    # Canonicalize to ONE row per (ticker, reporting-quarter). Finnhub
    # double-lists a name that flapped dates (a reported row WITH actuals plus a
    # no-actuals phantom forward date, both in the same quarter — the ICLR
    # class). Without this, processing the phantom (reported=0) row would move
    # the reported task to the phantom date and strip its [REPORTED] title. A
    # reported row wins; then the later event_date. (row layout: event_date=1,
    # reported=4.)
    canonical: dict[tuple, tuple] = {}
    for r in rows:
        key = (r[0], _reporting_quarter(r[1]))
        cur = canonical.get(key)
        # An OPEN row outranks a closed one, ahead of every other criterion.
        # The reconcile now pulls closed rows in from OUTSIDE its date window,
        # so a closed row and a live row for the same (ticker, quarter) can
        # meet here for the first time. If the closed one won on a later date,
        # the live row would be dropped from reconciliation entirely AND the
        # branch below would complete its task. Not reachable today (the closer
        # takes every eligible row of an uncovered ticker at once, so a mixed
        # pair cannot form) -- but it depends on an invariant that lives in
        # another file, and the cost of not depending on it is one tuple slot.
        rank = (0 if r[15] else 1, int(r[4] or 0), r[1])
        cur_rank = (0 if cur and cur[15] else 1, int(cur[4] or 0), cur[1]) if cur else None
        if cur is None or rank > cur_rank:
            canonical[key] = r
    rows = list(canonical.values())

    quarters = {_reporting_quarter(r[1]) for r in rows}
    try:
        projects = _list_all_projects(token)
        qmap, degraded_quarters = _gather_quarter_tasks_full(token, projects, quarters)
    except TickTickTokenExpired:
        logger.error(
            "TickTick access token expired — reconcile aborted. Re-run the OAuth "
            "flow at developer.ticktick.com and update TICKTICK_ACCESS_TOKEN."
        )
        stats["errors"] += 1
        return stats

    prefix = "[dry-run] " if dry_run else ""

    for r in rows:
        (ticker, event_date, event_hour, quarter, reported,
         eps_est, eps_act, rev_est, rev_act, tier, company_name, db_task_id,
         _row_updated, date_locked, date_confirmed, closed_reason,
         unseen_count) = r
        stats["checked"] += 1

        # Per-row staleness flag. The wholesale-frozen-DB case aborts loudly
        # above; this catches PARTIAL staleness — a single unreported row the
        # providers stopped listing (an unseen/dropped ticker, ENSG 2Q26) while
        # its siblings stay fresh. Its date can't be trusted, so don't push it.
        # Reported rows are exempt (their date is the real report date); so are
        # date_locked rows (operator-pinned — and the counter CLIMBS on a lock,
        # because the sync never re-sees the pinned date, so dropping this
        # exemption would skip every locked row forever).
        #
        # CORRECTED 2026-10-21. This used to age `updated_at`, the same wrong
        # question the global guard stopped asking on 2026-09-17: the sync
        # skips an event the provider re-sends unchanged (main.py, `skip_count`)
        # without writing it, so `updated_at` records when a row last CHANGED,
        # not when it was last SEEN. A settled, company-confirmed date aged into
        # "stale" and could never be pushed — BSX moved to Oct 28 on Aug 28,
        # entered the 45-day window already >4 days old, and its task sat on
        # Oct 20; 89 of 282 rows were skipped this way on 2026-10-21.
        #
        # `unseen_run_count` (the B2 counter) asks the right question: how many
        # consecutive daily syncs has the merged provider fetch NOT contained
        # this (ticker, date)? It is maintained only for open Tier 1/2 rows
        # within 30 days, by non-dry syncs, for tickers in coverage. Beyond 30
        # days it stays 0, so the row is treated as fresh by construction —
        # acceptable because the sync's 90-day fetch window still lands any
        # date CHANGE in the DB; only total provider silence goes undetected
        # there, and the row then enters the 30-day horizon. If that gap ever
        # bites, the upgrade path is a `last_seen_at` column stamped in both
        # the upsert and the unchanged-skip branch.
        # The row is skipped only for DATE pushes further below; unconfirmed
        # rows are still stripped (freshness-independent).
        stale_row = bool(
            not reported and not date_locked
            and (unseen_count or 0) >= UNSEEN_STALE_RUNS
        )

        # DB-wide phantom guard. An unreported row whose quarter is ALREADY
        # reported at a different date is a Finnhub phantom forward-listing —
        # acting on it would move the [REPORTED] task to the phantom date and
        # strip the prefix. This catches the case the in-window canonicalization
        # can't: the real reported row sits OUTSIDE the reconcile window. Uses the
        # stored DB quarter ("2026Q1"), scanning the whole table, not just window.
        if not reported:
            rep = find_reported_event_for_quarter(conn, ticker, quarter)
            if rep and rep["event_date"] != event_date:
                stats["skipped_phantom"] += 1
                continue

        rq = _reporting_quarter(event_date)
        candidates = qmap.get(rq, {}).get(ticker) or []
        if not candidates:
            stats["no_task"] += 1
            # A COUNT is not a finding. This branch is the one place that knows
            # a tracked name has no TickTick task at all, and for two years it
            # only incremented a number — so the condition was real, visible in
            # every run's summary line as `no_task=N`, and still took a human
            # asking "is LLY in any of my 2Q lists?" to surface (2026-08-12).
            #
            # Two populations, and conflating them is why one number was
            # useless: a CLOSED row (acquired/delisted before it ever reported)
            # SHOULD have no task, and is the majority — 10 of 20 on the run
            # that prompted this. Naming only the other half keeps the signal
            # worth reading.
            #
            # Phrased as a negation on purpose, and this comment deliberately
            # does not spell the positive form either. Two source-scanning
            # tests in test_closed_events.py locate the real closed-completion
            # branch by searching this file for that positive phrase, and the
            # FIRST match wins — so any earlier occurrence, in code OR in a
            # comment, silently retargets both assertions onto this block. Both
            # failed that way while the invariant they guard was untouched.
            # A scanner's anchor is a shared namespace; don't take a name out
            # of it, not even in prose.
            if not closed_reason:
                no_task_open.append((ticker, event_date, bool(reported)))
            else:
                logger.debug(
                    "  no task for %s %s — closed (%s), which is expected",
                    ticker, event_date, closed_reason,
                )
            continue

        # Candidate selection.
        #  - A non-null DB pointer is authoritative: use the matching live task.
        #  - If it's set but matches NO candidate this run, do NOT clobber it or
        #    mutate an arbitrary sibling. A per-list read failure surfaces as an
        #    empty list (list_tasks_in_project swallows errors), indistinguishable
        #    from a real delete — either way, skip and let a healthy next run
        #    reconcile rather than repoint onto the wrong task.
        #  - Only when the pointer is NULL do we adopt a task, preferring an OPEN
        #    candidate over a completed legacy one (a done T_OLD listed first must
        #    not shadow the live T_GOOD).
        if db_task_id:
            chosen = next((c for c in candidates if c[2].get("id") == db_task_id), None)
            if chosen is None:
                logger.warning(
                    "  TickTick: %s DB pointer %s matches no live task this run "
                    "(deleted, or a transient list read failure) — skipping to avoid "
                    "clobbering onto the wrong task.",
                    ticker, db_task_id,
                )
                stats["skipped_ambiguous"] += 1
                continue
        else:
            # NULL pointer → adopt a task. But if this quarter had a list read
            # failure, the visible candidates may be incomplete (the real task's
            # list is the one that failed), so adopting/backfilling could latch
            # onto a stale sibling. Skip; a healthy next run adopts correctly.
            if rq in degraded_quarters:
                logger.warning(
                    "  TickTick: %s has no DB pointer and quarter %s had a list "
                    "read failure — skipping adoption to avoid a wrong sibling.",
                    ticker, rq,
                )
                stats["skipped_ambiguous"] += 1
                continue
            pool = [c for c in candidates if c[2].get("status") != 2] or candidates
            if len(pool) > 1:
                logger.warning(
                    "  TickTick: %s has %d open tasks in %s across %s with no DB "
                    "pointer — adopting '%s'. Dedupe manually.",
                    ticker, len(pool), rq, sorted({c[1] for c in pool}), pool[0][1],
                )
            chosen = pool[0]
        pid, pname, task = chosen
        task_id = task.get("id")

        # Backfill the DB pointer (cache) only when it's missing or dead. If it
        # already matched a live candidate, `chosen` honored it and task_id ==
        # db_task_id, so no write.
        if db_task_id != task_id:
            stats["pointer_backfilled"] += 1
            if not dry_run:
                conn.execute(
                    "UPDATE events SET ticktick_task_id = ?, updated_at = datetime('now') "
                    "WHERE ticker = ? AND event_date = ?",
                    (task_id, ticker, event_date),
                )
                conn.commit()

        # Never touch a task the user has completed.
        if task.get("status") == 2:
            stats["skipped_done"] += 1
            continue

        # A terminal row: the company is gone, so the task is DONE, not
        # pending. Complete it and stop -- none of the date/title/subtask
        # convergence below applies to an event that will never happen.
        #
        # This sits AFTER identity resolution on purpose. Run earlier it would
        # skip a row whose DB pointer is null (a legacy or repointed task) and,
        # worse, complete a non-null pointer against a list GUESSED from the
        # current date and tier rather than `pid`, the list the task was
        # actually found in — wrong for anything legacy or tier-moved. Codex
        # round 4. Complete, never delete: the tick is the durable record, and
        # a deleted task is recreated by the next sync as if nothing happened.
        if closed_reason:
            stats.setdefault("closed", 0)
            if dry_run:
                logger.info(f"{prefix}{ticker} {event_date}: would complete task "
                            f"in '{pname}' (closed: {closed_reason})")
                stats["closed"] += 1
                continue
            try:
                ok = complete_task(token, task_id, ticker, event_date, tier,
                                   list_id=pid)
            except TickTickTokenExpired:
                raise
            except Exception as e:  # noqa: BLE001 - one task must not stop the pass
                logger.warning(f"{ticker} {event_date}: could not complete task: {e}")
                ok = False
            if ok:
                stats["closed"] += 1
                logger.info(f"{ticker} {event_date}: task completed "
                            f"(closed: {closed_reason})")
            else:
                # A failed completion leaves the task open indefinitely. It must
                # redden the run, not pass silently.
                stats["errors"] += 1
                logger.warning(f"{ticker} {event_date}: FAILED to complete the "
                               f"task for a closed event — it will keep nagging")
            continue

        # Put the task in the list its CURRENT tier maps to. A company whose
        # tier changes mid-quarter (bought, added to Researching, a CM sector
        # edit) keeps its old task — creation dedups across the quarter's lists
        # — so it stayed in the old list for the rest of the season. JP
        # 2026-10-21: "I definitely want portfolio companies to show on the
        # positions/research list" (ISRG, ATEC, GRAL, KRC, VTR, NTRA were all in
        # HC Svcs). Moves only into a list that already exists (never creates
        # one) and only between this quarter's lists, which is where `pid` came
        # from. A move keeps the task id, so the DB pointer stays valid.
        want_name = _quarter_list_name(event_date, tier)
        want_pid = next((p["id"] for p in projects if p.get("name") == want_name), None)
        if want_pid and want_pid != pid:
            logger.info(f"  {prefix}move {ticker}: '{pname}' -> '{want_name}'")
            if not dry_run:
                try:
                    moved = move_task(token, task_id, pid, want_pid)
                except TickTickTokenExpired:
                    logger.error("TickTick access token expired mid-reconcile — stopping")
                    stats["errors"] += 1
                    break
                if not moved:
                    stats["errors"] += 1
                    continue
                pid, pname = want_pid, want_name
            stats["moved"] += 1

        title = task.get("title", "") or ""
        # Tags to ensure (merged in without clobbering the user's own tags):
        # sector, Position, and — once the row has reported — `Reported`, which
        # replaced the old `[REPORTED] ` title prefix.
        want_tags = [
            t for t in (
                sector_tag(sector_by_ticker.get(ticker)),
                subsector_tag(subsector_by_ticker.get(ticker)),
                position_tag(position_by_ticker.get(ticker)),
                REPORTED_TAG if reported else None,
            ) if t
        ]
        # The classification / review-type pair (board #800). `facets` is None
        # for unknown, which leaves the task's own pair alone. `facet_step` is
        # the tag list after convergence, or None when the pair is already
        # right. `live_facets` is what the writes below actually send: nothing
        # unless the switch is on, so a held run changes no tag of these kinds.
        facets = facet_step = live_facets = None
        facet_why = ""
        if classification is not None:
            facets, facet_why = classification.explain(ticker)
            facet_step = classification_tags.converge(task.get("tags"), facets)
            if facet_step is not None and apply_class_tags:
                live_facets = facets
        merged_tags = _tags_after(task.get("tags"), want_tags, live_facets)

        def _count_class_tags():
            """Tally this task's pair. Called once, on the branches that write
            tags (not for a stale confirmed row, which gets sub-items only)."""
            if classification is None:
                return
            if facets is None:
                stats["class_tags_unclassified"] += 1
                class_unknown.setdefault(facet_why, []).append(ticker)
                return
            if facet_step is None:
                stats["class_tags_ok"] += 1
                return
            have = {(t or "").strip().lower() for t in (task.get("tags") or [])}
            after = {t.lower() for t in facet_step}
            for t in facets:
                if t.lower() not in have:
                    class_gain[t] = class_gain.get(t, 0) + 1
            for t in sorted(have - after):
                class_drop[t] = class_drop.get(t, 0) + 1
            if apply_class_tags:
                stats["class_tags_set"] += 1
                logger.info(f"  {prefix}set class/review tags {list(facets)!r}: "
                            f"{ticker} (list='{pname}')")
            else:
                stats["class_tags_held"] += 1
                logger.info(f"  HELD (switch off) would set class/review tags "
                            f"{list(facets)!r}: {ticker} (list='{pname}')")

        # Standard review sub-items to ensure (appended in the same write).
        items_missing = _merge_subtasks(task.get("items")) is not None

        # JP 2026-07-24: "I don't want ANY date in TickTick until the date is
        # confirmed. Estimated dates are worse than nothing." An UNCONFIRMED row
        # (not company-announced, not operator-locked, not reported) must
        # project as an UNDATED task with a dateless title — the absence of a
        # date IS the signal. Freshness-independent: stale or fresh, an
        # unconfirmed row never carries a date, and stripping a date pushes
        # nothing untrusted (a date is only ever REMOVED here).
        if not (reported or date_confirmed or date_locked):
            _count_class_tags()
            expected_title = build_task_title(
                ticker, event_date, event_hour, confirmed=False
            )
            title_stale = title != expected_title
            date_present = bool(task.get("startDate") or task.get("dueDate"))
            if date_present or title_stale or merged_tags is not None or items_missing:
                if date_present:
                    logger.info(
                        f"  {prefix}clear date (unconfirmed): {ticker} "
                        f"(list='{pname}')"
                    )
                elif title_stale:
                    logger.info(
                        f"  {prefix}fix title: {ticker} -> {expected_title!r} "
                        f"(list='{pname}')"
                    )
                if merged_tags is not None:
                    logger.info(f"  {prefix}add tags {want_tags!r}: {ticker} (list='{pname}')")
                if items_missing:
                    logger.info(
                        f"  {prefix}add review sub-items: {ticker} (list='{pname}')"
                    )
                if not dry_run:
                    try:
                        ok = update_task_content(
                            token, pid, task_id,
                            new_title=expected_title if title_stale else None,
                            ensure_tags=want_tags,
                            facet_tags=live_facets,
                            ensure_subtasks=True,
                            clear_date=True,
                        )
                    except TickTickTokenExpired:
                        logger.error("TickTick access token expired mid-reconcile — stopping")
                        stats["errors"] += 1
                        break
                    except Exception as exc:
                        logger.warning(
                            f"  TickTick undated-strip failed for {ticker}: {exc}")
                        stats["errors"] += 1
                        continue
                    if not ok:
                        stats["errors"] += 1
                        continue
                if date_present:
                    stats["date_cleared"] += 1
                elif title_stale:
                    stats["title_fixed"] += 1
                if merged_tags is not None:
                    stats["tag_added"] += 1
                if items_missing:
                    stats["items_added"] += 1
            continue

        # CONFIRMED rows only from here. A stale confirmed row's date push can't
        # be trusted (the row stopped syncing) — skip date/title work but still
        # ensure the review sub-items (append-only, date-independent).
        if stale_row:
            stats["skipped_stale"] += 1
            # Name it. 89 silent skips is how the updated_at version of this
            # check hid for two months.
            logger.info(
                f"  {prefix}skip date push (providers stopped listing it for "
                f"{unseen_count} syncs): {ticker} {event_date} (list='{pname}')"
            )
            if items_missing:
                logger.info(
                    f"  {prefix}add review sub-items: {ticker} (list='{pname}')"
                )
                if not dry_run:
                    try:
                        ok = update_task_content(
                            token, pid, task_id, ensure_subtasks=True,
                        )
                    except TickTickTokenExpired:
                        logger.error("TickTick access token expired mid-reconcile — stopping")
                        stats["errors"] += 1
                        break
                    except Exception as exc:
                        logger.warning(
                            f"  TickTick sub-items add failed for {ticker}: {exc}")
                        stats["errors"] += 1
                        continue
                    if not ok:
                        stats["errors"] += 1
                        continue
                stats["items_added"] += 1
            continue

        # Date repair is independent of reported/title state and checks BOTH
        # date fields (dueDate alone would miss a stale startDate that then drags
        # dueDate back). An undated task also counts as stale here — the
        # confirmation transition must set the date that was withheld while
        # unconfirmed.
        date_stale = _task_date_stale(task, event_date)
        _count_class_tags()
        try:
            if reported and not task_is_reported(task):
                # Transition to reported in ONE write: title + date + actuals
                # body + tags together. Splitting the tags into a second write
                # would re-read /project/data and, if that read lags, clobber
                # the just-posted repair with a stale object.
                logger.info(
                    f"  {prefix}mark reported: {ticker} {event_date} (list='{pname}')"
                )
                if merged_tags is not None:
                    logger.info(f"  {prefix}add tags {want_tags!r}: {ticker} (list='{pname}')")
                if not dry_run:
                    ok = mark_task_reported(
                        token, task_id,
                        ticker=ticker, event_date=event_date, hour=event_hour,
                        tier=tier, company_name=company_name,
                        eps_estimate=eps_est, eps_actual=eps_act,
                        revenue_estimate=rev_est, revenue_actual=rev_act,
                        list_id=pid, tags=want_tags, facet_tags=live_facets,
                    )
                    if not ok:
                        stats["errors"] += 1
                        continue
                stats["marked_reported"] += 1
                if merged_tags is not None:
                    stats["tag_added"] += 1
                if items_missing:
                    stats["items_added"] += 1
            else:
                # Desired title (this branch is confirmed-rows-only, so it is
                # always the dated form). A title whose shape drifted — e.g. a
                # leftover dateless/est-legacy title after the date confirmed —
                # is repaired even when the date fields are right.
                expected_title = build_task_title(
                    ticker, event_date, event_hour, confirmed=True,
                )
                # ⛑ COMPARE WITHOUT THE MOVE, AND CARRY IT ACROSS (board #297).
                # The one-day move lives only in the TITLE -- it is computed live
                # from yfinance when the result lands and is in no DB column, so
                # this loop cannot rebuild it. Comparing the raw titles would make
                # every reported task read as stale and strip the move back off on
                # every run; rewriting without re-appending it would delete the
                # move on the next legitimate date fix. Both are silent.
                move_suffix = move_suffix_of(title)
                if move_suffix:
                    expected_title += move_suffix
                # No `[REPORTED] ` branch any more: the clean title IS the
                # expected form for a reported task too, so a legacy prefixed
                # title reads as stale and this same write strips it while
                # `merged_tags` adds `Reported`. That is the whole migration —
                # no separate backfill for anything the reconcile reaches.
                title_stale = title != expected_title
                if date_stale or title_stale or merged_tags is not None \
                        or items_missing:
                    # Title/date fix + tags in ONE write, for BOTH pre-report
                    # tasks and already-reported tasks whose date is stale. Body
                    # (checklist / actuals) is left untouched.
                    new_title = expected_title if (date_stale or title_stale) else None
                    if date_stale:
                        logger.info(
                            f"  {prefix}fix date: {ticker} -> {event_date} (list='{pname}')"
                        )
                    elif title_stale:
                        logger.info(
                            f"  {prefix}fix title: {ticker} -> {expected_title!r} "
                            f"(list='{pname}')"
                        )
                    if merged_tags is not None:
                        logger.info(f"  {prefix}add tags {want_tags!r}: {ticker} (list='{pname}')")
                    if items_missing:
                        logger.info(
                            f"  {prefix}add review sub-items: {ticker} (list='{pname}')"
                        )
                    if not dry_run:
                        ok = update_task_content(
                            token, pid, task_id,
                            new_title=new_title,
                            new_date=event_date if date_stale else None,
                            ensure_tags=want_tags,
                            facet_tags=live_facets,
                            ensure_subtasks=True,
                        )
                        if not ok:
                            stats["errors"] += 1
                            continue
                    if date_stale:
                        stats["date_fixed"] += 1
                    elif title_stale:
                        stats["title_fixed"] += 1
                    if merged_tags is not None:
                        stats["tag_added"] += 1
                    if items_missing:
                        stats["items_added"] += 1
        except TickTickTokenExpired:
            logger.error("TickTick access token expired mid-reconcile — stopping")
            stats["errors"] += 1
            break
        except Exception as exc:  # best-effort per task; never abort the whole pass
            logger.warning(f"  TickTick reconcile failed for {ticker} {event_date}: {exc}")
            stats["errors"] += 1

    logger.info(
        "TickTick reconcile%s: checked=%d moved=%d date_fixed=%d title_fixed=%d "
        "marked_reported=%d tag_added=%d date_cleared=%d items_added=%d "
        "backfilled=%d skipped_done=%d skipped_phantom=%d skipped_stale=%d "
        "skipped_ambiguous=%d no_task=%d errors=%d"
        % (" [dry-run]" if dry_run else "", stats["checked"], stats["moved"],
           stats["date_fixed"],
           stats["title_fixed"], stats["marked_reported"], stats["tag_added"],
           stats["date_cleared"], stats["items_added"], stats["pointer_backfilled"],
           stats["skipped_done"], stats["skipped_phantom"], stats["skipped_stale"],
           stats["skipped_ambiguous"], stats["no_task"], stats["errors"])
    )
    if no_task_open:
        # WARNING, not info: a tracked name with no task is invisible in the
        # surface JP actually works from. Reported ones lead — that name's
        # quarter is already spent, and the forward-only creation query in
        # main.py can never mint the task, so it needs
        # `scripts/backfill_ticktick_quarter.py` or nothing will ever fix it.
        already = [f"{t}@{d}" for t, d, rep in no_task_open if rep]
        upcoming = [f"{t}@{d}" for t, d, rep in no_task_open if not rep]
        logger.warning(
            "TickTick: %d tracked event(s) have NO task and no terminal reason "
            "to lack one%s%s",
            len(no_task_open),
            f" — ALREADY REPORTED (needs backfill_ticktick_quarter.py): "
            f"{', '.join(already)}" if already else "",
            f" — still upcoming (next sync should create): "
            f"{', '.join(upcoming)}" if upcoming else "",
        )
    stats["no_task_open"] = len(no_task_open)
    _log_class_tag_summary(stats, classification, apply_class_tags, dry_run,
                           class_gain, class_drop, class_unknown)
    return stats


def _log_class_tag_summary(stats, classification, apply_class_tags, dry_run,
                           class_gain, class_drop, class_unknown) -> None:
    """One summary of the classification / review-type pair for this pass.

    Never an error and never a red run: the worst case here is that two tags
    stay as they are. An ABSENT export is the expected state until Coverage
    Manager's export reaches its remote, so it is INFO. A ticker missing from a
    usable export is a gap in that export, so it is a WARNING that names them.
    """
    stats["class_tags"] = {
        "export": classification.status if classification is not None else "not_loaded",
        "applied": bool(apply_class_tags),
        "gain": dict(class_gain), "drop": dict(class_drop),
        "unclassified": {k: list(v) for k, v in class_unknown.items()},
    }
    if classification is None:
        return
    n_unknown = stats["class_tags_unclassified"]
    if not classification.usable:
        logger.info(
            "TickTick class/review tags: left as they are on %d task(s) — %s",
            n_unknown, classification.reason or classification.status)
        return
    logger.info(
        "TickTick class/review tags%s: set=%d held=%d already_right=%d "
        "unclassified=%d (export generated %s)",
        " [dry-run]" if dry_run else "", stats["class_tags_set"],
        stats["class_tags_held"], stats["class_tags_ok"], n_unknown,
        classification.generated_at or "unknown")
    if class_gain or class_drop:
        logger.info("  class/review tags %s — gain: %s; drop: %s",
                    "changed" if apply_class_tags else "HELD, would change",
                    ", ".join(f"{t}={n}" for t, n in sorted(class_gain.items())) or "none",
                    ", ".join(f"{t}={n}" for t, n in sorted(class_drop.items())) or "none")
    if stats["class_tags_held"]:
        logger.info(
            "  %d task(s) HELD: set %s=1 to write the class/review tags.",
            stats["class_tags_held"], classification_tags.ENABLE_ENV)
    for why, tickers in sorted(class_unknown.items()):
        logger.warning(
            "TickTick class/review tags: %d name(s) not classified, their tags "
            "left as they are — %s: %s", len(tickers), why, ", ".join(sorted(tickers)))
