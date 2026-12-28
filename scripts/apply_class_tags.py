"""Sweep: put the classification and review-type tags on every managed earnings task.

Board #800. `reconcile_ticktick_tasks` keeps these two tags right going forward,
but it is bounded (14 days back, 45 forward, `tier <= 2`, row present in the
DB), so a whole quarter's lists need one sweep or a tag filter splits the list
in two. Same reason `migrate_ticktick_tags.py` exists.

    python scripts/apply_class_tags.py                 # DRY RUN (the default)
    python scripts/apply_class_tags.py --json out.json # ... and save the counts
    python scripts/apply_class_tags.py --apply         # write

**Dry run is the default and `--apply` is the only way to write.** In a dry run
`requests.post` is replaced with a refusal before anything else happens, so the
only network calls possible are the two GETs that list projects and tasks.

**Unknown is not a classification.** A task whose ticker the export cannot
classify is left exactly as it is and counted with the reason. If the export
itself is missing, unreadable or the wrong schema version, `--apply` refuses.

**Never touches a completed task** (`status == 2`), nor a title this pipeline
did not write. One POST per task with the whole object, paced under TickTick's
300-per-5-minutes ceiling, exactly as `migrate_ticktick_tags.py` does.

Run the reconcile switch (`EARNINGS_CLASS_TAGS=1`) alongside this: the sweep
sets the tags once, the reconcile is what keeps them right afterwards.
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import re
import sys
import time
from datetime import date, datetime, timezone
from pathlib import Path

import requests

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from dotenv import load_dotenv  # noqa: E402

load_dotenv()

import classification_tags as ct  # noqa: E402
import ticktick as tt  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
logger = logging.getLogger(__name__)

# A pipeline-managed title (same guard as migrate_ticktick_tags.py): keeps the
# sweep off JP's own hand-written tasks, which share these lists.
_MANAGED = re.compile(
    r"^(?:\[REPORTED\]\s+)?(?P<ticker>[A-Z0-9.\-]{1,12})\s+Q[1-4]\s+\d{4}\s+Earnings\b"
)

_PACE_S = 1.05  # ~57/min, just under the 300-per-5-minutes ceiling


def default_quarters(today: date) -> list[str]:
    """The season being reviewed now, and the one whose lists are filling.

    `_reporting_quarter(today)` is the quarter a print landing today reports;
    the next one is the season about to start.
    """
    cur = tt._reporting_quarter(today.isoformat())
    q, yy = int(cur[0]), int(cur[2:])
    nxt = f"{q + 1}Q{yy:02d}" if q < 4 else f"1Q{(yy + 1) % 100:02d}"
    return [cur, nxt]


def plan(lists: list[tuple[str, str, list[dict]]], cls: ct.Classification) -> dict:
    """What a sweep would change. Pure: no network, no clock.

    `lists` is [(project_id, project_name, tasks)]. Returns counts plus the
    per-task `changes` an apply would write.
    """
    out = {
        "tasks_seen": 0, "would_change": 0, "unchanged": 0,
        "skipped_completed": 0, "skipped_unmanaged_title": 0,
        "unclassified": 0, "unclassified_by_reason": {},
        "gain_classification": {}, "gain_review": {}, "drop": {},
        "by_list": {}, "changes": [],
    }
    for pid, pname, tasks in lists:
        per = out["by_list"].setdefault(pname, {
            "tasks": 0, "would_change": 0, "unchanged": 0, "unclassified": 0,
            "completed": 0, "unmanaged_title": 0})
        for task in tasks:
            out["tasks_seen"] += 1
            per["tasks"] += 1
            if task.get("status") == 2:
                out["skipped_completed"] += 1
                per["completed"] += 1
                continue
            m = _MANAGED.match(task.get("title") or "")
            if not m:
                out["skipped_unmanaged_title"] += 1
                per["unmanaged_title"] += 1
                continue
            ticker = m.group("ticker")
            facets, why = cls.explain(ticker)
            if facets is None:
                out["unclassified"] += 1
                per["unclassified"] += 1
                out["unclassified_by_reason"].setdefault(why, []).append(ticker)
                continue
            new_tags = ct.converge(task.get("tags"), facets)
            if new_tags is None:
                out["unchanged"] += 1
                per["unchanged"] += 1
                continue
            have = {(t or "").strip().lower() for t in (task.get("tags") or [])}
            after = {t.lower() for t in new_tags}
            if facets[0].lower() not in have:
                g = out["gain_classification"]
                g[facets[0]] = g.get(facets[0], 0) + 1
            if facets[1].lower() not in have:
                g = out["gain_review"]
                g[facets[1]] = g.get(facets[1], 0) + 1
            for t in sorted(have - after):
                out["drop"][t] = out["drop"].get(t, 0) + 1
            out["would_change"] += 1
            per["would_change"] += 1
            out["changes"].append({
                "project_id": pid, "list": pname, "ticker": ticker,
                "task_id": task.get("id"), "tags_before": list(task.get("tags") or []),
                "tags_after": new_tags,
            })
    return out


def _refuse_post(*_a, **_k):
    raise RuntimeError("apply_class_tags: a POST was attempted in a DRY RUN — refused")


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--quarters", default=None,
                    help="Comma-separated reporting quarters whose lists to sweep "
                         "(default: the current one and the next).")
    ap.add_argument("--apply", action="store_true",
                    help="Write the tags. Without this nothing is written.")
    ap.add_argument("--classification", default=None,
                    help="Path to earnings_classification.json (default: Coverage "
                         "Manager's exports directory).")
    ap.add_argument("--json", default=None, help="Write the counts to this file.")
    args = ap.parse_args(argv)

    if not args.apply:
        # Belt and braces: the write below is already unreachable without
        # --apply, and this makes a future edit that forgets that fail loudly.
        requests.post = _refuse_post

    quarters = ([q.strip() for q in args.quarters.split(",") if q.strip()]
                if args.quarters else default_quarters(date.today()))
    token = os.environ.get("TICKTICK_ACCESS_TOKEN")
    if not token:
        logger.error("TICKTICK_ACCESS_TOKEN not set")
        return 2

    cls = ct.load(args.classification)
    if not cls.usable:
        logger.warning("Classification export not usable (%s): every task is "
                       "unclassified and nothing would change.", cls.reason)
        if args.apply:
            logger.error("Refusing --apply without a usable export.")
            return 2

    lists: list[tuple[str, str, list[dict]]] = []
    read_errors = 0
    for proj in sorted(tt._list_all_projects(token), key=lambda p: p.get("name") or ""):
        name = proj.get("name") or ""
        if not any(name.startswith(f"{q} Earnings") for q in quarters):
            continue
        try:
            tasks = tt._list_tasks_strict(token, proj["id"])
        except tt.TickTickError as exc:
            logger.error("--- %s: READ FAILED (%s) — re-run to finish", name, exc)
            read_errors += 1
            continue
        logger.info("--- %s (%d tasks)", name, len(tasks))
        lists.append((proj["id"], name, tasks))

    result = plan(lists, cls)
    by_id = {(pid, t.get("id")): t for pid, _n, tasks in lists for t in tasks}

    written = errors = 0
    if args.apply:
        headers = tt._headers(token)
        for ch in result["changes"]:
            task = by_id[(ch["project_id"], ch["task_id"])]
            # Send the object back whole. A POST to /task/{id} REPLACES the
            # items array, so a partial body would wipe JP's ticked checklist.
            body = dict(task)
            body["tags"] = ch["tags_after"]
            body["id"] = ch["task_id"]
            body["projectId"] = ch["project_id"]
            try:
                r = requests.post(f"{tt.TICKTICK_API_BASE}/task/{ch['task_id']}",
                                  headers=headers, json=body, timeout=15)
            except requests.RequestException as exc:
                logger.error("   %s: %s", ch["ticker"], exc)
                errors += 1
                continue
            if r.status_code == 401:
                logger.error("TickTick token expired — stopping")
                return 2
            if r.status_code != 200:
                logger.error("   %s: HTTP %s %s", ch["ticker"], r.status_code, r.text[:120])
                errors += 1
                continue
            logger.info("   %s -> tags=%s", ch["ticker"], body["tags"])
            written += 1
            time.sleep(_PACE_S)

    mode = "APPLIED" if args.apply else "DRY RUN"
    logger.info("%s — lists %s: %d task(s) seen; %d %s; %d already right; "
                "%d unclassified; %d completed and %d unmanaged titles skipped; "
                "%d read error(s)",
                mode, ", ".join(quarters), result["tasks_seen"],
                written if args.apply else result["would_change"],
                "written" if args.apply else "would change",
                result["unchanged"], result["unclassified"],
                result["skipped_completed"], result["skipped_unmanaged_title"],
                read_errors + errors)
    for label, key in (("classification tag", "gain_classification"),
                       ("review tag", "gain_review"), ("tag dropped", "drop")):
        for tag, n in sorted(result[key].items()):
            logger.info("   %-18s %-26s %d", label, tag, n)
    for why, tickers in sorted(result["unclassified_by_reason"].items()):
        logger.info("   unclassified (%s): %d — %s", why, len(tickers),
                    ", ".join(sorted(tickers)))

    if args.json:
        payload = {k: v for k, v in result.items() if k != "changes"}
        payload.update({
            "mode": mode, "quarters": quarters,
            "run_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "task_source": "live TickTick GET /project and /project/{id}/data (read-only)",
            "classification_export": {"path": cls.path, "status": cls.status,
                                      "reason": cls.reason,
                                      "generated_at": cls.generated_at},
            "read_errors": read_errors, "written": written, "write_errors": errors,
            "changes": [{k: c[k] for k in ("list", "ticker", "tags_before", "tags_after")}
                        for c in result["changes"]],
        })
        Path(args.json).write_text(json.dumps(payload, indent=2), encoding="utf-8")
        logger.info("Counts written to %s", args.json)
    return 1 if (errors or read_errors) else 0


if __name__ == "__main__":
    sys.exit(main())
