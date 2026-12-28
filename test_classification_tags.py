"""Classification and review-type tags on the TickTick earnings tasks (board #800).

JP 2026-12-14: *"add these tags to the earnings list you keep in TickTick as
well so I can filter based on holding type and review type."*

What these tests are for, in order of how badly each failure would hurt:

  1. **Unknown is not a classification.** A missing / unreadable / wrong-version
     export, or a ticker with no entry, must leave the task's existing pair
     alone. The absent-file case runs first in production, because CI reads
     Coverage Manager from its remote.
  2. **No churn.** TickTick lowercases and reorders tags; a converged task must
     produce no write. The round trip here feeds the reconcile's own POST body
     back in, lowercased and reversed, the way the API returns it.
  3. **A changed classification replaces the old pair**, and never touches a tag
     this writer does not manage.
  4. **Nothing writes with the switch off.**
"""
import ast
import json
import logging
import re
from datetime import date
from pathlib import Path

import pytest
import requests

import classification_tags as ct
import ticktick
from storage import init_db, upsert_event, date_to_quarter

from test_ticktick_reconcile import _stub_api, _std_items

# The contract's wording (row800_contract.md), byte-identical to
# earnings_review/review_queue.CLASSES. Spelled out here so a silent edit to
# either dict in classification_tags.py fails a test.
CONTRACT_CLASSES = [
    ("Holdings (Newer holdings)", "Clean the plate"),
    ("Holdings (Ones I know well)", "Sampling or Scarf"),
    ("Researching actively to buy (maybe short)", "Scarf"),
    ("Bellwether companies", "Sampling Review"),
    ("General coverage - New to me companies", "Sampling Review"),
    ("General coverage (Core coverage familiar with)", "Critic's Review"),
]


def _cls(names: dict) -> ct.Classification:
    return ct.Classification("ok", "", "fixture", "2026-12-28T21:00:00Z", names)


def _entry(i: int) -> dict:
    c, r = CONTRACT_CLASSES[i]
    return {"classification": c, "review_type": r, "familiar": False,
            "familiar_basis": "no notes", "familiar_source": "rule",
            "position": "", "bellwether": False, "bellwether_markets": []}


ABSENT = ct.Classification("absent", "export not found at X", "X")


# ── Vocabulary ──────────────────────────────────────────────────────────

def test_every_contract_class_and_review_type_has_exactly_one_tag():
    assert list(ct.CLASSIFICATION_TAGS) == [c for c, _ in CONTRACT_CLASSES]
    assert set(ct.REVIEW_TAGS) == {r for _, r in CONTRACT_CLASSES}
    assert len(ct.CLASSIFICATION_TAGS) == 6 and len(ct.REVIEW_TAGS) == 5
    tags = [*ct.CLASSIFICATION_TAGS.values(), *ct.REVIEW_TAGS.values()]
    assert len({t.lower() for t in tags}) == 11, "two tags collide once lowercased"


def test_tags_survive_ticktick_and_stay_readable():
    """Letters and single spaces only — the character set already proven live
    (`Healthcare Services`, `Ready to Buy`). No apostrophe from "Critic's"."""
    for tag in [*ct.CLASSIFICATION_TAGS.values(), *ct.REVIEW_TAGS.values()]:
        assert re.fullmatch(r"[A-Za-z]+( [A-Za-z]+)*", tag), tag
        assert len(tag) <= 24, f"{tag!r} is too long for the filter list"


def test_tags_cannot_collide_with_sector_position_or_reported():
    """`earnings_review_coverage/seasons.py` reads Position and `reported` by
    EXACT lowercased tag match, so an equal string would be misread there."""
    taken = {t.lower() for t in (*ticktick._SECTOR_TAGS, *ticktick._POSITION_TAGS,
                                 ticktick.REIT_TAG, ticktick.REPORTED_TAG)}
    # What the sibling repo matches on, spelled out (it is not importable in CI).
    taken |= {"reported", "portfolio", "researching", "ready to buy",
              "ready to short", "following for interest"}
    assert not (ct.MANAGED_LOWER & taken)


def test_the_vocabulary_matches_the_live_rule_when_the_sibling_repo_is_here():
    """Local-only cross-check against the source of the six classes."""
    src = Path(__file__).resolve().parent.parent / "earnings_review" / "review_queue.py"
    if not src.exists():
        pytest.skip("earnings_review is not checked out beside this repo (CI)")
    for node in ast.walk(ast.parse(src.read_text(encoding="utf-8"))):
        if isinstance(node, ast.Assign) and getattr(node.targets[0], "id", "") == "CLASSES":
            assert ast.literal_eval(node.value) == CONTRACT_CLASSES
            return
    pytest.fail("CLASSES not found in review_queue.py")


# ── Reading the export ──────────────────────────────────────────────────

def _write(tmp_path, payload, raw=None):
    p = tmp_path / "earnings_classification.json"
    p.write_text(raw if raw is not None else json.dumps(payload), encoding="utf-8")
    return p


def test_load_reads_a_valid_export(tmp_path):
    p = _write(tmp_path, {"schema_version": 1, "generated_at": "2026-12-28T21:00:00Z",
                          "names": {"ATEC": _entry(1)}})
    cls = ct.load(p)
    assert cls.usable and cls.generated_at == "2026-12-28T21:00:00Z"
    assert cls.facets("ATEC") == ("Holding Known", "Review Sampling or Scarf")


def test_an_absent_export_is_unknown_and_says_nothing_alarming(tmp_path, caplog):
    """The state production starts in. Not a warning, not an error."""
    with caplog.at_level(logging.DEBUG, logger="earnings_agent"):
        cls = ct.load(tmp_path / "nope.json")
    assert cls.status == "absent" and not cls.usable
    assert cls.facets("ATEC") is None
    assert [r for r in caplog.records if r.levelno >= logging.WARNING] == []


@pytest.mark.parametrize("raw, status", [
    ("{not json", "unreadable"),
    ("[1, 2]", "bad_schema"),
    (json.dumps({"schema_version": 2, "names": {"ATEC": {}}}), "bad_schema"),
    (json.dumps({"schema_version": "1", "names": {}}), "bad_schema"),
    (json.dumps({"schema_version": True, "names": {}}), "bad_schema"),
    (json.dumps({"names": {}}), "bad_schema"),
    (json.dumps({"schema_version": 1}), "bad_schema"),
    (json.dumps({"schema_version": 1, "names": ["ATEC"]}), "bad_schema"),
])
def test_a_broken_export_is_unknown_never_a_classification(tmp_path, raw, status):
    cls = ct.load(_write(tmp_path, None, raw=raw))
    assert cls.status == status
    assert cls.facets("ATEC") is None


def test_load_never_raises_on_a_directory(tmp_path):
    assert ct.load(tmp_path).status == "absent"


@pytest.mark.parametrize("entry, why", [
    (None, "no entry"),
    ("Holdings", "no entry"),
    ({"classification": "Holdings (new)", "review_type": "Scarf"}, "classification not in"),
    ({"classification": CONTRACT_CLASSES[0][0], "review_type": "Skim"}, "review type not in"),
    ({"classification": CONTRACT_CLASSES[0][0]}, "review type not in"),
    ({"classification": None, "review_type": None}, "classification not in"),
])
def test_a_ticker_the_export_cannot_classify_is_unknown_with_a_reason(entry, why):
    """Half a pair is not written either: exactly one of each, or neither."""
    names = {} if entry is None else {"ATEC": entry}
    facets, reason = _cls(names).explain("ATEC")
    assert facets is None and why in reason


# ── converge ────────────────────────────────────────────────────────────

PAIR = ("Holding New", "Review Clean the Plate")


def test_converge_unknown_touches_nothing():
    assert ct.converge(["coverage new", "review sampling", "mine"], None) is None
    assert ct.converge([], None) is None


def test_converge_adds_both_and_keeps_everything_else_in_place():
    assert ct.converge(["biopharma", "mine"], PAIR) == \
        ["biopharma", "mine", "Holding New", "Review Clean the Plate"]


def test_converge_replaces_a_changed_classification():
    """A name bought: general coverage -> holdings. Old pair off, new pair on."""
    got = ct.converge(["coverage new", "mine", "review sampling", "portfolio"], PAIR)
    assert got == ["mine", "portfolio", "Holding New", "Review Clean the Plate"]


def test_converge_keeps_the_half_that_is_still_right():
    """Bellwether -> New to me keeps `Review Sampling`; only the class moves."""
    got = ct.converge(["bellwether", "review sampling"], ("Coverage New", "Review Sampling"))
    assert got == ["review sampling", "Coverage New"]


@pytest.mark.parametrize("stored", [
    ["holding new", "review clean the plate"],
    ["review clean the plate", "holding new"],
    ["HOLDING NEW", "Review Clean The Plate", "medtech"],
    ["mine", " holding new ", "review clean the plate"],
])
def test_converge_is_a_no_op_on_what_ticktick_stores(stored):
    assert ct.converge(stored, PAIR) is None


def test_converge_never_removes_a_tag_it_does_not_manage():
    """Exact match, never a prefix: JP's own `review later` and `holding` stay."""
    mine = ["review later", "holding", "coverage", "reviewed", "researching"]
    got = ct.converge(mine, PAIR)
    assert got[:5] == mine


def test_converge_leaves_exactly_one_of_each_kind():
    got = ct.converge(["holding known", "holding new", "review scarf", "review critic",
                       "holding new"], PAIR)
    kinds = [ct.kind_of(t) for t in got]
    assert kinds.count("classification") == 1 and kinds.count("review") == 1
    assert {t.lower() for t in got} == {"holding new", "review clean the plate"}


# ── Through the real reconcile ──────────────────────────────────────────

PROJECT = {"id": "P1", "name": "3Q26 Earnings - Positions/Researching"}


def _confirmed_conn(ticker="NVDA", reported=False):
    conn = init_db(":memory:")
    upsert_event(conn, ticker, "2026-11-18", "amc", None,
                 quarter=date_to_quarter("2026-11-18"),
                 eps_actual=1.1 if reported else None,
                 reported=reported, tier=1, company_name="Nvidia")
    return conn


def _task(tags=None, title="NVDA Q3 2026 Earnings (Nov 18 AMC)", **over):
    t = {"id": "T1", "title": title, "content": "b",
         "startDate": "2026-11-18T09:00:00.000+0000",
         "dueDate": "2026-11-18T09:00:00.000+0000", "status": 0, "items": _std_items()}
    if tags is not None:
        t["tags"] = tags
    t.update(over)
    return t


def _run(monkeypatch, conn, tasks, classification, apply=True, today=date(2026, 11, 10),
         **kw):
    monkeypatch.setenv("TICKTICK_ACCESS_TOKEN", "tok")
    posts = _stub_api(monkeypatch, {"P1": tasks})
    monkeypatch.setattr(ticktick, "_list_all_projects", lambda token: [PROJECT])
    stats = ticktick.reconcile_ticktick_tasks(
        conn, today, position_by_ticker={"NVDA": "Portfolio"},
        max_db_staleness_days=10_000, classification=classification,
        apply_class_tags=apply, **kw)
    return posts, stats


def test_the_reconcile_adds_one_tag_of_each_kind(monkeypatch):
    posts, stats = _run(monkeypatch, _confirmed_conn(), [_task(["portfolio", "mine"])],
                        _cls({"NVDA": _entry(0)}))
    assert len(posts) == 1
    assert posts[0]["body"]["tags"] == \
        ["portfolio", "mine", "Holding New", "Review Clean the Plate"]
    assert stats["class_tags_set"] == 1 and stats["errors"] == 0
    assert stats["class_tags"]["gain"] == {"Holding New": 1, "Review Clean the Plate": 1}


def test_a_converged_task_round_trips_to_no_write(monkeypatch):
    """⛑ The permanent-churn guard. Take the body the reconcile POSTed, store it
    the way TickTick does (lowercased, order not preserved), and run again: the
    second pass must write nothing. Drives the real reconcile on both passes."""
    cls = _cls({"NVDA": _entry(0)})
    posts, _ = _run(monkeypatch, _confirmed_conn(), [_task()], cls)
    assert len(posts) == 1, "fixture did not reach the tag write"
    stored = dict(posts[0]["body"])
    stored["tags"] = [t.lower() for t in reversed(stored["tags"])]
    assert {"holding new", "review clean the plate"} <= set(stored["tags"])

    posts2, stats2 = _run(monkeypatch, _confirmed_conn(), [stored], cls)
    assert posts2 == [], "converged task was rewritten — the pass is not idempotent"
    assert stats2["class_tags_ok"] == 1 and stats2["class_tags_set"] == 0


def test_a_changed_classification_replaces_the_pair_and_keeps_other_tags(monkeypatch):
    """A name bought moves from a general-coverage tag to a holdings tag."""
    before = ["biopharma", "coverage new", "review sampling", "mine", "portfolio"]
    posts, stats = _run(monkeypatch, _confirmed_conn(), [_task(before)],
                        _cls({"NVDA": _entry(0)}))
    tags = posts[0]["body"]["tags"]
    assert tags == ["biopharma", "mine", "portfolio", "Holding New", "Review Clean the Plate"]
    assert stats["class_tags"]["drop"] == {"coverage new": 1, "review sampling": 1}


@pytest.mark.parametrize("cls, reason", [
    (ABSENT, "export not found"),
    (ct.Classification("unreadable", "export unreadable: boom", "X"), "unreadable"),
    (ct.Classification("bad_schema", "schema_version 2, expected 1", "X"), "schema_version"),
])
def test_an_unusable_export_strips_nothing_invents_nothing_and_is_not_an_error(
        monkeypatch, caplog, cls, reason):
    """The path that runs first in production. Existing class / review tags
    stay; no write; no error (so no red run); no WARNING from the reconcile."""
    task = _task(["portfolio", "coverage new", "review sampling"])
    with caplog.at_level(logging.INFO, logger="earnings_agent"):
        posts, stats = _run(monkeypatch, _confirmed_conn(), [task], cls)
    assert posts == []
    assert stats["errors"] == 0
    assert stats["class_tags_unclassified"] == 1 and stats["class_tags_set"] == 0
    assert reason in " ".join(stats["class_tags"]["unclassified"])
    assert [r for r in caplog.records if r.levelno >= logging.WARNING] == []
    assert any("left as they are on 1 task" in r.getMessage() for r in caplog.records)


def test_a_ticker_missing_from_a_good_export_is_named_and_left_alone(monkeypatch, caplog):
    task = _task(["portfolio", "coverage new", "review sampling"])
    with caplog.at_level(logging.INFO, logger="earnings_agent"):
        posts, stats = _run(monkeypatch, _confirmed_conn(), [task],
                            _cls({"OTHER": _entry(0)}))
    assert posts == [] and stats["errors"] == 0
    assert stats["class_tags_unclassified"] == 1
    warned = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert any("NVDA" in m and "no entry in the export" in m for m in warned)


def test_with_the_switch_off_nothing_of_these_kinds_is_written(monkeypatch):
    """Held for JP. The pass still counts what it would do."""
    posts, stats = _run(monkeypatch, _confirmed_conn(), [_task(["portfolio"])],
                        _cls({"NVDA": _entry(0)}), apply=False)
    assert posts == []
    assert stats["class_tags_held"] == 1 and stats["class_tags_set"] == 0
    assert stats["class_tags"]["gain"] == {"Holding New": 1, "Review Clean the Plate": 1}


def test_a_held_pass_still_writes_the_other_tags_without_the_pair(monkeypatch):
    posts, _ = _run(monkeypatch, _confirmed_conn(), [_task([])],
                    _cls({"NVDA": _entry(0)}), apply=False)
    assert posts[0]["body"]["tags"] == ["Portfolio"]


@pytest.mark.parametrize("env, writes", [(None, False), ("0", False), ("true", False),
                                         ("1", True)])
def test_the_switch_defaults_off_and_is_exactly_one(monkeypatch, env, writes):
    if env is None:
        monkeypatch.delenv(ct.ENABLE_ENV, raising=False)
    else:
        monkeypatch.setenv(ct.ENABLE_ENV, env)
    assert ct.writes_enabled() is writes
    posts, _ = _run(monkeypatch, _confirmed_conn(), [_task(["portfolio"])],
                    _cls({"NVDA": _entry(0)}), apply=None)
    assert bool(posts) is writes


def test_no_classification_argument_means_the_feature_is_not_in_play(monkeypatch):
    """Every pre-#800 caller. Nothing counted, nothing touched."""
    posts, stats = _run(monkeypatch, _confirmed_conn(),
                        [_task(["portfolio", "coverage new"])], None)
    assert posts == []
    assert stats["class_tags_unclassified"] == 0
    assert stats["class_tags"]["export"] == "not_loaded"


def test_an_unconfirmed_task_gets_the_pair_too(monkeypatch):
    """The undated branch is a separate write call."""
    conn = init_db(":memory:")
    upsert_event(conn, "NVDA", "2026-11-18", "", None,
                 quarter=date_to_quarter("2026-11-18"),
                 reported=False, tier=1, company_name="Nvidia")
    task = _task(["portfolio"], title="NVDA Q3 2026 Earnings")
    task.pop("startDate"), task.pop("dueDate")
    posts, _ = _run(monkeypatch, conn, [task], _cls({"NVDA": _entry(2)}))
    assert posts[0]["body"]["tags"] == ["portfolio", "Active Research", "Review Scarf"]


def test_the_mark_reported_write_carries_the_pair(monkeypatch):
    """The reported transition is a third write call, via mark_task_reported."""
    posts, stats = _run(monkeypatch, _confirmed_conn(reported=True),
                        [_task(["portfolio", "coverage new", "review sampling"])],
                        _cls({"NVDA": _entry(1)}), today=date(2026, 11, 20))
    assert stats["marked_reported"] == 1
    assert set(posts[0]["body"]["tags"]) == \
        {"portfolio", "Holding Known", "Review Sampling or Scarf", "Reported"}


def test_the_results_path_never_touches_the_pair(monkeypatch):
    """main.notify_results calls mark_task_reported with no facets at all."""
    tasks = {"L1": [_task(["portfolio", "holding new", "review clean the plate"])]}
    posts = _stub_api(monkeypatch, tasks)
    ticktick.mark_task_reported(
        "tok", "T1", ticker="NVDA", event_date="2026-11-18", hour="amc", tier=1,
        company_name="Nvidia", eps_estimate=None, eps_actual=1.1,
        revenue_estimate=None, revenue_actual=None, list_id="L1")
    assert posts[0]["body"]["tags"] == \
        ["portfolio", "holding new", "review clean the plate", "Reported"]


def test_a_completed_task_is_never_tagged(monkeypatch):
    posts, stats = _run(monkeypatch, _confirmed_conn(), [_task([], status=2)],
                        _cls({"NVDA": _entry(0)}))
    assert posts == [] and stats["skipped_done"] == 1 and stats["class_tags_set"] == 0


def test_a_dry_run_counts_and_writes_nothing(monkeypatch):
    posts, stats = _run(monkeypatch, _confirmed_conn(), [_task(["portfolio"])],
                        _cls({"NVDA": _entry(0)}), dry_run=True)
    assert posts == [] and stats["class_tags_set"] == 1


# ── Creation ────────────────────────────────────────────────────────────

def _create(monkeypatch, classification):
    monkeypatch.setenv("TICKTICK_ACCESS_TOKEN", "tok")
    conn = init_db(":memory:")
    upsert_event(conn, "DEF", "2026-11-06", "amc", None,
                 quarter=date_to_quarter("2026-11-06"),
                 reported=False, tier=2, company_name="DEF Inc")
    created = []

    def fake_create(token, list_id, title, content, due_date, tags=None):
        created.append(tags)
        return "TID1"

    monkeypatch.setattr(ticktick, "create_task", fake_create)
    monkeypatch.setattr(ticktick, "_list_all_projects", lambda token: [
        {"id": "P_HC", "name": "3Q26 Earnings - HC Svcs, MedTech & Biopharma"}])
    monkeypatch.setattr(ticktick, "list_tasks_in_project", lambda token, pid: [])
    monkeypatch.setattr(ticktick, "_gather_quarter_existing_tasks",
                        lambda token, projects, quarters: {q: {} for q in quarters})
    events = [{"ticker": "DEF", "event_date": "2026-11-06", "event_hour": "amc",
               "tier": 2, "company_name": "DEF Inc", "date_confirmed": 1,
               "date_locked": 0, "sector": "MedTech"}]
    ticktick.sync_ticktick_tasks(conn, events, classification=classification)
    assert len(created) == 1
    return created[0]


def test_a_new_task_is_born_with_the_pair_when_switched_on(monkeypatch):
    monkeypatch.setenv(ct.ENABLE_ENV, "1")
    assert _create(monkeypatch, _cls({"DEF": _entry(5)})) == \
        ["MedTech", "Coverage Familiar", "Review Critic"]


def test_a_new_task_gets_no_pair_with_the_switch_off(monkeypatch):
    monkeypatch.delenv(ct.ENABLE_ENV, raising=False)
    assert _create(monkeypatch, _cls({"DEF": _entry(5)})) == ["MedTech"]


@pytest.mark.parametrize("classification", [None, ABSENT, _cls({})])
def test_a_new_task_gets_no_invented_pair_when_unknown(monkeypatch, classification):
    monkeypatch.setenv(ct.ENABLE_ENV, "1")
    assert _create(monkeypatch, classification) == ["MedTech"]


# ── The CLI entry: an absent export must not turn the run red ───────────

def test_the_reconcile_entry_point_exits_clean_when_the_export_is_absent(
        monkeypatch, tmp_path):
    """`run_reconcile_ticktick` calls sys.exit(1) on any error. With the export
    absent and the switch ON it must return normally and write nothing."""
    import main
    conn = _confirmed_conn()
    monkeypatch.setattr(main, "init_db", lambda: conn)
    monkeypatch.setattr(main, "load_coverage", lambda: [])
    monkeypatch.setattr(main, "date", type("D", (date,), {
        "today": classmethod(lambda cls: date(2026, 11, 10))}))
    monkeypatch.setattr(ct, "default_path", lambda: tmp_path / "absent.json")
    monkeypatch.setenv(ct.ENABLE_ENV, "1")
    monkeypatch.setenv("TICKTICK_ACCESS_TOKEN", "tok")
    posts = _stub_api(monkeypatch, {"P1": [_task(["coverage new", "review sampling"])]})
    monkeypatch.setattr(ticktick, "_list_all_projects", lambda token: [PROJECT])
    # The in-memory DB has no sync heartbeat and a fresh row, so the staleness
    # guard passes; a SystemExit here would be the red run this test forbids.
    main.run_reconcile_ticktick(dry_run=False)
    assert posts == []


# ── CI: nothing committed turns the write on ────────────────────────────

def test_no_workflow_turns_the_switch_on():
    """The switch may only ever be mapped from the repo VARIABLE. A literal
    value in a workflow file would enable the live write on push."""
    wf = Path(__file__).resolve().parent / ".github" / "workflows"
    seen = 0
    for f in wf.glob("*.yml"):
        for line in f.read_text(encoding="utf-8").splitlines():
            s = line.strip()
            if s.startswith("#") or ct.ENABLE_ENV not in s:
                continue
            seen += 1
            assert s == f"{ct.ENABLE_ENV}: ${{{{ vars.{ct.ENABLE_ENV} }}}}", (f.name, s)
    assert seen == 2, "expected the daily sync step and the reconcile step"


def test_nothing_in_the_code_sets_the_switch():
    root = Path(__file__).resolve().parent
    for f in [*root.glob("*.py"), *(root / "scripts").glob("*.py")]:
        if f.name.startswith("test_"):
            continue
        src = f.read_text(encoding="utf-8")
        assert not re.search(r"environ\[[^\]]*EARNINGS_CLASS_TAGS[^\]]*\]\s*=", src), f.name
        assert "setdefault(\"EARNINGS_CLASS_TAGS\"" not in src, f.name


# ── The sweep script ────────────────────────────────────────────────────

def _sweep():
    import importlib.util
    path = Path(__file__).resolve().parent / "scripts" / "apply_class_tags.py"
    spec = importlib.util.spec_from_file_location("apply_class_tags", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


SWEEP_TASKS = [
    {"id": "A", "title": "NVDA Q3 2026 Earnings (Nov 18 AMC)", "status": 0,
     "tags": ["portfolio"], "items": [{"title": "10-Q", "status": 1}]},
    {"id": "B", "title": "ISRG Q3 2026 Earnings", "status": 0,
     "tags": ["review critic", "coverage familiar", "medtech"]},
    {"id": "C", "title": "LLY Q3 2026 Earnings", "status": 0,
     "tags": ["coverage new", "review sampling"]},
    {"id": "D", "title": "ZZZZ Q3 2026 Earnings", "status": 0, "tags": ["holding new"]},
    {"id": "E", "title": "ABT Q3 2026 Earnings", "status": 2, "tags": []},
    {"id": "F", "title": "Cooper Cos Inc/The COO US", "status": 0, "tags": []},
]
SWEEP_CLS = {"NVDA": _entry(0), "ISRG": _entry(5), "LLY": _entry(1), "ABT": _entry(3)}


def test_the_sweep_plan_counts_every_task_once():
    mod = _sweep()
    out = mod.plan([("P1", "3Q26 Earnings - X", SWEEP_TASKS)], _cls(SWEEP_CLS))
    assert out["tasks_seen"] == 6
    assert (out["would_change"], out["unchanged"], out["unclassified"],
            out["skipped_completed"], out["skipped_unmanaged_title"]) == (2, 1, 1, 1, 1)
    assert out["gain_classification"] == {"Holding New": 1, "Holding Known": 1}
    assert out["gain_review"] == {"Review Clean the Plate": 1, "Review Sampling or Scarf": 1}
    assert out["drop"] == {"coverage new": 1, "review sampling": 1}
    assert out["unclassified_by_reason"] == {"no entry in the export": ["ZZZZ"]}
    # every task lands in exactly one bucket
    assert sum(out[k] for k in ("would_change", "unchanged", "unclassified",
                                "skipped_completed", "skipped_unmanaged_title")) == 6


def test_the_sweep_plan_with_an_unusable_export_changes_nothing():
    out = _sweep().plan([("P1", "3Q26 Earnings - X", SWEEP_TASKS)], ABSENT)
    assert out["would_change"] == 0 and out["changes"] == []
    assert out["unclassified"] == 4


def _sweep_main(monkeypatch, tmp_path, argv, export=True):
    mod = _sweep()
    posts = []

    class _R:
        status_code = 200
        text = ""

    def fake_post(url, headers=None, json=None, timeout=None):
        posts.append({"url": url, "body": json})
        return _R()

    # monkeypatch FIRST so its teardown restores the real requests.post even
    # though a dry run replaces the attribute with its refusal.
    monkeypatch.setattr(requests, "post", fake_post)
    monkeypatch.setenv("TICKTICK_ACCESS_TOKEN", "tok")
    monkeypatch.setattr(mod.tt, "_list_all_projects", lambda token: [
        {"id": "P1", "name": "3Q26 Earnings - Positions/Researching"},
        {"id": "P9", "name": "1Q26 Earnings - Positions/Researching"}])
    monkeypatch.setattr(mod.tt, "_list_tasks_strict",
                        lambda token, pid: [dict(t) for t in SWEEP_TASKS])
    monkeypatch.setattr(mod.time, "sleep", lambda s: None)
    p = tmp_path / "cls.json"
    if export:
        p.write_text(json.dumps({"schema_version": 1, "names": SWEEP_CLS}), encoding="utf-8")
    out = tmp_path / "counts.json"
    rc = mod.main(["--quarters", "3Q26", "--classification", str(p),
                   "--json", str(out), *argv])
    return rc, posts, json.loads(out.read_text(encoding="utf-8")) if out.exists() else None


def test_the_sweep_is_a_dry_run_by_default(monkeypatch, tmp_path):
    rc, posts, counts = _sweep_main(monkeypatch, tmp_path, [])
    assert rc == 0 and posts == []
    assert counts["mode"] == "DRY RUN" and counts["would_change"] == 2
    assert counts["written"] == 0


def test_a_dry_run_refuses_any_post(monkeypatch, tmp_path):
    _sweep_main(monkeypatch, tmp_path, [])
    with pytest.raises(RuntimeError, match="DRY RUN"):
        requests.post("https://example.invalid", json={})


def test_the_sweep_writes_only_with_apply_and_sends_the_task_whole(monkeypatch, tmp_path):
    rc, posts, counts = _sweep_main(monkeypatch, tmp_path, ["--apply"])
    assert rc == 0 and counts["written"] == 2
    assert [p["body"]["id"] for p in posts] == ["A", "C"]
    a = posts[0]["body"]
    assert a["tags"] == ["portfolio", "Holding New", "Review Clean the Plate"]
    assert a["items"] == [{"title": "10-Q", "status": 1}], "ticked checklist must survive"
    assert a["projectId"] == "P1"
    assert posts[1]["body"]["tags"] == ["Holding Known", "Review Sampling or Scarf"]


def test_the_sweep_refuses_to_apply_without_a_usable_export(monkeypatch, tmp_path):
    rc, posts, _ = _sweep_main(monkeypatch, tmp_path, ["--apply"], export=False)
    assert rc == 2 and posts == []


def test_default_quarters_are_this_season_and_the_next():
    mod = _sweep()
    assert mod.default_quarters(date(2026, 12, 28)) == ["3Q26", "4Q26"]
    assert mod.default_quarters(date(2027, 2, 10)) == ["4Q26", "1Q27"]
