"""`evaluation.many_schedules` against a hand count: one schedule with two faults in one incident
before splitting, which the candidate separates."""

from __future__ import annotations

from dataclasses import replace
from pathlib import Path

import mlflow
import pytest

from common import splits
from common.domain import load_domain
from correlation.config import load_settings
from evaluation import classification_report, final_eval, labels
from evaluation import many_schedules as ms
from evaluation.many_schedules import Pair, Tally
from evaluation.overload_check import OverloadCheck
from models import cli, tracking
from producer.injector import Impact
from tests.evaluation.conftest import correlated, fault
from tests.evaluation.test_pooled_bars import earlier

SITE_1 = ("CELL-1-1", "CELL-1-2")
FAULTS = (
    fault("A", "site_power", SITE_1, 10, 20),  # with B in one baseline incident: shared
    fault("B", "cell_outage", ("CELL-2-1",), 12, 20),
    fault("C", "backhaul", ("CELL-3-1",), 40, 46),  # shares its incident only with N: single
    fault("N", "link_cut", ("CELL-3-1",), 43, 44, impact=Impact.NONE),
    fault("D", "cell_outage", ("CELL-1-1",), 60, 66),  # single; the candidate loses it
    fault("E", "cell_outage", ("CELL-1-1",), 100, 103),  # no baseline incident: in no group
)
UNSPLIT = [
    correlated("AB", (*SITE_1, "CELL-2-1"), 3, (10, 19), ("AGG-1",)),
    correlated("C", ("CELL-3-1",), 1, (41, 42), ("CELL-3-1",)),
    correlated("D", ("CELL-1-1",), 1, (60, 61), ("CELL-1-1",)),
    correlated("false", ("CELL-3-1",), 1, (90, 90), ("CELL-3-1",)),
]
NO_LABELS = labels.Mislabels(
    labels.Rate(0, 0), dict.fromkeys(load_domain().faults, labels.Rate(1, 10)), unclear=1
)
BY_CELLS = replace(
    NO_LABELS, by_category=dict.fromkeys(load_domain().faults, labels.Rate(2, 10)), unclear=0
)
BASELINE = ms.ArmResult(
    UNSPLIT,
    {
        "INC-AB": "site_power",
        "INC-C": "backhaul",
        "INC-D": "cell_outage",
        "INC-false": "congestion",
    },
    NO_LABELS,
    BY_CELLS,
)
CANDIDATE = ms.ArmResult(
    [
        correlated("A", SITE_1, 2, (10, 19), ("SITE-1",)),
        correlated("B", ("CELL-2-1",), 1, (12, 19), ("SITE-2", "CELL-2-1")),
        correlated("C1", ("CELL-3-1",), 1, (41, 41), ("CELL-3-1",)),
        correlated("C2", ("CELL-3-1",), 1, (45, 45), ("SITE-3",)),
        correlated("E", ("CELL-1-1",), 1, (100, 101), ("CELL-1-1",)),
    ],
    {
        "INC-A": "site_power",
        "INC-B": "cell_outage",
        "INC-C1": "backhaul",
        "INC-C2": "cell_outage",
        "INC-E": "cell_outage",
    },
    NO_LABELS,
    BY_CELLS,
)


def _grade(seed: int = 1, baseline: ms.ArmResult = BASELINE) -> ms.Graded:
    return ms.grade(
        seed, 14, FAULTS, unsplit=[c.incident for c in UNSPLIT], arms=(baseline, CANDIDATE)
    )


def test_faults_are_grouped_before_splitting_and_graded_in_both_arms() -> None:
    g = _grade()
    assert g.shared == {
        "site_power": Pair(Tally(1, 0, 0, 1), Tally(1, 1, 0, 1)),
        "cell_outage": Pair(Tally(1, 0, 0, 0), Tally(1, 0, 0, 1)),  # B's root is only #2
    }
    assert g.single == {
        # C: now two incidents, the second with another label; the main one is right
        "backhaul": Pair(Tally(1, 1, 0, 1), Tally(1, 1, 1, 1, 1)),
        "cell_outage": Pair(Tally(1, 1, 0, 1), Tally(1, 0, 0, 0)),  # D: lost counts as wrong
    }
    assert g.false_incidents == (1, 0)


def test_a_baseline_that_splits_does_not_change_the_groups() -> None:
    g = _grade(baseline=CANDIDATE)
    assert g.shared.keys() == {"site_power", "cell_outage"}  # A and B, one incident unsplit
    assert all(p.baseline == p.candidate for p in (*g.shared.values(), *g.single.values()))


def test_the_main_incident_holds_most_cells_then_opened_first() -> None:
    part = correlated("0", ("CELL-1-1",), 1, (9, 11), ())
    later = correlated("1", SITE_1, 2, (12, 13), ())
    first, together = (correlated(n, SITE_1, 2, (10, 11), ()) for n in ("2", "3"))
    assert ms.main_incident(FAULTS[0], [part, later, together, first]) is first


def test_the_change_is_paired_so_equal_arms_have_no_interval() -> None:
    same = ms.estimate([(1, 2, 1, 2), (0, 3, 0, 3), (4, 5, 4, 5)])
    assert (same.baseline, same.candidate, same.change) == (0.5, 0.5, 0.0)
    assert same.change_ci == (0.0, 0.0)
    assert same.candidate_ci[0] < 0.5 < same.candidate_ci[1]  # the rate itself still varies


def test_a_steady_gain_has_a_narrow_interval_around_it() -> None:
    e = ms.estimate([(i % 5, 10, i % 5 + 2, 10) for i in range(100)])
    assert e.change == pytest.approx(0.2) and e.change_ci == pytest.approx((0.2, 0.2))


def test_each_arm_is_rated_over_its_own_total() -> None:
    e = ms.estimate([(3, 10, 1, 8)] * 5)  # two wrong incidents joined to a right one
    assert (e.baseline, e.candidate, e.change) == pytest.approx((0.3, 0.125, -0.175))


@pytest.mark.parametrize("row", [(0, 0, 1, 1), (1, 1, 0, 0)])
def test_nothing_to_rate_is_an_error(row: tuple[int, int, int, int]) -> None:
    with pytest.raises(ValueError, match="nothing to rate"):
        ms.estimate([row])


def test_the_judged_and_guarded_types_are_the_ones_milestone_15_names() -> None:
    assert ms.judged() == "site_power"
    assert ms.guarded() == ["backhaul", "cell_outage", "config_push", "link_cut"]


def _result(wrong: tuple[int, int], single: tuple[int, int] = (90, 90)) -> ms.Result:
    """100 equal schedules: `wrong` of 100 site-power incidents mislabeled, `single` of 100 single
    faults right."""
    shared = {"site_power": Pair(Tally(100, 70), Tally(100, 70))}
    alone = {"cell_outage": Pair(Tally(100, single[0]), Tally(100, single[1]))}
    said = tuple(
        replace(NO_LABELS, by_category={**NO_LABELS.by_category, "site_power": labels.Rate(w, 100)})
        for w in wrong
    )
    return ms.summarize(
        [
            ms.Graded(s, 14, shared, alone, (7, 7), (said[0], said[1]), (BY_CELLS, BY_CELLS))
            for s in range(100)
        ]
    )


@pytest.mark.parametrize(
    ("result", "bar", "kept"),
    [
        (_result((15, 10)), True, True),
        (_result((25, 12)), False, True),  # kept, the bar recorded as not met
        (_result((13, 9)), True, False),  # falls under 5 points
        (_result((15, 10), single=(90, 89)), True, True),
        (_result((15, 10), single=(90, 88)), True, False),  # a guard fails
    ],
)
def test_the_bar_and_the_keep_rule(result: ms.Result, bar: bool, kept: bool) -> None:
    assert (ms.bars(result)[0].met, ms.keep(result)) == (bar, kept)


def test_every_guard_can_fail() -> None:
    fine = _result((15, 10))
    assert [g.met for g in ms.guards(fine)] == [True] * 9
    worse = ms.Estimate(0.5, 0.5, (0.4, 1.1), 0.0, (-0.011, 0.011))
    changed = [
        *(
            replace(fine, **{name: worse})
            for name in ("shared_root", "single_root", "single_spread", "single_labeled")
        ),
        *(replace(fine, mislabels={**fine.mislabels, t: worse}) for t in ms.guarded()),
        replace(fine, false_per_day=worse),
    ]
    for i, result in enumerate(changed):
        assert [g.met for g in ms.guards(result)] == [j != i for j in range(9)]


ARM = ms.Arm(load_settings(), "8")
JOB = ms.Job(Path("data"), Path("cache"), ARM, replace(ARM, classifier="9"))


@pytest.mark.parametrize(
    ("job", "code", "earlier", "refused"),
    [
        (JOB, "abc+dirty", 0, "commit first"),
        (JOB, "abc", 1, "already read"),
        (replace(JOB, candidate=ARM), "abc", 0, "nothing to judge"),
    ],
)
def test_the_judgment_is_refused(job: ms.Job, code: str, earlier: int, refused: str) -> None:
    ms.require_judgment_allowed(JOB, code="abc", earlier=0, rerun=None)
    with pytest.raises(cli.RefusedError, match=refused):
        ms.require_judgment_allowed(job, code=code, earlier=earlier, rerun=None)


def test_the_seed_sets_never_meet() -> None:
    assert len(ms.DEVELOPMENT) == len(ms.JUDGMENT) == 160
    assert set(ms.DEVELOPMENT).isdisjoint(ms.JUDGMENT)


class _Version:
    version = "9"


@pytest.fixture
def scored_seeds(monkeypatch: pytest.MonkeyPatch, local_mlflow: None) -> list[int]:
    """`run` with the schedules, models and data stubbed; the seeds it asked for."""
    asked: list[int] = []

    def score_all(job: ms.Job, seeds: range, workers: int) -> ms.Scored:
        asked.extend(seeds)
        if job.data_dir.name == "broken":
            raise ValueError("a worker failed")
        done = [
            ms.SeedScore(_grade(s), earlier(s), OverloadCheck(3, 2, 1), f"fp-{s}") for s in seeds
        ]
        return ms.Scored(done, 1200.0)

    monkeypatch.setattr(ms, "score_all", score_all)
    monkeypatch.setattr(classification_report, "classifier_champion", lambda _client: _Version())
    monkeypatch.setattr(ms.data_prep, "require_processed_days", lambda *_: {})
    monkeypatch.setattr(ms.data_prep, "snapshot", lambda *_: "snap")
    monkeypatch.setattr(ms.tracking, "code_version", lambda: "abc")
    return asked


def test_a_development_run_is_logged_with_its_schedules(
    scored_seeds: list[int], capsys: pytest.CaptureFixture[str]
) -> None:
    assert ms.main([]) == 0
    assert scored_seeds == list(ms.DEVELOPMENT)
    out = capsys.readouterr().out
    assert "seeds 900001-900160" in out and "SYNTHETIC" in out
    assert "| Root #1, isolated | >= 85% | 160/320 (50.0%) | **no** |" in out  # pooled bars
    assert "| **overall** | 320 | 0 -> 160 | 0 -> 0 | 160 -> 320 | 0 -> 0 |" in out
    both_rules = "320/1600 (20.0%) | 160/1600 (10.0%)"
    assert f"| backhaul | {both_rules} | {both_rules} |" in out
    assert "| Unclear | 0 | 160 | 0 | 160 |" in out
    assert "as defined: 320/480" in out and "normal traffic: 160" in out
    (run,) = mlflow.search_runs(experiment_names=[ms.EXPERIMENT], output_format="list")
    assert run.data.tags["role"] == "development"
    assert run.data.metrics["unclear.candidate"] == 160
    assert run.data.metrics["overload.over_limit"] == 160
    assert run.data.metrics["shared.root_first.candidate"] == 0.5
    schedules = mlflow.artifacts.load_dict(f"{run.info.artifact_uri}/schedules.json")
    assert schedules["900001"] == "fp-900001"


def test_a_bad_worker_count_does_not_use_up_the_judgment(scored_seeds: list[int]) -> None:
    with pytest.raises(SystemExit):
        ms.main(["--judgment", "--workers", "0"])
    val = splits.Split.VALIDATION
    assert final_eval.earlier_runs(val, experiment=ms.EXPERIMENT, role=ms.JUDGMENT_ROLE) == 0


def test_a_failed_judgment_still_counts_as_the_one_read(
    scored_seeds: list[int], capsys: pytest.CaptureFixture[str]
) -> None:
    # An earlier milestone's judgment: other schedules, not a read of these.
    with tracking.start_run(ms.EXPERIMENT, run_name="earlier"):
        mlflow.set_tags({"role": "judgment-m14", "split": str(splits.Split.VALIDATION)})
    assert ms.main(["--judgment", "--data-dir", "broken"]) == 1
    assert scored_seeds == list(ms.JUDGMENT)
    val = splits.Split.VALIDATION
    assert final_eval.earlier_runs(val, experiment=ms.EXPERIMENT, role=ms.JUDGMENT_ROLE) == 1
    assert ms.main(["--judgment"]) == cli.REFUSED
    assert len(scored_seeds) == 160  # nothing read again
    assert ms.main(["--judgment", "--rerun", "crashed before scoring"]) == 0
    assert "- Rerun: crashed before scoring" in capsys.readouterr().out
    (rerun, *_) = mlflow.search_runs(experiment_names=[ms.EXPERIMENT], output_format="list")
    assert rerun.data.tags["rerun_reason"] == "crashed before scoring"


def test_a_rerun_still_needs_a_clean_commit_and_the_judgment() -> None:
    with pytest.raises(cli.RefusedError, match="commit first"):
        ms.require_judgment_allowed(JOB, code="abc+dirty", earlier=1, rerun="why")
    with pytest.raises(SystemExit):
        ms.main(["--rerun", "why"])
