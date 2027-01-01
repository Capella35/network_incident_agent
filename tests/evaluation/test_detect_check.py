"""The parity check's pure parts (milestone 2, step 9): the replay plan, the alarm comparison,
the report, the wait for the job. The check itself runs against the stack (`make detect-check`)."""

from __future__ import annotations

import json
from datetime import date, timedelta
from pathlib import Path

import pytest

from common import telemetry
from evaluation import detect_check as dc
from tests.factories import ALARM_AT, CHECK_DAY, alarm_frame, alarm_message, check_report


def test_history_from_an_earlier_split_is_replayed_clean() -> None:
    day = date(2013, 12, 3)  # the second validation day
    history = [day - timedelta(days=i) for i in range(7, 0, -1)]
    p = dc.plan(day, history)
    assert p.clean == [date(2013, 11, d) for d in range(26, 31)] + [date(2013, 12, 1)]
    assert p.injected == [date(2013, 12, 2), day]
    first_day = date(2013, 12, 2)  # the first validation day: all its history is training
    first = dc.plan(first_day, [first_day - timedelta(days=i) for i in range(7, 0, -1)])
    assert (len(first.clean), first.injected) == (7, [first_day])


def test_identical_alarm_sets_have_no_differences() -> None:
    a = alarm_frame(alarm_message(), alarm_message(at=ALARM_AT + timedelta(minutes=10)))
    assert dc.compare(a, a.reverse()) == []


def test_every_kind_of_difference_is_listed() -> None:
    same = alarm_message()
    later = ALARM_AT + timedelta(minutes=10)
    streamed = alarm_frame(same, alarm_message(at=later, score=3.5), alarm_message(run="only-s"))
    offline = alarm_frame(
        same.model_copy(update={"kpis": ("traffic_sms",)}),
        alarm_message(at=later, score=3.5 + 1e-15),
        alarm_message(run="only-o"),
    )
    diffs = dc.compare(streamed, offline)
    assert len(diffs) == 4
    assert sum(d.startswith("only streamed") for d in diffs) == 1
    assert sum(d.startswith("only offline") for d in diffs) == 1
    assert any(f"score 3.5 vs {3.5 + 1e-15!r}" in d for d in diffs)  # exact, no tolerance
    assert any("kpis ['traffic_internet', 'load_ratio'] vs ['traffic_sms']" in d for d in diffs)


def test_render_states_the_verdict() -> None:
    r = check_report([])
    assert "MATCH" in dc.render(r)
    assert "SYNTHETIC" in dc.render(r)
    assert dc.render(r).endswith(r.validation_report)
    assert r.validation_report.startswith(f"# Validation report, {CHECK_DAY}")
    many = [f"d{i}" for i in range(dc.SHOWN + 3)]
    text = dc.render(check_report(many))
    assert f"MISMATCH ({dc.SHOWN + 3} differences)" in text
    assert "… 3 more" in text


def test_stored_row_holds_totals_and_the_verdict() -> None:
    assert dc.report_row(check_report([])) == {
        "replay_run_id": "detect-check-x",
        "day": CHECK_DAY,
        "detector_version": "detector/1",
        "faults": 4,
        "unobservable": 1,
        "detected": 2,
        "delay_median": 1,
        "delay_low": 0,
        "delay_high": None,
        "incidents": 3,
        "false_incidents": 1,
        "parity": True,
    }
    assert dc.report_row(check_report(["only streamed: x"]))["parity"] is False


def write_batch(checkpoint: Path, batch: int, offsets: dict[str, int], *, done: bool) -> None:
    """A Spark offset-log entry (version line, metadata line, source offsets) and its commit."""
    (checkpoint / "offsets").mkdir(parents=True, exist_ok=True)
    (checkpoint / "commits").mkdir(exist_ok=True)
    source = json.dumps({telemetry.TOPIC_RAW: offsets})
    (checkpoint / "offsets" / str(batch)).write_text(f'v1\n{{"batchWatermarkMs":0}}\n{source}\n')
    if done:
        (checkpoint / "commits" / str(batch)).write_text('v1\n{"nextBatchWatermarkMs":0}\n')


def test_committed_offsets_are_those_of_the_last_committed_batch(tmp_path: Path) -> None:
    assert dc.committed_offsets(tmp_path) == {}
    write_batch(tmp_path, 9, {"0": 90, "1": 91}, done=True)
    write_batch(tmp_path, 10, {"0": 100, "1": 101}, done=True)
    write_batch(tmp_path, 11, {"0": 110, "1": 111}, done=False)  # still running
    assert dc.committed_offsets(tmp_path) == {0: 100, 1: 101}


def test_the_check_waits_until_the_job_committed_past_the_replay(tmp_path: Path) -> None:
    write_batch(tmp_path, 0, {"0": 50, "1": 60}, done=True)
    dc.wait_for_stream(tmp_path, {0: 50, 1: 60}, timeout_s=0)
    with pytest.raises(dc.CheckError, match="15 messages behind"):
        dc.wait_for_stream(tmp_path, {0: 55, 1: 70}, timeout_s=0)


def test_a_history_with_an_unprocessed_day_is_refused() -> None:
    day = date(2013, 12, 3)
    history = [day - timedelta(days=i) for i in (7, 6, 5, 3, 2, 1)]  # day - 4 not processed
    with pytest.raises(dc.CheckError, match="unprocessed day"):
        dc.plan(day, history)


class _Version:
    def __init__(self, version: str) -> None:
        self.version = version


@pytest.fixture
def pinned_job(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A job checkpoint pinned to detector/1 while the champion has moved on to detector/2;
    `tracking.load_version` records what it was asked to load."""
    from models import tracking

    checkpoint = tmp_path / "detector"
    dc.job.pin_version(dc.job.version_marker(checkpoint), f"detector/1 {dc.job.STATE_LAYOUT}")
    monkeypatch.setattr(tracking, "champion", lambda _client: _Version("2"))
    monkeypatch.setattr(tracking, "load_version", lambda _c, v, *, cache: f"package {v}")
    monkeypatch.setattr(dc.scoring.Scorer, "of", lambda loaded, model: (loaded, model))
    return checkpoint


def test_the_check_scores_with_the_version_the_job_pinned(
    pinned_job: Path, caplog: pytest.LogCaptureFixture
) -> None:
    assert dc.job_scorer(None, pinned_job, Path()) == ("package 1", "detector")  # type: ignore[arg-type,comparison-overlap]
    assert "job runs detector/1, champion is detector/2" in caplog.text


def test_a_pinned_version_that_cannot_be_loaded_is_refused_naming_both(
    pinned_job: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from mlflow.exceptions import MlflowException

    from models import tracking

    def gone(*_a: object, **_kw: object) -> None:
        raise MlflowException("version 1 not found")

    monkeypatch.setattr(tracking, "load_version", gone)
    with pytest.raises(
        dc.CheckError, match=r"job runs detector/1, champion is detector/2: .*not found"
    ):
        dc.job_scorer(None, pinned_job, Path())  # type: ignore[arg-type]


def test_a_checkpoint_with_no_pinned_version_is_refused(tmp_path: Path) -> None:
    with pytest.raises(dc.CheckError, match="no detector version pinned"):
        dc.job_scorer(None, tmp_path / "detector", Path())  # type: ignore[arg-type]


TEST_DAY = date(2013, 12, 17)


def test_a_test_day_is_replayed_only_with_final_eval() -> None:
    with pytest.raises(ValueError, match="only validation days"):
        dc.replay_day(Path(), Path(), TEST_DAY, None, prefix="p", timeout_s=0)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="only test days"):
        dc.replay_day(Path(), Path(), CHECK_DAY, None, prefix="p", timeout_s=0, final_eval=True)  # type: ignore[arg-type]


def test_a_final_eval_replay_injects_only_the_test_days_with_the_flag(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[tuple[list[date], bool, bool]] = []

    def fake_replay(
        *args: object, inject: bool, final_eval: bool = False, pacer: object = None
    ) -> int:
        days = args[2]
        assert isinstance(days, list)
        calls.append((days, inject, final_eval))
        return 1

    history = [TEST_DAY - timedelta(days=i) for i in (3, 2, 1)]  # 12-14, 12-15 validation; 12-16
    monkeypatch.setattr(dc.offline, "history_days", lambda *_a: history)
    monkeypatch.setattr(dc.replay, "kafka_config", lambda _s: {})
    monkeypatch.setattr(dc.kafka, "bootstrap_servers", lambda: "")
    monkeypatch.setattr(dc, "_send_days", fake_replay)
    monkeypatch.setattr(dc.job, "topic_end_offsets", dict)
    monkeypatch.setattr(dc, "wait_for_stream", lambda *_a: None)
    run = dc.replay_day(Path(), Path(), TEST_DAY, None, prefix="p", timeout_s=0, final_eval=True)  # type: ignore[arg-type]
    assert run.startswith("p-2013-12-17-")
    assert calls == [(history[:2], False, False), ([history[2], TEST_DAY], True, True)]
