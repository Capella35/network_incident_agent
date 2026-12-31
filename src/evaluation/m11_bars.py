"""The two Milestone 11 bars that differ from Milestone 10's (specs/00-overview.md, "Definition
of done — Milestone 11"; set before any Milestone 11 code, Rule 5). The other bars are
Milestone 10's (`mesh_bars`).

- **KM delay per fault type**, impact faults: counted from **full effect**, the interval a
  SYNTHETIC fault's ramp reaches its whole effect (onset + ramp - 1; ramp 1 = onset), so a
  config push is not judged on intervals where it is invisible by design. The delay from onset
  is printed beside it.
- **Mislabels**: <= 10% per true category with at least `MIN_CATEGORY` incidents; the smaller
  categories pooled (with a Wilson 95% interval), <= 10% on the pool.

The ramp comes from the ground truth (Rule 6: this package only).
"""

from __future__ import annotations

import dataclasses
import math
from collections import defaultdict
from collections.abc import Sequence

from evaluation import labels, metrics, report
from evaluation.ground_truth import Fault
from evaluation.mesh_bars import IMPACTS, MAX_DELAY, Bar, bar_table

MIN_CATEGORY = 10  # incidents: a category judged alone; smaller ones are pooled
MAX_MISLABELS = 0.10
_Z95 = 1.959964  # the normal quantile for a two-sided 95% interval


@dataclasses.dataclass(frozen=True)
class TypeDelay:
    """One fault type's impact faults: KM delay from onset and from full effect."""

    onset: metrics.Summary
    full_effect: metrics.Summary


def from_full_effect(o: metrics.FaultOutcome, ramp_up: int) -> metrics.FaultOutcome:
    """`o` with its delay (or censoring time) counted from the interval of full effect; a
    detection during the ramp counts as 0."""
    return dataclasses.replace(o, time=max(0, o.time - ramp_up))


def delay_by_type(
    outcomes: Sequence[metrics.FaultOutcome], faults: Sequence[Fault]
) -> dict[str, TypeDelay]:
    """Per fault type, over its impact faults (`mesh_bars.IMPACTS`)."""
    by_id = {f.fault_id: f for f in faults}
    onset: dict[str, list[metrics.FaultOutcome]] = defaultdict(list)
    full: dict[str, list[metrics.FaultOutcome]] = defaultdict(list)
    for o in outcomes:
        f = by_id[o.fault_id]
        if f.impact in IMPACTS:
            onset[o.fault_type].append(o)
            full[o.fault_type].append(from_full_effect(o, f.ramp_up))
    return {
        t: TypeDelay(metrics.summarize(onset[t]), metrics.summarize(full[t])) for t in sorted(onset)
    }


def delay_bars(by_type: dict[str, TypeDelay]) -> list[Bar]:
    return [
        Bar(
            f"KM delay from full effect, {t}",
            f"<= {MAX_DELAY}",
            f"{report.delay_text(d.full_effect.delay)} (from onset "
            f"{report.delay_text(d.onset.delay)}; "
            f"{d.onset.detected}/{d.onset.observable} detected)",
            _delay_met(d.full_effect),
        )
        for t, d in by_type.items()
    ]


def _delay_met(s: metrics.Summary) -> bool | None:
    """A median never reached (fewer than half caught) is not met; no observable fault: n/a."""
    if s.delay.value is not None:
        return s.delay.value <= MAX_DELAY
    return False if s.observable else None


def wilson(wrong: int, total: int) -> tuple[float, float]:
    """The Wilson score 95% interval of `wrong / total` (total > 0)."""
    p, z2 = wrong / total, _Z95 * _Z95
    centre = (p + z2 / (2 * total)) / (1 + z2 / total)
    half = _Z95 * math.sqrt(p * (1 - p) / total + z2 / (4 * total * total)) / (1 + z2 / total)
    return max(0.0, centre - half), min(1.0, centre + half)


def pooled(m: labels.Mislabels) -> tuple[dict[str, labels.Rate], labels.Rate, tuple[str, ...]]:
    """The categories judged alone, the pool of the others with incidents, and the pool's
    categories."""
    alone = {c: r for c, r in m.by_category.items() if r.total >= MIN_CATEGORY}
    small = tuple(c for c, r in m.by_category.items() if 0 < r.total < MIN_CATEGORY)
    pool = labels.Rate(
        sum(m.by_category[c].wrong for c in small), sum(m.by_category[c].total for c in small)
    )
    return alone, pool, small


def mislabel_bars(m: labels.Mislabels) -> list[Bar]:
    alone, pool, small = pooled(m)
    bars = [_mislabel_bar(f"Mislabels, {c}", r, "") for c, r in alone.items()]
    if pool.total:
        lo, hi = wilson(pool.wrong, pool.total)
        ci = f", 95% CI {lo:.1%}-{hi:.1%}"
        bars.append(_mislabel_bar(f"Mislabels, pooled ({', '.join(small)})", pool, ci))
    return bars


def _mislabel_bar(name: str, r: labels.Rate, extra: str) -> Bar:
    return Bar(
        name,
        f"<= {MAX_MISLABELS:.0%}",
        r.text() + extra,
        None if r.rate is None else r.rate <= MAX_MISLABELS,
    )


def render(title: str, bars: Sequence[Bar]) -> list[str]:
    return [f"## {title}", "", *bar_table(bars)]


def delay_metrics(by_type: dict[str, TypeDelay]) -> dict[str, float]:
    return {
        f"m11.delay_full_effect.{t}": float(d.full_effect.delay.value)
        for t, d in by_type.items()
        if d.full_effect.delay.value is not None
    }


def mislabel_metrics(m: labels.Mislabels) -> dict[str, float]:
    _, pool, _ = pooled(m)
    return {
        "m11.mislabels.pool.wrong": float(pool.wrong),
        "m11.mislabels.pool.total": float(pool.total),
    }
