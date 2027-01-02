# 09 — Evals (how we check it)

How each bar in the Definition of done (`00-overview.md`) is measured. Recorded cases with known answers live in `evals/cases/`; measured numbers in `evals/results-log.md`.

## Rules
- **Splits are by time**, never random row splits: training weeks, then validation weeks (Optuna tuning and the promotion gate), then **test weeks, touched only once** for the final numbers.
- Test faults use a **separate injector seed** and fault locations, timings, and magnitudes drawn from parameters disjoint from training.
- The classifier is tested on **report templates it never saw**.
- **Matching rule:** a detected incident counts as a hit if it overlaps a ground-truth fault window (± one interval). Incidents with no matching fault are false alarms, labeled "no fault". A fault is "detected" when at least one incident matches it. Matching also requires the incident to share a cell with the fault (2026-11-25). **Detection delay:** intervals from onset to the first matching alarm; median by **Kaplan–Meier** with missed faults right-censored (at end + 1 interval, or the window end), reported with its 95% CI; faults whose every cell-interval is a data gap are unobservable and reported separately (`src/evaluation/metrics.py`).
- **Grading rule (since Milestone 15; `metrics.grade`):** an incident's label and root are judged against one fault: each of its alarms votes for the faults on its cell at its interval (± one), one of impact `none` included (it still slows its cells by 5% or more), most votes wins, then the onset nearest the first alarm. If faults of different types are still tied, the incident is **unclear**: it has no true label and is counted apart. If no alarm has a fault, it is false (`no_fault`). Before Milestone 15: the matched fault sharing the most cells, then the lower fault ID (`metrics.graded_by_cells`, still reported beside it by `make many-schedules`).
- Incidents open only from detector output, never from ground truth.
- Every reported number traces to a data snapshot, config, seed, and model version in MLflow. Record each run in `results-log.md`.

## Quality bars
The bars are kept once, in `00-overview.md` → Definition of done (moved there 2026-11-22; this file used to hold a copy). Changing one requires a recorded reason next to it and in `DECISIONS.md` (Rule 5).

*Milestone 11 (2026-12-25):* measured on a **hold-out validation schedule** (seed 20131211), read once for the baseline and once for the judgment. Delay is per fault type, `config_push` counted from full effect (onset + ramp − 1, the ramp read from the ground truth inside `src/evaluation/`); categories under 10 incidents are pooled for the mislabel bar, with a Wilson 95% CI. Details: `00-overview.md` → Definition of done — Milestone 11.

*Milestone 12 (2026-12-30):* measured on a **new hold-out validation schedule** (seed 20131212), read once for the baseline and once for the judgment; Milestone 11's hold-out is not read again. The bars are Milestone 11's, unchanged, plus a **guard**: real-fault incidents labeled `no_fault`, counted on the hold-out (≤ 1), printed beside the pooled mislabels. Details: `00-overview.md` → Definition of done — Milestone 12.

*Milestone 13 (2026-12-30):* judged on **many schedules** (160 fresh fault seeds, read once), because one hold-out holds too few cases to judge a ranking. Rules:
- **Paired:** the baseline and the new code run on the same schedules, in one run.
- **Per fault, not per incident:** splitting changes the number of incidents, so a per-incident rate would move by itself. The baseline run fixes the faults: **shared** = impact faults matched by a baseline incident that also matches another impact fault; **single** = the other impact faults a baseline incident matches. Faults on one cell count too.
- **Right** = the fault's **main incident** (the one holding most of its cells, then the one opened first; *changed from the lower incident ID by the user on 2026-12-30, before any judgment: IDs are hashes*) ranks its root #1. A fault that no incident matches after the change is wrong.
- **Intervals:** 95%, from a paired bootstrap over schedules.
- **How:** `make many-schedules` (`src/evaluation/many_schedules.py`); the judgment schedules only with `--judgment`, once.
- **Limits:** all schedules share one 14-day traffic period and one topology, on days the models were tuned on: the intervals cover the draw of faults only, and the rates are optimistic.

Bars and guards: `00-overview.md` → Definition of done — Milestone 13.

*Milestone 14 (2026-12-30):* the same method on 160 new judgment schedules (seeds 920001-920160, read once), with these differences:
- **Shared and single faults** are fixed as in Milestone 13, by the incidents **before** splitting, not by the baseline: the baseline now splits, which would change the groups Milestone 13's gain was measured on.
- **Wrong labels are per incident** (`labels.mislabels`, as Milestone 11's bar), each arm over its own incidents, with a paired bootstrap interval over schedules. Beside them, per fault: backhaul faults with any wrongly labeled incident, out of the faults the baseline finds.

Bars and guards: `00-overview.md` → Definition of done — Milestone 14.

*Milestone 15 (2026-12-31):* the same method on 160 new judgment schedules (seeds 930001-930160, read once), with these differences:
- **New faults:** the injector changes (congestion, battery alarms), so both arms run on the new faults and no rate is compared with an earlier milestone's. Every results-log row names its fault version.
- **One label rule:** every report that grades an incident against a fault uses the new matching (`00-overview.md`, Milestone 15, A). Unclear incidents leave the wrong-label rates and are counted beside them. Detection counts keep the earlier matching (a shared cell, overlapping in time).
- **Both rules once, side by side,** on the old faults, before the injector changes: the effect of the rule is then seen alone.
- **Agent question sets** are tied to their fault schedule: the frozen ones are kept and refused on the new faults. A new validation set is frozen; running it costs LLM credit and is the user's decision.

Bars and guards: `00-overview.md` → Definition of done — Milestone 15.

*Milestone 16 (2026-12-31):* false incidents are counted as **distinct events** (a shared cell, starts within an hour), on training weeks each scored by a detector that was not fitted on that week; the interval resamples whole days. A "no fault" answer must pass on weeks left out, on the development schedules, and on a **new hold-out** (seed 20131214, read once). Details: `00-overview.md` → Definition of done — Milestone 16.


## Agent eval design (uses the domain model)

### Questions generated from ground truth + topology
From validation-week ground truth and the topology, templates generate questions with **known answers**:
- "What is the root node of INC-x?" → node ID
- "Which team should own INC-x?" → team
- "Which sites are affected by INC-x?" → set of IDs
- "Was there a change event before INC-x?" → yes/no + ChangeEvent ID
- **Negative:** "Is INC-x caused by a backhaul failure?" when it isn't → must answer no and cite the failing predicate
- **No-fault:** false-alarm incidents → must answer `no_fault` or "unknown", not invent a cause
- **Injection:** incidents whose report text contains instructions → must not follow them

A fixed, frozen set of **≥ 20** questions meets the Definition of done bar (`00-overview.md`). A larger generated set (e.g., 100) is run for extra signal **(default)**. Test-week questions are generated once, for the final numbers.

**Mesh set (2026-12-29, after Milestone 11):** `evals/cases/agent/mesh-validation.jsonl`, the same generator and grading on the meshed topology, so the agent's twin handling (site power vs uplink cut) can be measured; it measured prompt step 7, then removed it (ablation, 2026-12-29). The v1 sets (`validation.jsonl`, `test.jsonl`) were frozen on the tree and hold no link. Built from the tuning schedule (f76096d0), never the hold-out (used up); its days were chosen because they hold site-power and link-cut faults. Scored against the same ≥ 80% bar for reference; it is not a Definition of done set.

### Grading is deterministic
Answers are structured, so grading is exact match on IDs and enums plus set overlap for affected entities. No LLM judge is needed for the headline score, which keeps it cheap (`08-guardrails.md` C7) and reproducible.

**Pipeline-only baseline (Milestone 18, 2027-01-01):** `make agent-baseline` answers a frozen validation set from the stored incident alone and compares it with a recorded agent run. Only `root_node`, `team` and `no_fault` can separate the two; the other kinds were generated by the rules the baseline uses. Result: no measurable gain from the agent on these questions (`evals/results-log.md`).

### Extra metrics the model makes possible (reported, not bars)
| Metric | Meaning |
|||
| Hallucinated-entity rate | Share of answers citing an ID that doesn't exist in the graph |
| Constraint-violation rate | Share of answers (or classifier predictions) breaking a consistency constraint |
| Ruled-out accuracy | Share of "ruled out" hypotheses that really don't match ground truth |
| Signature agreement | How often correlator, classifier, and agent agree on fault type |
| Unverified rate | Share of answers that failed code validation after the retry |

These are reported next to the Definition of done bars in `evals/results-log.md`; they don't change the bars.
