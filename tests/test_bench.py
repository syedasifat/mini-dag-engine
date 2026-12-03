import pytest

from bench.report import RunResult, cell, replace_readme_table
from bench.run import decide_end
from bench.scenarios import SCENARIOS


def make_result(**kw) -> RunResult:
    base = dict(
        overlapping=0,
        stuck=0,
        stale_completions=0,
        wrong_order_starts=0,
        wrong_values=0,
        executions_per_task=1.0,
        dag_latency_s=1.0,
        hop_p50_ms=1.0,
        queries_per_task=5.0,
        rows_read_per_task=3.0,
        seconds=2.0,
        end="done",
    )
    base.update(kw)
    return RunResult(**base)


def test_cell_marks_a_stalled_run():
    r = make_result(stuck=37, end="stalled")
    assert cell(r, "stuck") == "37 (stalled)"


def test_cell_marks_a_timed_out_run():
    assert cell(make_result(end="timed out"), "overlapping") == "0 (timed out)"


def test_replace_readme_table_needs_markers():
    with pytest.raises(ValueError, match="markers"):
        replace_readme_table("# no table", [])


def test_replace_readme_table_rewrites_only_the_block():
    text = "intro\n<!-- results:start -->\nold\n<!-- results:end -->\noutro\n"
    out = replace_readme_table(text, [])
    assert out.startswith("intro\n") and out.endswith("outro\n") and "old" not in out


def test_replace_readme_table_writes_one_row_for_each_measure():
    text = "<!-- results:start -->\n<!-- results:end -->\n"
    s = SCENARIOS[0]
    out = replace_readme_table(text, [(s, make_result(overlapping=7), make_result())])
    assert out.count(s.switch) == len(s.measures)
    assert "| 7 |" in out


def test_every_scenario_turns_on_only_the_other_fixes():
    for s in SCENARIOS:
        assert s.switch not in s.base
    assert len(SCENARIOS) == 5


def test_decide_end():
    assert decide_end(10, 10, 1.0, 0.0, faults_left=3, paused=1) == "done"
    assert decide_end(5, 10, 3.0, 0.0, faults_left=0, paused=0) is None
    assert decide_end(5, 10, 5.0, 0.0, faults_left=0, paused=0) == "stalled"
    assert decide_end(5, 10, 9.0, 0.0, faults_left=1, paused=0) is None
    assert decide_end(5, 10, 9.0, 0.0, faults_left=0, paused=1) is None
    assert decide_end(5, 10, 60.0, 59.0, faults_left=0, paused=1) == "timed out"
