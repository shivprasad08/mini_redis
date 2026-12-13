"""P3 known items: one deterministic test per suspected defect.

A confirmed defect is ``xfail(strict=True)``: the test states the behavior the system
should have, so it starts passing (and the strict xfail fails the run) when the defect
is fixed. Characterization tests without an xfail pin behavior that is expected by
design. See docs/chaos/baseline_report.md for the analysis of each item.
"""
