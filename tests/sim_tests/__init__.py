"""
Simulation tests for A1Soft IOC.

The real IOC and Ophyd device run against a fake GATE TCP server (fake_gate.py)
on loopback, so acquisition, file writing and safety handling can be checked end to
end without LabView or detector hardware. Run them in their own pytest process:
``pytest tests/sim_tests``.
"""
