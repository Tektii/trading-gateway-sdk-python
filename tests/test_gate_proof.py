"""Throwaway: proves the CI gate goes red. Never merge."""


def test_gate_goes_red() -> None:
    raise AssertionError("deliberate failure to prove the CI gate blocks")
