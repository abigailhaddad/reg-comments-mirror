"""2026-12-14: a tranche checkpointed once must be checkpointed again when later pulls land in it."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scripts"))
from checkpoint_rules import checkpoint_tag, has_unapplied, should_checkpoint  # noqa: E402

DONE_TAGS = ["tranche0_2025-2026", "tranche10_2005-2006"]


def test_new_tranche_is_checkpointed():
    assert should_checkpoint(1, DONE_TAGS, ["EPA_2024-01"], set(), {"EPA_2024-01"})


def test_done_tranche_with_nothing_new_is_left_alone():
    assert not should_checkpoint(0, DONE_TAGS, ["EPA_2026-06"], {"EPA_2026-06"}, set())


def test_done_tranche_with_a_later_pull_is_checkpointed_again():
    # the real case: EPA_2026-06 and FAA_2026-03 pulled after tranche 0 was applied
    keys = ["EPA_2026-06", "FAA_2026-03", "AAA_2026-01"]
    assert should_checkpoint(0, DONE_TAGS, keys, {"AAA_2026-01"}, {"EPA_2026-06", "FAA_2026-03"})


def test_tranche_numbers_are_not_matched_by_prefix():
    # tranche1 must not count as done because tranche10 is
    assert should_checkpoint(1, DONE_TAGS, ["EPA_2024-01"], set(), {"EPA_2024-01"})


def test_unapplied_ignores_keys_not_pulled():
    assert not has_unapplied(["EPA_2026-06"], set(), set())


def test_repeat_checkpoint_gets_a_run_suffix_and_first_one_does_not():
    assert checkpoint_tag(0, [2025, 2026], DONE_TAGS, 16) == "tranche0_2025-2026_r16"
    assert checkpoint_tag(1, [2023, 2024], DONE_TAGS, 16) == "tranche1_2023-2024"
