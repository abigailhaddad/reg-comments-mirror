"""When repair.py checkpoints a tranche, and what the checkpoint is called.

2026-12-14: tranches 0 and 10 were already checkpointed when three more agency-months
(EPA 2026-06, FAA 2026-03, HUD 2005-02) turned up different and were pulled. The old
rule ("never checkpoint a tranche twice") left them pulled-but-unapplied forever, and
every run exited 1 with "NO PROGRESS this run while work remains".
"""


def has_unapplied(keys, done, pending):
    """Pulled agency-months of this tranche that no checkpoint has applied yet."""
    return any(k in pending and k not in done for k in keys)


def should_checkpoint(t, tranches_done, keys, done, pending):
    """First checkpoint of a tranche, or a later one for keys pulled after it."""
    already = f"tranche{t}" in [x.split("_")[0] for x in tranches_done]
    return (not already) or has_unapplied(keys, done, pending)


def checkpoint_tag(t, years, tranches_done, run):
    """tranche<t>_<first>-<last>; a repeat checkpoint adds _r<run> so the earlier one's reports are kept."""
    tag = f"tranche{t}_{years[0]}-{years[-1]}"
    return f"{tag}_r{run}" if tag in tranches_done else tag
