"""Compare expected IDs with IDs found at the destination.

Equal counts are not proof. Expected A, B, C with actual A, B, X has
three of each, but C is missing and X is unexpected.
Duplicates matter, so IDs are compared with their counts.
"""
from collections import Counter


def compare_ids(expected, actual):
    exp, act = Counter(expected), Counter(actual)
    missing = sorted(i for i in exp if act[i] < exp[i])
    unexpected = sorted(i for i in act if i not in exp)
    extra_copies = sorted(i for i in act if i in exp and act[i] > exp[i])
    ok = not (missing or unexpected or extra_copies)
    return {
        "status": "verified" if ok else "unverified",
        "reason": "ids_match" if ok else "id_mismatch",
        "count_match": sum(exp.values()) == sum(act.values()),
        "missing_ids": missing,
        "unexpected_ids": unexpected,
        "extra_copies": extra_copies,
    }
