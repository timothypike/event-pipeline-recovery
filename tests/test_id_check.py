from pipeline.id_check import compare_ids


def test_same_total_wrong_ids_is_refused():
    r = compare_ids(["A", "B", "C"], ["A", "B", "X"])
    assert r["count_match"] is True
    assert r["status"] == "unverified"
    assert r["missing_ids"] == ["C"]
    assert r["unexpected_ids"] == ["X"]


def test_exact_match_is_verified():
    assert compare_ids(["A", "B"], ["B", "A"])["status"] == "verified"


def test_missing_output_is_refused():
    r = compare_ids(["A", "B", "C"], ["A", "B"])
    assert r["status"] == "unverified" and r["missing_ids"] == ["C"]


def test_equal_sets_different_multiplicities():
    r = compare_ids(["A", "A", "B"], ["A", "B", "B"])
    assert r["status"] == "unverified"
    assert r["missing_ids"] == ["A"]
    assert r["unexpected_ids"] == []
    assert r["extra_copies"] == ["B"]


def test_same_ids_in_any_order():
    assert compare_ids(["A", "A", "B"], ["B", "A", "A"])["status"] == "verified"


def test_extra_duplicate_is_refused():
    r = compare_ids(["A", "B"], ["A", "B", "B"])
    assert r["status"] == "unverified" and r["extra_copies"] == ["B"]
