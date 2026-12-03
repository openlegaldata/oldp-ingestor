import json

import pytest

from oldp_ingestor.providers.delivered import DeliveredSet, NullDeliveredSet


def test_add_contains_and_reload(tmp_path):
    s = DeliveredSet(str(tmp_path / "state"), "sn-ovg")
    assert "u1" not in s and len(s) == 0
    s.add("u1")
    s.add("u1")  # known: no-op
    s.add("")  # empty: ignored
    assert "u1" in s and len(s) == 1

    path = tmp_path / "state" / "delivered_sn-ovg.json"
    assert list(json.loads(path.read_text())) == ["u1"]
    assert "u1" in DeliveredSet(str(tmp_path / "state"), "sn-ovg")


def test_corrupt_or_wrong_type_file_starts_empty(tmp_path):
    (tmp_path / "delivered_a.json").write_text("{not json")
    (tmp_path / "delivered_b.json").write_text("[1, 2]")
    assert len(DeliveredSet(str(tmp_path), "a")) == 0
    assert len(DeliveredSet(str(tmp_path), "b")) == 0


def test_requires_state_dir_and_provider(tmp_path):
    with pytest.raises(ValueError):
        DeliveredSet("", "x")
    with pytest.raises(ValueError):
        DeliveredSet(str(tmp_path), "")


def test_null_set():
    s = NullDeliveredSet()
    s.add("u1")
    assert "u1" not in s and len(s) == 0
