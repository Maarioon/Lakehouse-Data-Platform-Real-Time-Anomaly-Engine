from lake.anomaly import Detector
from lake.silver import to_silver


def test_dedup_keeps_latest_and_rejects_bad_rows():
    bronze = [{"event_id": "a", "device": "d", "value": "1.5", "event_time": 1},
              {"event_id": "a", "device": "d", "value": 2, "event_time": 5},
              {"event_id": "b", "device": "d", "value": "x", "event_time": 2},
              {"event_id": "c", "device": "d", "event_time": 3}]
    rows, rej = to_silver(bronze)
    assert [(r["event_id"], r["value"]) for r in rows] == [("a", 2.0)]
    assert {r["reason"] for r in rej} == {"bad type for value", "missing field value"}


def test_detector_flags_spike_not_normal_noise():
    d = Detector(min_samples=10)
    flags = [d.observe("dev1", 20 + (i % 3) * 0.1) for i in range(30)]
    assert not any(flags)
    assert d.observe("dev1", 95.0)
    assert not d.observe("dev1", 20.1)       # baseline unaffected by the spike


def test_no_flag_before_min_samples():
    d = Detector(min_samples=10)
    assert not any(d.observe("k", v) for v in (1, 100, 1, 100))
