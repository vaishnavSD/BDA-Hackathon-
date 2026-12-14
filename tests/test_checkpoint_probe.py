from unittest.mock import Mock

import pytest

import checkpoint_probe as cp


def test_hole_cannot_be_hidden_by_extra_id():
    client = Mock()
    client.bitcount.return_value = 8
    client.bitpos.return_value = 3
    assert not cp.ledger_complete(client, "run:seen", 8)
    client.bitpos.return_value = 8
    assert cp.ledger_complete(client, "run:seen", 8)


@pytest.mark.parametrize("eps,expected", [(999, False), (1000, True)])
def test_checkpoint_uses_deltas_and_full_window(eps, expected):
    probe = cp.Probe(1000)
    client = Mock()
    for second in range(30, 331, 10):
        client.get.return_value = 500000 + eps * second
        if second < 330:
            assert probe.window is None
        probe.tick(second, client, "run:processed", 500000 + 1100 * second)
    result = {"pass": True}
    probe.finish(result)
    assert result["pass"] is expected


@pytest.mark.parametrize("all_seen,progress,expected", [
    (False, True, False), (True, False, False), (True, True, True)
])
def test_final_requires_progress_and_complete_ledger(monkeypatch, all_seen, progress, expected):
    monkeypatch.setattr(cp, "worker", lambda: ("worker", "before"))
    monkeypatch.setattr(cp, "restart_worker", lambda before: {"verified_utc": "2020"})
    probe = cp.Probe(5000)
    client = Mock()
    for second in range(30, 661, 10):
        client.get.return_value = 5000 * (second if progress else min(second, 630))
        probe.tick(second, client, "run:processed", 5300 * second)
        if second < 630:
            assert probe.future is None
    probe.future.result()["verified_utc"] = probe.samples[60]["utc"]
    result = {"pass": True, "all_ids_seen": all_seen, "pipeline_pass": True}
    probe.finish(result)
    probe.pool.shutdown()
    assert result["pass"] is expected


def test_unchanged_worker_is_not_a_restart(monkeypatch):
    before = ("container", "unchanged")
    monkeypatch.setattr(cp, "worker", lambda: before)
    monkeypatch.setattr(cp, "docker", Mock())
    with pytest.raises(RuntimeError, match="No change"):
        cp.restart_worker(before)


def test_diagnostic_restarts_once_and_preserves_failed_latency_gate(monkeypatch):
    monkeypatch.setattr(cp, "worker", lambda: ("worker", "before"))
    restart = Mock(return_value={"verified_utc": "2020"})
    monkeypatch.setattr(cp, "restart_worker", restart)
    probe = cp.RecoveryDiagnostic()
    client = Mock()
    for second in range(30, 351, 10):
        client.get.return_value = 1000 * second
        probe.tick(second, client, "run:processed", 1000 * second)
    result = {"pass": False, "all_ids_seen": True, "processing_errors": 0,
              "delivered": 350000, "processed": 350000, "attempted": 350000}
    probe.finish(result)
    probe.pool.shutdown()
    restart.assert_called_once()
    assert result["recovery_verified"]
    assert not result["pass"]
