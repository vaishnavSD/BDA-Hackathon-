import json

from app.config import Settings
from app.services import hack_beacon


def test_beacon_metrics_use_counter_deltas_and_measured_latency():
    settings = Settings(kafka_topic_partitions=4)
    previous = {
        "simulator_events_total": 100,
        "kafka_events_total": 90,
        "stream_processed_total": 80,
        "hot_writes_total": 75,
        "ai_scored_total": 20,
    }
    current = {
        "simulator_events_total": 1100,
        "kafka_events_total": 990,
        "stream_processed_total": 880,
        "hot_writes_total": 875,
        "ai_scored_total": 220,
        "ws_clients": 2,
        "gold_rows": 40,
        "dq_checks": 12,
    }

    metrics = hack_beacon.build_beacon_metrics(
        current,
        previous,
        10,
        [100, 200, 300],
        [10, 20, 30],
        settings,
    )

    assert metrics == {
        "sim_eps": 100,
        "kafka_eps": 90,
        "partitions": 4,
        "stream_eps": 80,
        "lag": 110,
        "hot_writes_ps": 80,
        "ai_scored_ps": 20,
        "ai_p95_ms": 30,
        "e2e_p95_ms": 300,
        "ws_clients": 2,
        "gold_rows": 40,
        "dq_checks": 12,
        "produced_total": 990,
        "processed_total": 880,
    }


def test_send_beacon_posts_measured_metrics(monkeypatch):
    settings = Settings(
        hack_beacon_api_key="test-publishable-key",
        hack_beacon_key="test-beacon-key",
    )
    metrics = {"sim_eps": 0, "e2e_p95_ms": 0}
    captured = {}

    class Response:
        status = 200

        def __enter__(self):
            return self

        def __exit__(self, *_):
            return None

    def fake_urlopen(request, timeout):
        captured["url"] = request.full_url
        captured["headers"] = request.header_items()
        captured["payload"] = json.loads(request.data)
        captured["timeout"] = timeout
        return Response()

    monkeypatch.setattr(hack_beacon, "urlopen", fake_urlopen)

    hack_beacon.send_beacon(settings, metrics)

    assert captured["url"] == hack_beacon.BEACON_URL
    assert captured["headers"] == [
        ("Apikey", "test-publishable-key"),
        ("Content-type", "application/json"),
    ]
    assert captured["payload"] == {
        "action": "hack_beacon",
        "hack": 1,
        "team": 12,
        "key": "test-beacon-key",
        "m": metrics,
    }
    assert captured["timeout"] == 5


def test_beacon_is_disabled_until_both_keys_are_configured():
    assert not Settings(_env_file=None).hack_beacon_enabled
    assert not Settings(_env_file=None, hack_beacon_key="team-key").hack_beacon_enabled
    assert not Settings(_env_file=None, hack_beacon_api_key="public-key").hack_beacon_enabled
    assert Settings(
        _env_file=None,
        hack_beacon_api_key="public-key",
        hack_beacon_key="team-key",
    ).hack_beacon_enabled
