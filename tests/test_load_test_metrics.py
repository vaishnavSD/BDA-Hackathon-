from load_test import pipeline_rates


def test_stream_rate_excludes_events_only_processed_during_drain():
    rates = pipeline_rates(
        processed_at_delivery_end=30_000,
        processed_after_drain=60_000,
        delivery_seconds=60,
        total_run_seconds=90,
    )

    assert rates == {
        "stream_eps": 500.0,
        "completion_eps": 666.67,
    }
