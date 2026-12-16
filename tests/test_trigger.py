import pytest

from retry_storm.trigger import TemporarySlowdown


def test_trigger_changes_service_time_only_inside_window():
    trigger = TemporarySlowdown(
        starts_at=10.0,
        ends_at=20.0,
        slow_service_time_seconds=0.05,
    )

    normal_service_time = 0.01

    assert trigger.service_time_at(
        timestamp=9.99,
        normal_service_time_seconds=normal_service_time,
    ) == pytest.approx(0.01)

    assert trigger.service_time_at(
        timestamp=10.0,
        normal_service_time_seconds=normal_service_time,
    ) == pytest.approx(0.05)

    assert trigger.service_time_at(
        timestamp=15.0,
        normal_service_time_seconds=normal_service_time,
    ) == pytest.approx(0.05)

    assert trigger.service_time_at(
        timestamp=19.99,
        normal_service_time_seconds=normal_service_time,
    ) == pytest.approx(0.05)

    assert trigger.service_time_at(
        timestamp=20.0,
        normal_service_time_seconds=normal_service_time,
    ) == pytest.approx(0.01)

    assert trigger.service_time_at(
        timestamp=25.0,
        normal_service_time_seconds=normal_service_time,
    ) == pytest.approx(0.01)

def test_trigger_rejects_invalid_time_window():
    with pytest.raises(ValueError):
        TemporarySlowdown(
            starts_at=20.0,
            ends_at=10.0,
            slow_service_time_seconds=0.05,
        )


def test_trigger_rejects_nonpositive_service_time():
    with pytest.raises(ValueError):
        TemporarySlowdown(
            starts_at=10.0,
            ends_at=20.0,
            slow_service_time_seconds=0.0,
        )