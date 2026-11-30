import pytest

from urban_mobility.contracts import ContractError, parse_station_status, parse_trip


def trip_payload() -> dict:
    return {
        "ride_id": "8CA3B6A78AF59CA5",
        "rideable_type": "electric_bike",
        "started_at": "2026-02-06 17:20:08.324",
        "ended_at": "2026-02-06 17:24:21.584",
        "start_station_name": "Bond St & Bergen St",
        "start_station_id": "4404.10",
        "end_station_name": "Amity St & Court St",
        "end_station_id": "",
        "start_lat": "40.68",
        "start_lng": "-73.98",
        "end_lat": "",
        "end_lng": "",
        "member_casual": "member",
    }


def test_trip_accepts_source_csv_types() -> None:
    trip = parse_trip(trip_payload())

    assert trip.start_station_id == "4404.10"
    assert trip.end_station_id is None
    assert trip.end_lat is None
    assert trip.started_at.tzinfo is None


def test_trip_rejects_timezone_added_to_source() -> None:
    payload = trip_payload()
    payload["started_at"] = "2026-02-06T17:20:08+00:00"

    with pytest.raises(ContractError) as error:
        parse_trip(payload)

    assert error.value.reason_code == "TRIP_INVALID"


def test_trip_rejects_negative_duration() -> None:
    payload = trip_payload()
    payload["ended_at"] = "2026-02-06 17:00:00"

    with pytest.raises(ContractError) as error:
        parse_trip(payload)

    assert error.value.reason_code == "TRIP_INVALID"


def test_status_epoch_is_utc() -> None:
    status = parse_station_status(
        {
            "station_id": "66dd2292-0aca-11e7-82f6-3863bb44ef7c",
            "last_reported": 1795964116,
            "num_bikes_available": 3,
            "num_docks_available": 10,
            "is_renting": True,
            "is_returning": True,
        }
    )

    assert status.reported_at_utc.tzinfo is not None


def test_status_rejects_negative_bikes() -> None:
    with pytest.raises(ContractError) as error:
        parse_station_status(
            {
                "station_id": "abc",
                "last_reported": 1795964116,
                "num_bikes_available": -1,
                "num_docks_available": 10,
                "is_renting": True,
                "is_returning": True,
            }
        )

    assert error.value.reason_code == "STATION_STATUS_INVALID"
