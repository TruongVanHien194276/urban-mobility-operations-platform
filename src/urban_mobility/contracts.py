from datetime import UTC, datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator, model_validator


class ContractError(ValueError):
    def __init__(self, reason_code: str, detail: str) -> None:
        self.reason_code = reason_code
        super().__init__(f"{reason_code}: {detail}")


class TripRecord(BaseModel):
    # Bắt được cột lạ trong CSV để nhận biết schema drift
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    ride_id: str = Field(min_length=1)
    rideable_type: str = Field(min_length=1)
    started_at: datetime
    ended_at: datetime
    start_station_name: str | None = None
    start_station_id: str | None = None
    end_station_name: str | None = None
    end_station_id: str | None = None
    start_lat: float | None = None
    start_lng: float | None = None
    end_lat: float | None = None
    end_lng: float | None = None
    member_casual: Literal["member", "casual"]

    @field_validator(
        "start_station_name",
        "start_station_id",
        "end_station_name",
        "end_station_id",
        "start_lat",
        "start_lng",
        "end_lat",
        "end_lng",
        mode="before",
    )
    @classmethod
    def blank_to_none(cls, value: object) -> object:
        # CSV có ô trống, None giúp xử lý null rõ ràng ở Silver
        if isinstance(value, str) and not value.strip():
            return None
        return value

    @field_validator("started_at", "ended_at")
    @classmethod
    def source_time_has_no_timezone(cls, value: datetime) -> datetime:
        # CSV tuần 1 không ghi timezone
        # Chưa tự gắn UTC vì giờ địa phương New York có DST
        if value.tzinfo is not None:
            raise ValueError("Trip source time không được có timezone")
        return value

    @model_validator(mode="after")
    def end_must_follow_start(self) -> "TripRecord":
        if self.ended_at < self.started_at:
            raise ValueError("ended_at trước started_at")
        return self


class StationStatus(BaseModel):
    # GBFS có thêm trường tuỳ chọn, tuần 2 chỉ kiểm tra trường cốt lõi
    model_config = ConfigDict(extra="ignore", str_strip_whitespace=True)

    station_id: str = Field(min_length=1)
    last_reported: int = Field(ge=0)
    num_bikes_available: int = Field(ge=0)
    num_docks_available: int = Field(ge=0)
    is_renting: bool
    is_returning: bool

    @property
    def reported_at_utc(self) -> datetime:
        # GBFS last_reported là Unix epoch seconds
        return datetime.fromtimestamp(self.last_reported, UTC)


def parse_trip(payload: dict) -> TripRecord:
    try:
        return TripRecord.model_validate(payload)
    except ValidationError as error:
        raise ContractError("TRIP_INVALID", error.errors()[0]["msg"]) from error


def parse_station_status(payload: dict) -> StationStatus:
    try:
        return StationStatus.model_validate(payload)
    except ValidationError as error:
        raise ContractError("STATION_STATUS_INVALID", error.errors()[0]["msg"]) from error
