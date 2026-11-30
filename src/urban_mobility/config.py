import os
from collections.abc import Mapping
from pathlib import Path

from pydantic import BaseModel, ConfigDict, Field, HttpUrl, field_validator


class Settings(BaseModel):
    model_config = ConfigDict(extra="forbid")

    raw_dir: Path = Path("data/raw/trips")
    citi_base_url: HttpUrl = HttpUrl("https://s3.amazonaws.com/tripdata")
    max_download_mb: int = Field(default=300, ge=1, le=1024)
    allow_network: bool = False

    @field_validator("citi_base_url")
    @classmethod
    def require_https(cls, value: HttpUrl) -> HttpUrl:
        # Không cho CLI gọi nguồn HTTP không mã hoá
        if value.scheme != "https":
            raise ValueError("Citi Bike URL phải dùng HTTPS")
        return value

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> "Settings":
        # Cho phép truyền dict riêng vào test, tránh phụ thuộc env của máy
        source = os.environ if environ is None else environ

        return cls.model_validate(
            {
                "raw_dir": source.get("MOBILITY_RAW_DIR", "data/raw/trips"),
                "citi_base_url": source.get(
                    "MOBILITY_CITI_BASE_URL", "https://s3.amazonaws.com/tripdata"
                ),
                "max_download_mb": source.get("MOBILITY_MAX_DOWNLOAD_MB", "300"),
                "allow_network": source.get("MOBILITY_ALLOW_NETWORK", "false"),
            }
        )
