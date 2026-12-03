import time
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import httpx


@dataclass(frozen=True)
class FetchResult:
    # Patload JSON mà API trả về
    payload: dict[str, Any]

    # Thời điểm máy nhận xong response, luôn dùng UTC
    fetched_at_utc: datetime

    # Thời gian request, phujc vụ theo dõi latency
    latency_ms: int


def fetch_json(url: str, timeout: float = 20, retry: int = 3) -> FetchResult:
    # GET JSON với timeout và retry cho lỗi mạng: 429, 5xx

    # Dùng 1 Client trong suốt các lần thử của request này
    with httpx.Client(
        timeout=httpx.Timeout(timeout, connect=10),
        follow_redirects=True,
        headers={"User-Agent": "urban-mobility-portfolio/0.1"},
    ) as client:
        for attempt in range(1, retry + 1):
            started = time.monotonic()
            retry_after = 0

            try:
                response = client.get(url)

                # 429 là rate limit, 5xx thường là lỗi tạm thời của server
                if response.status_code in (408, 429, 500, 502, 503, 504):
                    header = response.headers.get("Retry-After", "")
                    retry_after = min(int(header), 30) if header.isdigit() else 0
                    raise RuntimeError(f"HTTP {response.status_code}")

                # 402, 403... sẽ dừng ngay vì retry không giải quyết được
                response.raise_for_status()

                payload = response.json()
                if not isinstance(payload, dict):
                    raise ValueError("API không trả JSON object")

                return FetchResult(
                    payload=payload,
                    fetched_at_utc=datetime.now(UTC),
                    latency_ms=round((time.monotonic() - started) * 1000),
                )
            except (httpx.RequestError, RuntimeError) as error:
                if attempt == retry:
                    raise RuntimeError(f"FETCH_FAILED sau {retry} lần: {url}: {error}") from error

                delay = max(2 ** (attempt - 1), retry_after)
                print(f"Request lỗi, thử lại sau {delay}s: {error}", flush=True)
                time.sleep(delay)

    raise RuntimeError("FETCH_FAILED")
