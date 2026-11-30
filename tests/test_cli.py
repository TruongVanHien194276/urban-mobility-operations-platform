import json

from urban_mobility.cli import run
from urban_mobility.config import Settings


def test_dry_run_never_calls_network(capsys) -> None:
    def forbidden_opener(*args, **kwargs):
        raise AssertionError("Dry-run không được gọi mạng")

    code = run(
        ["--month", "202602", "--dry-run"],
        settings=Settings(allow_network=False),
        opener=forbidden_opener,
    )

    output = json.loads(capsys.readouterr().out)
    assert code == 0
    assert output["mode"] == "DRY_RUN"
    assert output["month"] == "202602"


def test_pribe_uses_mock_head(capsys) -> None:
    class FakeResponse:
        headers = {"Content-Length": "237639864", "Content-Type": "application/zip"}

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

    def fake_opener(request, timeout):
        assert request.get_method() == "HEAD"
        assert timeout == 20
        return FakeResponse()

    code = run(
        ["--month", "202602", "--probe-head"],
        settings=Settings(allow_network=True),
        opener=fake_opener,
    )

    lines = capsys.readouterr().out.splitlines()
    assert code == 0
    assert json.loads(lines[0])["mode"] == "PROBE_HEAD"
    assert json.loads(lines[1])["content_length_bytes"] == 237639864


def test_invalid_month_fails_before_network(capsys) -> None:
    code = run(["--month", "202613", "--dry-run"], settings=Settings())

    assert code == 2
    assert "MONTH_INVALID" in capsys.readouterr().err
