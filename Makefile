.PHONY: setup check

setup: ; python -m pip install -e ".[dev]"

check: ; python -m ruff check . && python -m ruff format --check . && python -m pytest -q