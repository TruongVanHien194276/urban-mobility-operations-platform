# Local development always uses the project's Python 3.13 environment when it
# exists. GitHub Actions has no .venv directory, so it falls back to the Python
# selected by actions/setup-python.
PYTHON ?= $(if $(wildcard .venv/bin/python),.venv/bin/python,python)

.PHONY: setup check

setup: ; $(PYTHON) -m pip install -e ".[dev,lakehouse]"

check: ; $(PYTHON) -m ruff check . && $(PYTHON) -m ruff format --check . && $(PYTHON) -m pytest -q
