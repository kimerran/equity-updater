.PHONY: install install-dev test lint typecheck run dry-run

install:
	pip install -e .

install-dev:
	pip install -e ".[dev]"

test:
	python3 -m pytest test_equity_updater.py -v

lint:
	ruff check .

typecheck:
	mypy equity_updater.py

dry-run:
	python3 equity_updater.py --dry-run

run:
	python3 equity_updater.py
