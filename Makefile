.PHONY: sync lock lock-check lint-check format type-check test wheel-test docker-build check

sync:
	uv sync --frozen --all-groups

lock:
	uv lock

lock-check:
	uv lock --check

lint-check:
	uv sync --frozen --only-group lint
	uv run --no-sync ruff check src tests
	uv run --no-sync ruff format --check src tests

format:
	uv sync --frozen --only-group lint
	uv run --no-sync ruff format src tests

type-check:
	uv sync --frozen --only-group lint
	uv run --no-sync mypy

test:
	uv sync --frozen --no-default-groups --group test
	uv run --no-sync pytest -m "not gui"

wheel-test:
	rm -rf dist
	uv build
	uv sync --frozen --no-default-groups --group test --no-install-project
	uv pip install --no-deps --force-reinstall dist/*.whl
	uv run --no-sync pytest -q -o pythonpath= -m "not gui"

docker-build:
	docker build -t gene-variant-identifier:local .

check: lock-check lint-check type-check test
