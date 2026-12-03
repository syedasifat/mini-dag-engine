.PHONY: up down test lint bench

up:
	docker compose up -d --wait pg

down:
	docker compose down

test:
	uv run pytest -v

lint:
	uv run ruff check . && uv run ruff format --check .

bench:
	docker compose run --rm --build bench
