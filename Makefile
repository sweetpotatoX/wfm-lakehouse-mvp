.PHONY: up generate test dbt

up:
	docker compose up -d

generate:
	uv run python -m wfm.generator.simulate --agents 200 --days 30 --start 2026-11-01 --seed 42

test:
	uv run pytest -q

dbt:
	uv run dbt build --project-dir dbt_wfm --profiles-dir dbt_wfm --target ci
