.PHONY: up generate test dbt env export-dashboard

up:
	docker compose up -d

generate:
	uv run python -m wfm.generator.simulate --agents 200 --days 30 --start 2026-11-01 --seed 42

test:
	uv run pytest -q

dbt:
	uv run dbt build --project-dir dbt_wfm --profiles-dir dbt_wfm --target ci

env:
	uv run python -c "import shutil,os; os.path.exists('.env') or shutil.copy('.env.example','.env')"

export-dashboard:
	uv run python scripts/export_dashboard.py
