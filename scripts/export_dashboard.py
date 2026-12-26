"""Export pre-aggregated dashboard Parquet datasets from a WFM DuckDB database."""

from __future__ import annotations

import argparse
from pathlib import Path

import duckdb

EXPORTS: dict[str, str] = {
    "team_daily.parquet": """
        SELECT *
        FROM fct_team_daily
        ORDER BY local_date, site, team
    """,
    "agent_daily.parquet": """
        SELECT
            d.name,
            d.skill,
            f.agent_id,
            f.local_date,
            f.site,
            f.team,
            f.scheduled_seconds,
            f.in_adherence_seconds,
            f.worked_seconds,
            f.handle_seconds,
            f.available_seconds,
            f.adherence_pct,
            f.conformance_pct,
            f.occupancy_pct
        FROM fct_agent_adherence AS f
        INNER JOIN dim_agent_scd2 AS d
            ON f.agent_sk = d.agent_sk
        ORDER BY f.local_date, f.agent_id
    """,
    "interval_heatmap.parquet": """
        SELECT
            site,
            CAST(extract(isodow FROM local_interval_start) AS INTEGER) AS isodow,
            strftime(local_interval_start, '%a') AS day_name,
            CAST(extract(hour FROM local_interval_start) AS INTEGER) AS local_hour,
            SUM(scheduled_seconds) AS scheduled_seconds,
            SUM(in_adherence_seconds) AS in_adherence_seconds,
            SUM(worked_seconds) AS worked_seconds,
            round(
                100.0 * SUM(in_adherence_seconds) / NULLIF(SUM(scheduled_seconds), 0),
                4
            ) AS adherence_pct
        FROM fct_interval_performance
        WHERE scheduled_seconds > 0
        GROUP BY 1, 2, 3, 4
        ORDER BY site, isodow, local_hour
    """,
    "worst_intervals.parquet": """
        SELECT
            local_interval_start,
            local_date,
            site,
            team,
            SUM(scheduled_seconds) AS scheduled_seconds,
            SUM(in_adherence_seconds) AS in_adherence_seconds,
            SUM(worked_seconds) AS worked_seconds,
            SUM(scheduled_seconds) - SUM(in_adherence_seconds) AS adherence_gap_seconds,
            round(
                100.0 * SUM(in_adherence_seconds) / NULLIF(SUM(scheduled_seconds), 0),
                4
            ) AS adherence_pct,
            COUNT(DISTINCT agent_id) AS agents_scheduled
        FROM fct_interval_performance
        GROUP BY local_interval_start, local_date, site, team
        HAVING SUM(scheduled_seconds) >= 1800
        ORDER BY adherence_gap_seconds DESC, local_interval_start, site, team
        LIMIT 50
    """,
}


def export_dashboard(db_path: Path, out_dir: Path) -> None:
    """Export the 4 dashboard Parquet files from DuckDB into out_dir."""
    if not db_path.exists():
        raise FileNotFoundError(f"DuckDB database not found: {db_path}")

    out_dir.mkdir(parents=True, exist_ok=True)

    with duckdb.connect(str(db_path), read_only=True) as con:
        for filename, query in EXPORTS.items():
            dest = (out_dir / filename).resolve()
            dest_sql = dest.as_posix().replace("'", "''")
            con.execute(
                f"COPY ({query.strip()}) TO '{dest_sql}' (FORMAT PARQUET, COMPRESSION ZSTD)"
            )
            row_count = con.execute(
                f"SELECT COUNT(*) FROM read_parquet('{dest_sql}')"
            ).fetchone()[0]
            size_kb = dest.stat().st_size / 1024
            print(f"{filename}: {row_count} rows, {size_kb:.2f} KB")


def parse_args() -> argparse.Namespace:
    """Parse CLI arguments."""
    parser = argparse.ArgumentParser(
        description="Export dashboard Parquet files from WFM DuckDB."
    )
    parser.add_argument(
        "--db",
        type=Path,
        default=Path("data/wfm_30d.duckdb"),
        help="Path to input DuckDB database (default: data/wfm_30d.duckdb)",
    )
    parser.add_argument(
        "--out",
        type=Path,
        default=Path("dashboard/data"),
        help="Output directory for Parquet files (default: dashboard/data)",
    )
    return parser.parse_args()


def main() -> None:
    """CLI entrypoint."""
    args = parse_args()
    export_dashboard(args.db, args.out)


if __name__ == "__main__":
    main()
