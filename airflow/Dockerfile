FROM apache/airflow:3.0.2-python3.12

USER airflow

# pyarrow<19 keeps compatibility with Airflow 3.0.2's numpy 1.26.4 (pandas requires numpy<2)
RUN python -m pip install --no-cache-dir "dbt-duckdb>=1.9" "pyarrow>=18,<19" \
    && python -c "import pyarrow, pyarrow.fs, pyarrow.parquet, duckdb; duckdb.connect().execute('INSTALL httpfs;')"
