GREENC0MPUTE INDIA - DASHBOARD VISUAL REFRESH

This patch contains updated Streamlit presentation files only:
- app/Home.py
- app/components/theme.py
- app/components/ui.py
- .streamlit/config.toml

It does not change data processing, Spark, HDFS, Hive, Airflow, MySQL schemas,
credentials, data files, or the scenario calculations.

APPLY ON WINDOWS
1. Stop only the dashboard container:
   docker compose --profile core stop app

2. Extract this ZIP into the repository root, for example:
   D:\codes\greencompute-india
   Allow the four files above to be overwritten.

3. Recreate the dashboard container so the new CSS and page code are loaded:
   docker compose --profile core up -d --build --no-deps app

4. Check logs:
   docker logs gc-app --tail 60

5. Open:
   http://localhost:8501

If your Compose service/container names differ, check:
   docker compose --profile core config --services

The visual refresh keeps the existing navigation and filters, restyles the sidebar,
page headings, KPI cards, Plotly charts, tables and notices, and redesigns the Overview.
