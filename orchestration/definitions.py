import os
import clickhouse_connect
import dagster as dg

def client():
    return clickhouse_connect.get_client(
        host="clickhouse", username="retail",
        password=os.environ["CLICKHOUSE_PASSWORD"])

@dg.asset
def stock_snapshot():
    client().command("""
        CREATE OR REPLACE TABLE retail.stock_snapshot
        ENGINE = MergeTree ORDER BY product_id
        AS SELECT * FROM retail.stock_status""")

@dg.asset_check(asset=stock_snapshot)
def no_invalid_quantities():
    bad = client().query(
        "SELECT count() FROM retail.events WHERE quantity <= 0").result_rows[0][0]
    return dg.AssetCheckResult(passed=bad == 0, metadata={"bad_rows": bad})

job = dg.define_asset_job("refresh_stock", selection=[stock_snapshot])

defs = dg.Definitions(
    assets=[stock_snapshot],
    asset_checks=[no_invalid_quantities],
    schedules=[dg.ScheduleDefinition(
        job=job, cron_schedule="*/5 * * * *",
        default_status=dg.DefaultScheduleStatus.RUNNING)],
)
