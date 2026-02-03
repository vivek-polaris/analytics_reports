import textwrap
import sys
import json
import logging
from datetime import datetime, timedelta
import pytz

from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.sql import functions as F
from pyspark.sql.window import Window


# --------------------------------------------------------------------
# Logging setup
# --------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s — %(levelname)s — %(message)s"
)
logger = logging.getLogger("TamperAlertJob")


# --------------------------------------------------------------------
# Helper: Load JSON config from S3
# --------------------------------------------------------------------
def load_config_from_s3(spark, config_path):
    """
    Reads a JSON config file from S3 using Spark
    """
    df = spark.read.text(config_path)
    config_str = "\n".join([row.value for row in df.collect()])
    return json.loads(config_str)


# --------------------------------------------------------------------
# Glue / Spark initialization
# --------------------------------------------------------------------
args = getResolvedOptions(
    sys.argv,
    ['JOB_NAME', 'project', 'config_path']
)

project = args['project']
config_path = args['config_path']

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)


# --------------------------------------------------------------------
# Load configuration
# --------------------------------------------------------------------
config = load_config_from_s3(spark, config_path)

if project not in config['projects']:
    raise ValueError(f"Project '{project}' not found in config file")

project_cfg = config['projects'][project]

connection_name = project_cfg['connection_name']
target_db = project_cfg['target_db']
output_path = project_cfg['output_path']
timezone = config.get('timezone', 'Asia/Kolkata')

logger.info(f"Running Tamper Alert for project: {project}")
logger.info(f"Using connection: {connection_name}")
logger.info(f"Target DB: {target_db}")


# --------------------------------------------------------------------
# Spark timezone
# --------------------------------------------------------------------
spark.conf.set("spark.sql.session.timeZone", timezone)


# --------------------------------------------------------------------
# Date Range (IST → UTC)
# --------------------------------------------------------------------
ist = pytz.timezone(timezone)
now_ist = datetime.now(ist)
yesterday_ist = now_ist - timedelta(days=2)

ist_start = yesterday_ist.replace(hour=0, minute=0, second=0, microsecond=0)
ist_end = yesterday_ist.replace(hour=23, minute=59, second=59, microsecond=0)

utc_start = ist_start.astimezone(pytz.UTC)
utc_end = ist_end.astimezone(pytz.UTC)

yesterday_str = utc_start.strftime("%Y-%m-%d %H:%M:%S")
today_str = utc_end.strftime("%Y-%m-%d %H:%M:%S")

logger.info(
    f"Fetching tamper alerts between {yesterday_str} and {today_str} (UTC)"
)


# --------------------------------------------------------------------
# Event codes configuration (UNCHANGED)
# --------------------------------------------------------------------
event_code_pairs = [
    (69, 70),
    (101, 102),
    (201, 202),
    (51, 52),
    (53, 54),
    (55, 56),
    (207, 208),
    (203, 204),
    (65, 66),
    (67, 68),
]

standalone_codes = ["251"]

all_codes = [str(c) for pair in event_code_pairs for c in pair] + standalone_codes
all_codes_str = ",".join(all_codes)


# --------------------------------------------------------------------
# SQL Query
# --------------------------------------------------------------------
query = f"""
SELECT 
    device_identifier,
    event_code,
    event_message AS alert_type,
    data_timestamp AS time_of_event
FROM public.pull_events_vee
WHERE event_code IN ({all_codes_str})
  AND data_timestamp >= '{yesterday_str}'
  AND data_timestamp <  '{today_str}'
  AND device_identifier IS NOT NULL
ORDER BY device_identifier, time_of_event, event_code
"""


# --------------------------------------------------------------------
# Fetch from PostgreSQL
# --------------------------------------------------------------------
logger.info("Extracting data from PostgreSQL...")

df = glueContext.create_dynamic_frame.from_options(
    connection_type="postgresql",
    connection_options={
        "useConnectionProperties": "true",
        "connectionName": connection_name,
        "dbtable": "public.pull_events_vee",
        "sampleQuery": query,
        "enablePartitioningForSampleQuery": False
    }
).toDF()

df = df.cache()
total_records = df.count()

logger.info(f"Total records fetched: {total_records}")

if total_records == 0:
    logger.warning("No records found for the date range.")


# --------------------------------------------------------------------
# CLEAN alert_type (UNCHANGED)
# --------------------------------------------------------------------
df = df.withColumn(
    "alert_type",
    F.trim(
        F.regexp_replace(
            F.regexp_replace(
                F.regexp_replace(
                    F.regexp_replace(
                        "alert_type",
                        u"[\u2010\u2011\u2012\u2013\u2014\u2015]", "-"
                    ),
                    u"[\u00A0\u2000-\u200B]", " "
                ),
                r"[-\s]*(Occurrence|Restoration)\.?$", ""
            ),
            r"\s+", " "
        )
    )
)


# --------------------------------------------------------------------
# Logic: keep only latest Occurrence events + standalone
# --------------------------------------------------------------------
if total_records > 0:
    occurrence_map = {str(o): str(r) for o, r in event_code_pairs}

    w = Window.partitionBy("device_identifier").orderBy(
        F.col("time_of_event").desc()
    )

    df_last = (
        df.withColumn("rn", F.row_number().over(w))
          .filter("rn = 1")
          .drop("rn")
    )

    df_paired = df_last.filter(
        F.col("event_code").cast("string").isin(list(occurrence_map.keys()))
    )

    df_251 = df.filter("event_code = '251'")

    df_final = df_paired.unionByName(df_251)
else:
    df_final = df


# --------------------------------------------------------------------
# Final Columns
# --------------------------------------------------------------------
df_final = df_final.select(
    "device_identifier",
    "alert_type",
    "time_of_event"
)


# --------------------------------------------------------------------
# Iceberg helpers
# --------------------------------------------------------------------
def create_iceberg_table_with_partition(
    df, table_name, db_name, partition_col, location, partition_transform="days"
):
    fields = ",\n    ".join(
        [f"{f.name} {f.dataType.simpleString().upper()}" for f in df.schema.fields]
    )

    stmt = f"""
        CREATE TABLE IF NOT EXISTS glue_catalog.{db_name}.{table_name} (
            {fields}
        )
        USING iceberg
        PARTITIONED BY ({partition_transform}({partition_col}))
        LOCATION '{location}'
        TBLPROPERTIES (
            'format-version'='2',
            'write.parquet.compression-codec'='snappy'
        )
    """
    spark.sql(textwrap.dedent(stmt))


def write_to_iceberg(
    df, table_name, s3_path, partition_col, partition_transform="days"
):
    existing = {t.name for t in spark.catalog.listTables(target_db)}

    writer = (
        df.writeTo(f"glue_catalog.{target_db}.{table_name}")
          .tableProperty("format-version", "2")
          .tableProperty("location", s3_path)
          .tableProperty("write.parquet.compression-codec", "snappy")
    )

    if table_name not in existing:
        create_iceberg_table_with_partition(
            df,
            table_name,
            target_db,
            partition_col,
            s3_path,
            partition_transform
        )

    writer.append()


# --------------------------------------------------------------------
# Main
# --------------------------------------------------------------------
def main():
    logger.info("Starting Tamper Alerts Report")

    write_to_iceberg(
        df=df_final,
        table_name="tamper_alerts_report",
        s3_path=output_path,
        partition_col="time_of_event",
        partition_transform="days"
    )

    logger.info("Job completed successfully")


if __name__ == "__main__":
    try:
        main()
    except Exception:
        logger.exception("Job failed")
        raise
    finally:
        job.commit()
