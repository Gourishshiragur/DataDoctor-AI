# Databricks notebook source
# MAGIC %md
# MAGIC # DataDoctorAI â€” Bronze/Silver/Gold Job (Databricks-native)
# MAGIC Mirrors the logic in `pipeline/bronze.py`, `pipeline/silver.py`, `pipeline/gold.py`
# MAGIC but runs natively as a Databricks Job against Unity Catalog tables, for teams that
# MAGIC prefer the transformation to execute in-workspace rather than being orchestrated
# MAGIC from the Streamlit app.
# pyright: reportUndefinedVariable=false
# pyright: reportMissingImports=false

# COMMAND ----------
dbutils.widgets.text("catalog", "main")
dbutils.widgets.text("schema", "default")
dbutils.widgets.text("source_path", "/Volumes/main/default/landing/dataset.csv")
dbutils.widgets.text("input_format", "csv")
dbutils.widgets.text("dataset_name", "dataset")
dbutils.widgets.text("datadoctor_run_id", "")
dbutils.widgets.text("bronze_table", "bronze")
dbutils.widgets.text("silver_table", "silver")
dbutils.widgets.text("gold_table", "gold")
dbutils.widgets.text("batch_size", "50000")
dbutils.widgets.text("optimize_after_load", "True")
dbutils.widgets.text("vacuum_after_load", "False")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
source_path = dbutils.widgets.get("source_path")
input_format = dbutils.widgets.get("input_format").strip().lower()
dataset_name = dbutils.widgets.get("dataset_name")
datadoctor_run_id = dbutils.widgets.get("datadoctor_run_id")
bronze_prefix = dbutils.widgets.get("bronze_table")
silver_prefix = dbutils.widgets.get("silver_table")
gold_prefix = dbutils.widgets.get("gold_table")
batch_size = int(dbutils.widgets.get("batch_size"))
optimize_after_load = dbutils.widgets.get("optimize_after_load").lower() == "true"
vacuum_after_load = dbutils.widgets.get("vacuum_after_load").lower() == "true"

def _safe_identifier(value):
    cleaned = "".join(
        ch if ch.isalnum() or ch == "_" else "_" for ch in str(value or "")
    ).strip("_")
    if not cleaned:
        raise ValueError("A required table identifier is empty.")
    if cleaned[0].isdigit():
        cleaned = "t_" + cleaned
    return cleaned

if not str(datadoctor_run_id or "").strip():
    raise ValueError("datadoctor_run_id is required; refusing shared-table execution.")

safe_table_run_id = _safe_identifier(datadoctor_run_id)
safe_dataset_name = _safe_identifier(dataset_name)
safe_bronze_prefix = _safe_identifier(bronze_prefix)
safe_silver_prefix = _safe_identifier(silver_prefix)
safe_gold_prefix = _safe_identifier(gold_prefix)
# ---------------------------------------------------------------------------
# Persistent execution status
# Dashboard reads this Delta table independently of Streamlit page state.
# ---------------------------------------------------------------------------
status_table = f"{catalog}.{schema}.datadoctor_pipeline_status"

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {status_table} (
    run_id STRING,
    dataset STRING,
    stage STRING,
    state STRING,
    rows_in BIGINT,
    rows_out BIGINT,
    message STRING,
    updated_at TIMESTAMP
) USING DELTA
""")

def _publish_stage(stage: str, state: str, rows_in=0, rows_out=0, message=""):
    safe_run_id = str(datadoctor_run_id or "")
    if not safe_run_id:
        return

    spark.sql(f"""
    DELETE FROM {status_table}
    WHERE run_id = '{safe_run_id.replace("'", "''")}'
    AND stage = '{str(stage).replace("'", "''")}'
    """)

    row_id = safe_run_id.replace("'", "''")
    row_dataset = str(dataset_name).replace("'", "''")
    row_stage = str(stage).replace("'", "''")
    row_state = str(state).replace("'", "''")
    row_message = str(message).replace("'", "''")

    spark.sql(f"""
    INSERT INTO {status_table}
    VALUES (
        '{row_id}',
        '{row_dataset}',
        '{row_stage}',
        '{row_state}',
        {int(rows_in or 0)},
        {int(rows_out or 0)},
        '{row_message}',
        current_timestamp()
    )
    """)

_publish_stage("source", "success", message="Source accepted by Databricks")

# batch_size controls target file size on write â€” mirrors the app-side pipeline
# setting of the same name (settings["pipeline"]["batch_size"]) instead of a fixed
# Spark default, so a Job run behaves consistently with what Settings says.
# Configure file sizing if the runtime supports it.
# Databricks Serverless / Spark Connect blocks some Spark configs,
# while classic clusters allow them.

try:
    spark.conf.set("spark.sql.files.maxRecordsPerFile", str(batch_size))
    print(f"âœ“ Enabled maxRecordsPerFile={batch_size}")
except Exception as ex:
    print(f"âš  Runtime doesn't support maxRecordsPerFile. Continuing... ({ex})")


def _finalize_table(full_table_name: str):
    """Applies the Delta housekeeping flags from settings["pipeline"] after each write."""
    if optimize_after_load:
        spark.sql(f"OPTIMIZE {full_table_name}")
    if vacuum_after_load:
        spark.sql(f"VACUUM {full_table_name}")


# COMMAND ----------
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, MapType, StructType

# Bronze: read CSV files or newline-delimited JSON event envelopes.
if input_format == "csv":
    raw_df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(source_path)
    )

elif input_format in {"json", "jsonl", "ndjson"}:
    raw_df = (
        spark.read
        .option("multiLine", "false")
        .json(source_path)
    )

    # Flatten the event payload while retaining envelope metadata such as
    # event_id, source, dataset, event_type, event_timestamp and schema_version.
    payload_field = next(
        (field for field in raw_df.schema.fields if field.name == "payload"),
        None,
    )

    if payload_field is not None and isinstance(payload_field.dataType, StructType):
        metadata_columns = [
            F.col(field.name)
            for field in raw_df.schema.fields
            if field.name != "payload"
        ]

        payload_columns = []
        for child in payload_field.dataType.fields:
            value = F.col("payload").getField(child.name)

            # Keep nested objects/arrays as JSON strings rather than losing them.
            if isinstance(child.dataType, (StructType, ArrayType, MapType)):
                value = F.to_json(value)

            payload_columns.append(value.alias(f"payload_{child.name}"))

        raw_df = raw_df.select(*(metadata_columns + payload_columns))

    elif payload_field is not None and isinstance(
        payload_field.dataType, (ArrayType, MapType)
    ):
        raw_df = (
            raw_df
            .withColumn("payload_json", F.to_json(F.col("payload")))
            .drop("payload")
        )

else:
    raise ValueError(
        f"Unsupported input_format '{input_format}'. "
        "Expected csv, json, jsonl or ndjson."
    )

# Get the real source row count before advertising Bronze RUNNING.
bronze_count = raw_df.count()

_publish_stage(
    "bronze",
    "running",
    rows_in=bronze_count,
    message=f"Ingesting {bronze_count:,} rows into Bronze",
)

bronze_df = raw_df.withColumn("_ingested_at", F.current_timestamp())

bronze_table = f"{catalog}.{schema}.{safe_bronze_prefix}__{safe_dataset_name}__run_{safe_table_run_id}"
bronze_df.write.mode("overwrite").saveAsTable(bronze_table)
_finalize_table(bronze_table)
_publish_stage(
    "bronze",
    "success",
    rows_in=bronze_count,
    rows_out=bronze_count,
    message=f"Bronze ingestion complete: {bronze_count:,} rows",
)

# COMMAND ----------
# Silver: quality checks + self-healing repair (simplified Spark equivalent)

_publish_stage(
    "profiling",
    "running",
    rows_in=bronze_count,
    message="Profiling Bronze data and detecting quality issues",
)

silver_df = bronze_df.drop("_ingested_at")

numeric_cols = [
    f.name
    for f in silver_df.schema.fields
    if str(f.dataType) in ("DoubleType", "IntegerType", "LongType", "FloatType")
]

_publish_stage(
    "profiling",
    "success",
    rows_in=bronze_count,
    message=f"Profiled {len(silver_df.columns):,} columns; {len(numeric_cols):,} numeric columns detected",
)

_publish_stage(
    "quality",
    "running",
    rows_in=bronze_count,
    message="Running data quality checks",
)

for c in numeric_cols:
    median_values = silver_df.approxQuantile(c, [0.5], 0.05)
    median = median_values[0] if median_values else None

    if median is not None:
        silver_df = silver_df.fillna({c: median})

before_dedup_count = silver_df.count()
silver_df = silver_df.dropDuplicates()

_publish_stage(
    "quality",
    "success",
    rows_in=bronze_count,
    rows_out=before_dedup_count,
    message="Quality checks completed",
)

_publish_stage(
    "repair",
    "running",
    rows_in=before_dedup_count,
    message="Applying automated data repairs",
)

after_repair_count = silver_df.count()

_publish_stage(
    "repair",
    "success",
    rows_in=before_dedup_count,
    rows_out=after_repair_count,
    message="Automated repair completed",
)

_publish_stage(
    "silver",
    "running",
    rows_in=bronze_count,
    message="Writing cleaned Silver dataset",
)

silver_table = f"{catalog}.{schema}.{safe_silver_prefix}__{safe_dataset_name}__run_{safe_table_run_id}"
silver_df.write.mode("overwrite").saveAsTable(silver_table)
_finalize_table(silver_table)

silver_count = silver_df.count()

_publish_stage(
    "silver",
    "success",
    rows_in=bronze_count,
    rows_out=silver_count,
    message=f"Silver dataset ready: {silver_count:,} rows",
)

# COMMAND ----------
# Gold: dataset-aware business aggregates.
# Avoid grouping by event IDs or other arbitrary string columns.

_publish_stage(
    "gold",
    "running",
    rows_in=silver_count,
    message="Building dataset-aware Gold business aggregates",
)

available = set(silver_df.columns)


def _distinct_count(column_name, alias_name):
    if column_name in available:
        return F.countDistinct(F.col(column_name)).alias(alias_name)
    return F.lit(0).cast("long").alias(alias_name)


def _sum_if_present(column_name, alias_name):
    if column_name in available:
        return F.sum(F.col(column_name).cast("double")).alias(alias_name)
    return F.lit(0.0).alias(alias_name)


def _max_if_present(column_name, alias_name):
    if column_name in available:
        return F.max(F.col(column_name).cast("double")).alias(alias_name)
    return F.lit(None).cast("double").alias(alias_name)


def _count_rows(alias_name):
    return F.count(F.lit(1)).alias(alias_name)


dataset_key = str(dataset_name).strip().lower()

if dataset_key == "orders":
    gold_input = silver_df

    if "payload_currency" in available:
        gold_input = gold_input.withColumn(
            "_gold_currency",
            F.coalesce(
                F.col("payload_currency").cast("string"),
                F.lit("UNKNOWN"),
            ),
        )
    else:
        gold_input = gold_input.withColumn(
            "_gold_currency", F.lit("UNKNOWN")
        )

    status_columns = [
        name for name in ("payload_status", "payload_payment_status")
        if name in available
    ]

    if status_columns:
        status_expr = F.coalesce(
            *[F.col(name).cast("string") for name in status_columns],
            F.lit("UNKNOWN"),
        )
    else:
        status_expr = F.lit("UNKNOWN")

    gold_input = gold_input.withColumn("_gold_status", status_expr)

    order_count = (
        F.countDistinct("payload_order_id")
        if "payload_order_id" in available
        else F.count(F.lit(1))
    )

    expressions = [
        order_count.alias("order_count"),
        _sum_if_present("payload_amount", "total_order_amount"),
        _sum_if_present("payload_quantity", "total_units"),
        _distinct_count("payload_customer_id", "distinct_customers"),
    ]

    if "payload_amount" in available:
        expressions.append(
            F.avg(F.col("payload_amount").cast("double"))
            .alias("average_order_amount")
        )

    gold_df = gold_input.groupBy(
        "_gold_currency", "_gold_status"
    ).agg(*expressions)

    group_col = "_gold_currency,_gold_status"

elif dataset_key == "payments":
    gold_input = silver_df

    if "payload_currency" in available:
        gold_input = gold_input.withColumn(
            "_gold_currency",
            F.coalesce(F.col("payload_currency").cast("string"), F.lit("UNKNOWN")),
        )
    else:
        gold_input = gold_input.withColumn(
            "_gold_currency", F.lit("UNKNOWN")
        )

    if "payload_status" in available:
        gold_input = gold_input.withColumn(
            "_gold_status",
            F.coalesce(F.col("payload_status").cast("string"), F.lit("UNKNOWN")),
        )
    else:
        gold_input = gold_input.withColumn(
            "_gold_status", F.lit("UNKNOWN")
        )

    payment_count = (
        F.countDistinct("payload_payment_id")
        if "payload_payment_id" in available
        else F.count(F.lit(1))
    )

    gold_df = gold_input.groupBy(
        "_gold_currency", "_gold_status"
    ).agg(
        payment_count.alias("payment_count"),
        _sum_if_present("payload_amount", "total_payment_amount"),
        _distinct_count("payload_order_id", "distinct_orders"),
    )

    group_col = "_gold_currency,_gold_status"

elif dataset_key == "inventory":
    if "payload_product_id" in available:
        gold_df = silver_df.groupBy("payload_product_id").agg(
            _count_rows("inventory_update_count"),
            _sum_if_present("payload_quantity_change", "net_quantity_change"),
            _max_if_present(
                "payload_remaining_stock",
                "maximum_observed_stock",
            ),
            _distinct_count("payload_order_id", "distinct_orders"),
        )
        group_col = "payload_product_id"
    else:
        gold_df = silver_df.agg(_count_rows("inventory_event_count"))
        group_col = None

elif dataset_key == "products":
    dimensions = [
        name for name in ("payload_product_id", "payload_name")
        if name in available
    ]

    expressions = [
        _count_rows("product_event_count"),
        _max_if_present("payload_price", "maximum_observed_price"),
        _max_if_present("payload_stock", "maximum_observed_stock"),
    ]

    if dimensions:
        gold_df = silver_df.groupBy(*dimensions).agg(*expressions)
        group_col = ",".join(dimensions)
    else:
        gold_df = silver_df.agg(*expressions)
        group_col = None

elif dataset_key == "customers":
    gold_df = silver_df.agg(
        _count_rows("customer_event_count"),
        _distinct_count("payload_customer_id", "customer_count"),
        _distinct_count("payload_email", "distinct_email_count"),
    )
    group_col = None

elif dataset_key == "shipments":
    if "payload_status" in available:
        gold_df = silver_df.groupBy("payload_status").agg(
            _count_rows("shipment_event_count"),
            _distinct_count("payload_shipment_id", "shipment_count"),
            _distinct_count("payload_order_id", "distinct_orders"),
        )
        group_col = "payload_status"
    else:
        gold_df = silver_df.agg(
            _count_rows("shipment_event_count"),
            _distinct_count("payload_shipment_id", "shipment_count"),
        )
        group_col = None

else:
    # General-purpose fallback for uploaded datasets.
    numeric_for_gold = [
        name for name in numeric_cols
        if "_id" not in name.lower()
        and not name.lower().endswith("timestamp")
    ]

    preferred_dimensions = [
        "payload_category",
        "payload_status",
        "payload_type",
        "payload_currency",
        "category",
        "status",
        "event_type",
        "source",
    ]

    group_col = next(
        (name for name in preferred_dimensions if name in available),
        None,
    )

    expressions = [_count_rows("record_count")]

    for name in numeric_for_gold[:4]:
        expressions.append(
            F.sum(F.col(name)).alias(f"total_{name}")
        )
        expressions.append(
            F.avg(F.col(name)).alias(f"average_{name}")
        )

    if group_col:
        gold_df = silver_df.groupBy(group_col).agg(*expressions)
    else:
        gold_df = silver_df.agg(*expressions)


gold_table = f"{catalog}.{schema}.{safe_gold_prefix}__{safe_dataset_name}__run_{safe_table_run_id}"
gold_df.write.mode("overwrite").saveAsTable(gold_table)
_finalize_table(gold_table)

gold_count = gold_df.count()

# Publish the shared latest-result tables only after all three
# execution-specific tables have been written successfully.
latest_bronze_table = (
    f"{catalog}.{schema}.{safe_bronze_prefix}__{safe_dataset_name}"
)
latest_silver_table = (
    f"{catalog}.{schema}.{safe_silver_prefix}__{safe_dataset_name}"
)
latest_gold_table = (
    f"{catalog}.{schema}.{safe_gold_prefix}__{safe_dataset_name}"
)

for latest_table, result_df in (
    (latest_bronze_table, bronze_df),
    (latest_silver_table, silver_df),
    (latest_gold_table, gold_df),
):
    (
        result_df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(latest_table)
    )
    _finalize_table(latest_table)

_publish_stage(
    "gold",
    "success",
    rows_in=silver_count,
    rows_out=gold_count,
    message=f"Gold dataset ready and latest results published: {gold_count:,} rows",
)

print(
    f"Execution Bronze: {bronze_table}\n"
    f"Execution Silver: {silver_table}\n"
    f"Execution Gold: {gold_table}\n"
    f"Latest Gold: {latest_gold_table}"
)



