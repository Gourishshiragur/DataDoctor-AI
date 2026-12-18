"""Dataset-aware Gold business aggregations.

ShopSphere dataset rules mirror the Gold aggregation branches in
dbx_enterprise/notebooks/bronze_silver_gold_job.py.
Other datasets use the notebook's generic aggregation strategy.
"""

import pandas as pd

from database import history
from pipeline import lineage
from storage import router as db


def _distinct_count(df, column):
    if column not in df.columns:
        return 0
    return int(df[column].nunique(dropna=True))


def _sum_if_present(df, column):
    if column not in df.columns:
        return 0.0

    values = pd.to_numeric(df[column], errors="coerce")
    result = values.sum(min_count=1)

    return None if pd.isna(result) else float(result)


def _max_if_present(df, column):
    if column not in df.columns:
        return None

    values = pd.to_numeric(df[column], errors="coerce")
    result = values.max()

    return None if pd.isna(result) else float(result)


def _average_if_present(df, column):
    if column not in df.columns:
        return None

    values = pd.to_numeric(df[column], errors="coerce")
    result = values.mean()

    return None if pd.isna(result) else float(result)


def _string_or_none(value):
    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass
    return str(value)


def _coalesce_strings(df, columns):
    result = pd.Series(None, index=df.index, dtype="object")

    for column in columns:
        if column not in df.columns:
            continue

        candidate = df[column].map(_string_or_none)
        result = result.where(result.notna(), candidate)

    return result.fillna("UNKNOWN")


def _group_records(df, dimensions, aggregate):
    """Group while retaining NULL groups, matching Spark groupBy behavior."""
    output = []

    for keys, group in df.groupby(
        dimensions, dropna=False, sort=True
    ):
        if len(dimensions) == 1:
            keys = (keys,)
        elif not isinstance(keys, tuple):
            keys = (keys,)

        record = dict(zip(dimensions, keys))
        record.update(aggregate(group))
        output.append(record)

    return pd.DataFrame(output)


def _single_aggregate(df, aggregate):
    return pd.DataFrame([aggregate(df)])


def _gold_shopsphere(df, dataset):
    available = set(df.columns)

    if dataset == "orders":
        working = df.copy()
        working["_gold_currency"] = _coalesce_strings(
            working, ["payload_currency"]
        )
        working["_gold_status"] = _coalesce_strings(
            working,
            ["payload_status", "payload_payment_status"],
        )

        def aggregate(group):
            result = {
                "order_count": (
                    _distinct_count(group, "payload_order_id")
                    if "payload_order_id" in available
                    else len(group)
                ),
                "total_order_amount": _sum_if_present(
                    group, "payload_amount"
                ),
                "total_units": _sum_if_present(
                    group, "payload_quantity"
                ),
                "distinct_customers": _distinct_count(
                    group, "payload_customer_id"
                ),
            }

            if "payload_amount" in available:
                result["average_order_amount"] = (
                    _average_if_present(group, "payload_amount")
                )

            return result

        return (
            _group_records(
                working,
                ["_gold_currency", "_gold_status"],
                aggregate,
            ),
            "_gold_currency,_gold_status",
        )

    if dataset == "payments":
        working = df.copy()
        working["_gold_currency"] = _coalesce_strings(
            working, ["payload_currency"]
        )
        working["_gold_status"] = _coalesce_strings(
            working, ["payload_status"]
        )

        def aggregate(group):
            return {
                "payment_count": (
                    _distinct_count(group, "payload_payment_id")
                    if "payload_payment_id" in available
                    else len(group)
                ),
                "total_payment_amount": _sum_if_present(
                    group, "payload_amount"
                ),
                "distinct_orders": _distinct_count(
                    group, "payload_order_id"
                ),
            }

        return (
            _group_records(
                working,
                ["_gold_currency", "_gold_status"],
                aggregate,
            ),
            "_gold_currency,_gold_status",
        )

    if dataset == "inventory":
        aggregate = lambda group: {
            "inventory_update_count": len(group),
            "net_quantity_change": _sum_if_present(
                group, "payload_quantity_change"
            ),
            "maximum_observed_stock": _max_if_present(
                group, "payload_remaining_stock"
            ),
            "distinct_orders": _distinct_count(
                group, "payload_order_id"
            ),
        }

        if "payload_product_id" in available:
            return (
                _group_records(
                    df, ["payload_product_id"], aggregate
                ),
                "payload_product_id",
            )

        return _single_aggregate(df, aggregate), None

    if dataset == "products":
        dimensions = [
            column
            for column in ("payload_product_id", "payload_name")
            if column in available
        ]

        aggregate = lambda group: {
            "product_event_count": len(group),
            "maximum_observed_price": _max_if_present(
                group, "payload_price"
            ),
            "maximum_observed_stock": _max_if_present(
                group, "payload_stock"
            ),
        }

        if dimensions:
            return (
                _group_records(df, dimensions, aggregate),
                ",".join(dimensions),
            )

        return _single_aggregate(df, aggregate), None

    if dataset == "customers":
        aggregate = lambda group: {
            "customer_event_count": len(group),
            "customer_count": _distinct_count(
                group, "payload_customer_id"
            ),
            "distinct_email_count": _distinct_count(
                group, "payload_email"
            ),
        }

        return _single_aggregate(df, aggregate), None

    if dataset == "shipments":
        aggregate = lambda group: {
            "shipment_event_count": len(group),
            "shipment_count": _distinct_count(
                group, "payload_shipment_id"
            ),
            "distinct_orders": _distinct_count(
                group, "payload_order_id"
            ),
        }

        if "payload_status" in available:
            return (
                _group_records(
                    df, ["payload_status"], aggregate
                ),
                "payload_status",
            )

        return _single_aggregate(df, aggregate), None

    return None, None


def _gold_generic(df):
    available = set(df.columns)

    numeric_columns = [
        column
        for column in df.select_dtypes(include="number").columns
        if "_id" not in column.lower()
        and not column.lower().endswith("timestamp")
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

    group_column = next(
        (
            column for column in preferred_dimensions
            if column in available
        ),
        None,
    )

    def aggregate(group):
        result = {"record_count": len(group)}

        for column in numeric_columns[:4]:
            result[f"total_{column}"] = _sum_if_present(
                group, column
            )
            result[f"average_{column}"] = _average_if_present(
                group, column
            )

        return result

    if group_column:
        return (
            _group_records(df, [group_column], aggregate),
            group_column,
        )

    return _single_aggregate(df, aggregate), None


def build(silver_df: pd.DataFrame, dataset_name: str, run_id: str) -> dict:
    dataset = str(dataset_name).strip().lower()

    numeric_columns = silver_df.select_dtypes(
        include="number"
    ).columns.tolist()

    kpis = {"total_rows": int(len(silver_df))}

    for column in numeric_columns[:4]:
        values = pd.to_numeric(silver_df[column], errors="coerce")
        total = values.sum(min_count=1)
        average = values.mean()

        kpis[f"sum_{column}"] = (
            None if pd.isna(total) else round(float(total), 2)
        )
        kpis[f"avg_{column}"] = (
            None if pd.isna(average) else round(float(average), 2)
        )

    gold_df, group_column = _gold_shopsphere(
        silver_df, dataset
    )

    if gold_df is None:
        gold_df, group_column = _gold_generic(silver_df)

    db.write_table(
        "gold", dataset_name, gold_df, run_id=run_id
    )

    lineage.record(
        run_id,
        "silver",
        dataset_name,
        "gold",
        dataset_name,
        "dataset-aware business aggregation",
    )

    return {
        "df": gold_df,
        "kpis": kpis,
        "group_column": group_column,
    }
