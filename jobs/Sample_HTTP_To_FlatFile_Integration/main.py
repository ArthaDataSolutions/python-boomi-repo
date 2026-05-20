"""
Generated from Dell Boomi process: Sample_HTTP_To_FlatFile_Integration

Reads JSON data from an HTTP endpoint, maps it to a flat-file (CSV) structure,
and writes the output to disk.
"""

import json
import logging
import os
from pathlib import Path
from typing import Any

import pandas as pd
import requests
from prefect import flow, task

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


@task(name="Get_Orders_HTTP")
def get_orders_http(
    url: str = "https://api.example.com/orders",
    timeout_seconds: int = 30,
) -> list[dict[str, Any]]:
    response = requests.get(
        url,
        headers={"Accept": "application/json", "Content-Type": "application/json"},
        timeout=timeout_seconds,
    )
    response.raise_for_status()

    payload = response.json()

    # Normalize common API response shapes into a list of records.
    if isinstance(payload, list):
        records = payload
    elif isinstance(payload, dict):
        if isinstance(payload.get("orders"), list):
            records = payload["orders"]
        elif isinstance(payload.get("data"), list):
            records = payload["data"]
        else:
            # Treat a single JSON object as one record.
            records = [payload]
    else:
        raise ValueError(f"Unsupported JSON payload type: {type(payload).__name__}")

    logger.info("Retrieved %s order record(s) from HTTP endpoint", len(records))
    return records


@task(name="Map_Orders_To_CSV")
def map_orders_to_csv(order_records: list[dict[str, Any]]) -> pd.DataFrame:
    if not order_records:
        logger.warning("No order records received; returning empty DataFrame")
        return pd.DataFrame()

    # Flatten nested JSON structures into a tabular format suitable for CSV output.
    orders_dataframe = pd.json_normalize(order_records, sep="_")

    # Convert complex Python objects to JSON strings so CSV output remains valid.
    for column_name in orders_dataframe.columns:
        orders_dataframe[column_name] = orders_dataframe[column_name].apply(
            lambda value: json.dumps(value, ensure_ascii=False)
            if isinstance(value, (dict, list))
            else value
        )

    logger.info(
        "Mapped %s order record(s) into DataFrame with %s column(s)",
        len(orders_dataframe),
        len(orders_dataframe.columns),
    )
    return orders_dataframe


@task(name="Write_Orders_CSV")
def write_orders_csv(
    orders_dataframe: pd.DataFrame,
    output_path: str = "output/orders.csv",
) -> str:
    output_file = Path(output_path)
    output_file.parent.mkdir(parents=True, exist_ok=True)

    orders_dataframe.to_csv(output_file, index=False)

    logger.info("Wrote CSV output to %s", output_file.resolve())
    return str(output_file.resolve())


@flow(name="Sample_HTTP_To_FlatFile_Integration")
def Sample_HTTP_To_FlatFile_Integration() -> None:
    logger.info("Starting Sample_HTTP_To_FlatFile_Integration")

    order_records = get_orders_http()
    orders_dataframe = map_orders_to_csv(order_records)
    write_orders_csv(orders_dataframe)

    logger.info("Completed Sample_HTTP_To_FlatFile_Integration")


if __name__ == "__main__":
    Sample_HTTP_To_FlatFile_Integration()