import os
import re
import io
import json
import hashlib
import hmac
from pathlib import Path
from datetime import datetime, timezone
from typing import Any

import pandas as pd

from fastapi import (
    FastAPI, HTTPException, Header, Depends,
    Request, UploadFile, File, Form
)
from pydantic import BaseModel, Field

from ingestion.event_store import (
    initialize,
    enqueue_events,
    get_stats,
)


MAX_FILE_BYTES = 20 * 1024 * 1024
MAX_FILE_RECORDS = 10000


def slug(value: str) -> str:
    value = re.sub(r"[^a-zA-Z0-9]+", "_", value.strip().lower())
    value = value.strip("_")[:60]

    if not value:
        raise ValueError("Source or dataset name cannot be empty.")

    if value[0].isdigit():
        value = "d_" + value

    return value


class IngestEvent(BaseModel):
    event_id: str = Field(min_length=1, max_length=256)
    source: str = Field(default="external_api", min_length=1, max_length=100)
    dataset: str | None = None
    event_type: str = Field(default="generic.event", max_length=150)
    event_timestamp: str | None = None
    schema_version: str = Field(default="1.0", max_length=50)
    payload: dict[str, Any]


class EventBatch(BaseModel):
    events: list[IngestEvent] = Field(min_length=1, max_length=1000)


def authorize_request(
    request: Request,
    x_api_key: str | None = Header(default=None),
):
    expected = os.getenv("DATADOCTOR_INGEST_API_KEY", "")

    if expected:
        if not x_api_key or not hmac.compare_digest(
            x_api_key, expected
        ):
            raise HTTPException(
                status_code=401,
                detail="Invalid ingestion API key.",
            )
    else:
        # Development mode: local requests only.
        client_host = request.client.host if request.client else ""
        if client_host not in {
            "127.0.0.1", "::1", "localhost", "testclient"
        }:
            raise HTTPException(
                status_code=403,
                detail="Configure an ingestion API key for remote access.",
            )


app = FastAPI(
    title="DataDoctorAI Universal Ingestion Gateway",
    description="Accept events and files from external data sources.",
    version="1.0.0",
    dependencies=[Depends(authorize_request)],
)


def normalize_event(event: IngestEvent) -> dict:
    source = slug(event.source)
    dataset = slug(event.dataset or source)

    return {
        "event_id": event.event_id.strip(),
        "source": source,
        "dataset": dataset,
        "event_type": event.event_type,
        "event_timestamp": (
            event.event_timestamp
            or datetime.now(timezone.utc).isoformat()
        ),
        "schema_version": event.schema_version,
        "payload": event.payload,
    }


@app.on_event("startup")
def startup():
    initialize()


@app.get("/api/v1/health")
def health():
    return {
        "application": "DataDoctorAI Ingestion Gateway",
        "status": "healthy",
        "version": app.version,
    }


@app.post("/api/v1/events", status_code=202)
def ingest_event(event: IngestEvent):
    try:
        record = normalize_event(event)
        result = enqueue_events([record])
        return {
            "status": "accepted",
            "source": record["source"],
            **result,
        }
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))


@app.post("/api/v1/events/batch", status_code=202)
def ingest_batch(batch: EventBatch):
    try:
        records = [normalize_event(e) for e in batch.events]
        result = enqueue_events(records)

        return {
            "status": "accepted",
            **result,
        }
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))


@app.post("/api/v1/files", status_code=202)
async def ingest_file(
    file: UploadFile = File(...),
    source: str = Form(default="file_upload"),
    dataset: str | None = Form(default=None),
):
    filename = Path(file.filename or "upload").name
    extension = Path(filename).suffix.lower()

    supported = {".csv", ".json", ".jsonl", ".ndjson"}

    if extension not in supported:
        raise HTTPException(
            status_code=415,
            detail=f"Supported formats currently: {sorted(supported)}",
        )

    content = await file.read(MAX_FILE_BYTES + 1)

    if len(content) > MAX_FILE_BYTES:
        raise HTTPException(
            status_code=413,
            detail="File exceeds the 20 MB development upload limit.",
        )

    try:
        if extension == ".csv":
            frame = pd.read_csv(io.BytesIO(content))
            frame = frame.astype(object).where(pd.notna(frame), None)
            records = frame.to_dict(orient="records")

        elif extension in {".jsonl", ".ndjson"}:
            records = [
                json.loads(line)
                for line in content.decode("utf-8-sig").splitlines()
                if line.strip()
            ]

        else:
            parsed = json.loads(content.decode("utf-8-sig"))

            if isinstance(parsed, list):
                records = parsed
            elif isinstance(parsed, dict) and isinstance(
                parsed.get("records"), list
            ):
                records = parsed["records"]
            elif isinstance(parsed, dict):
                records = [parsed]
            else:
                raise ValueError("JSON must contain an object or list of objects.")

        if not records:
            raise ValueError("The uploaded file contains no records.")

        if len(records) > MAX_FILE_RECORDS:
            raise ValueError(
                f"Maximum {MAX_FILE_RECORDS:,} records per upload."
            )

        source_name = slug(source)
        dataset_name = slug(dataset or Path(filename).stem)

        file_hash = hashlib.sha256(content).hexdigest()
        normalized = []

        for index, row in enumerate(records):
            if not isinstance(row, dict):
                row = {"value": row}

            serialized = json.dumps(
                row, sort_keys=True, ensure_ascii=False, default=str
            )

            event_hash = hashlib.sha256(
                f"{file_hash}:{index}:{serialized}".encode("utf-8")
            ).hexdigest()

            normalized.append({
                "event_id": f"file_{event_hash}",
                "source": source_name,
                "dataset": dataset_name,
                "event_type": "file.row",
                "event_timestamp": datetime.now(
                    timezone.utc
                ).isoformat(),
                "schema_version": "file-v1",
                "payload": row,
            })

        result = enqueue_events(normalized)

        return {
            "status": "accepted",
            "filename": filename,
            "file_hash": file_hash,
            **result,
        }

    except (ValueError, UnicodeDecodeError, pd.errors.ParserError) as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except json.JSONDecodeError as exc:
        raise HTTPException(status_code=400, detail=str(exc))


@app.get("/api/v1/stats")
def ingestion_stats():
    return get_stats()


@app.get("/api/v1/sources")
def list_sources():
    return get_stats()["sources"]
