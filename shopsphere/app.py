import os
import json
import time
import uuid
import sqlite3
import threading
import urllib.request
import urllib.error

from pathlib import Path
from datetime import datetime, timezone
from contextlib import asynccontextmanager
from typing import Literal

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field


BASE_DIR = Path(__file__).resolve().parents[1]
DB_PATH = BASE_DIR / "database" / "shopsphere.sqlite3"

INGEST_URL = os.getenv(
    "DATADOCTOR_INGEST_URL",
    "http://127.0.0.1:8090/api/v1/events",
)

INGEST_API_KEY = os.getenv("DATADOCTOR_INGEST_API_KEY", "")

stop_event = threading.Event()
publisher_thread = None


def connect():
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(str(DB_PATH), timeout=30)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA foreign_keys=ON")
    return con


def now_utc():
    return datetime.now(timezone.utc).isoformat()


def initialize():
    with connect() as con:
        con.executescript("""
        CREATE TABLE IF NOT EXISTS customers (
            customer_id TEXT PRIMARY KEY,
            name TEXT NOT NULL,
            email TEXT NOT NULL,
            created_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS products (
            product_id TEXT PRIMARY KEY,
            name TEXT NOT NULL,
            price REAL NOT NULL,
            stock INTEGER NOT NULL,
            updated_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS orders (
            order_id TEXT PRIMARY KEY,
            customer_id TEXT NOT NULL,
            product_id TEXT NOT NULL,
            quantity INTEGER NOT NULL,
            amount REAL NOT NULL,
            status TEXT NOT NULL,
            created_at TEXT NOT NULL,
            FOREIGN KEY(customer_id) REFERENCES customers(customer_id),
            FOREIGN KEY(product_id) REFERENCES products(product_id)
        );

        CREATE TABLE IF NOT EXISTS payments (
            payment_id TEXT PRIMARY KEY,
            order_id TEXT NOT NULL,
            amount REAL NOT NULL,
            status TEXT NOT NULL,
            created_at TEXT NOT NULL,
            FOREIGN KEY(order_id) REFERENCES orders(order_id)
        );

        CREATE TABLE IF NOT EXISTS shipments (
            shipment_id TEXT PRIMARY KEY,
            order_id TEXT NOT NULL,
            status TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            FOREIGN KEY(order_id) REFERENCES orders(order_id)
        );

        CREATE TABLE IF NOT EXISTS outbox (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            event_id TEXT NOT NULL UNIQUE,
            event_json TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'pending',
            attempts INTEGER NOT NULL DEFAULT 0,
            next_attempt_at REAL NOT NULL DEFAULT 0,
            created_at REAL NOT NULL,
            updated_at REAL NOT NULL,
            published_at REAL,
            last_error TEXT
        );

        CREATE INDEX IF NOT EXISTS idx_outbox_pending
        ON outbox(status, next_attempt_at, id);
        """)

        # Recover publisher claims abandoned by a previous process.
        con.execute("""
            UPDATE outbox
            SET status='pending', updated_at=?
            WHERE status='publishing' AND updated_at < ?
        """, (time.time(), time.time() - 60))

        con.commit()


def create_outbox_event(
    con,
    dataset: str,
    event_type: str,
    payload: dict,
):
    event_id = str(uuid.uuid4())

    event = {
        "event_id": event_id,
        "source": "shopsphere",
        "dataset": dataset,
        "event_type": event_type,
        "event_timestamp": now_utc(),
        "schema_version": "1.0",
        "payload": payload,
    }

    timestamp = time.time()

    con.execute("""
        INSERT INTO outbox (
            event_id, event_json, status,
            created_at, updated_at
        )
        VALUES (?, ?, 'pending', ?, ?)
    """, (
        event_id,
        json.dumps(event, ensure_ascii=False),
        timestamp,
        timestamp,
    ))

    return event_id


def claim_outbox_event():
    with connect() as con:
        con.execute("BEGIN IMMEDIATE")

        row = con.execute("""
            SELECT *
            FROM outbox
            WHERE status='pending'
              AND next_attempt_at <= ?
            ORDER BY id
            LIMIT 1
        """, (time.time(),)).fetchone()

        if not row:
            con.commit()
            return None

        con.execute("""
            UPDATE outbox
            SET status='publishing',
                attempts=attempts+1,
                updated_at=?
            WHERE id=?
        """, (time.time(), row["id"]))

        claimed = con.execute(
            "SELECT * FROM outbox WHERE id=?",
            (row["id"],)
        ).fetchone()

        con.commit()
        return dict(claimed)


def send_event(event_json):
    body = event_json.encode("utf-8")

    headers = {
        "Content-Type": "application/json",
    }

    if INGEST_API_KEY:
        headers["X-API-Key"] = INGEST_API_KEY

    request = urllib.request.Request(
        INGEST_URL,
        data=body,
        headers=headers,
        method="POST",
    )

    with urllib.request.urlopen(request, timeout=10) as response:
        if response.status not in (200, 201, 202):
            raise RuntimeError(
                f"DataDoctorAI returned HTTP {response.status}"
            )

        return response.read().decode("utf-8")


def mark_published(row_id):
    with connect() as con:
        con.execute("""
            UPDATE outbox
            SET status='published',
                published_at=?,
                updated_at=?,
                last_error=NULL
            WHERE id=?
        """, (time.time(), time.time(), row_id))
        con.commit()


def mark_publish_failure(row, error):
    now = time.time()
    delay = min(60, 2 ** min(row["attempts"], 6))

    with connect() as con:
        con.execute("""
            UPDATE outbox
            SET status='pending',
                next_attempt_at=?,
                updated_at=?,
                last_error=?
            WHERE id=?
        """, (
            now + delay,
            now,
            str(error)[:1000],
            row["id"],
        ))
        con.commit()


def publisher_loop():
    print("[ShopSphere] Event publisher started.")
    print("[ShopSphere] DataDoctorAI endpoint:", INGEST_URL)

    while not stop_event.is_set():
        try:
            row = claim_outbox_event()

            if row is None:
                stop_event.wait(0.5)
                continue

            try:
                response = send_event(row["event_json"])
                mark_published(row["id"])

                print(
                    "[PUBLISHED]",
                    row["event_id"],
                    "| attempts:",
                    row["attempts"],
                )

            except Exception as exc:
                mark_publish_failure(row, exc)

                print(
                    "[PUBLISH RETRY]",
                    row["event_id"],
                    "|",
                    str(exc)[:200],
                )

        except Exception as exc:
            print("[PUBLISHER ERROR]", str(exc))
            stop_event.wait(2)

    print("[ShopSphere] Publisher stopped.")


class CustomerInput(BaseModel):
    name: str = Field(min_length=1, max_length=150)
    email: str = Field(min_length=3, max_length=200)


class ProductInput(BaseModel):
    name: str = Field(min_length=1, max_length=150)
    price: float = Field(gt=0)
    stock: int = Field(ge=0)


class OrderInput(BaseModel):
    customer_id: str
    product_id: str
    quantity: int = Field(gt=0)


class PaymentInput(BaseModel):
    status: Literal["success", "failed", "refunded"]


class ShipmentInput(BaseModel):
    status: Literal["packed", "shipped", "delivered", "cancelled"]


@asynccontextmanager
async def lifespan(app: FastAPI):
    global publisher_thread

    initialize()
    stop_event.clear()

    publisher_thread = threading.Thread(
        target=publisher_loop,
        name="shopsphere-outbox-publisher",
        daemon=True,
    )
    publisher_thread.start()

    yield

    stop_event.set()

    if publisher_thread:
        publisher_thread.join(timeout=5)


app = FastAPI(
    title="ShopSphere - Simulated Ecommerce Application",
    description=(
        "Independent ecommerce source application publishing "
        "business events to DataDoctorAI."
    ),
    version="1.0.0",
    lifespan=lifespan,
)


@app.get("/health")
def health():
    return {
        "application": "ShopSphere",
        "status": "healthy",
        "data_doctor_endpoint": INGEST_URL,
    }


@app.post("/api/v1/customers")
def create_customer(data: CustomerInput):
    customer_id = "CUS-" + uuid.uuid4().hex[:10].upper()
    created_at = now_utc()

    with connect() as con:
        con.execute("""
            INSERT INTO customers
            VALUES (?, ?, ?, ?)
        """, (
            customer_id,
            data.name,
            data.email,
            created_at,
        ))

        event_id = create_outbox_event(
            con,
            "customers",
            "CUSTOMER_CREATED",
            {
                "customer_id": customer_id,
                "name": data.name,
                "email": data.email,
            },
        )

        con.commit()

    return {
        "customer_id": customer_id,
        "event_id": event_id,
        "status": "created",
    }


@app.get("/api/v1/customers")
def list_customers():
    with connect() as con:
        rows = con.execute("""
            SELECT * FROM customers ORDER BY created_at DESC
        """).fetchall()

    return [dict(row) for row in rows]


@app.post("/api/v1/products")
def create_product(data: ProductInput):
    product_id = "PRD-" + uuid.uuid4().hex[:10].upper()
    updated_at = now_utc()

    with connect() as con:
        con.execute("""
            INSERT INTO products
            VALUES (?, ?, ?, ?, ?)
        """, (
            product_id,
            data.name,
            data.price,
            data.stock,
            updated_at,
        ))

        event_id = create_outbox_event(
            con,
            "products",
            "PRODUCT_CREATED",
            {
                "product_id": product_id,
                "name": data.name,
                "price": data.price,
                "stock": data.stock,
            },
        )

        con.commit()

    return {
        "product_id": product_id,
        "event_id": event_id,
        "status": "created",
    }


@app.get("/api/v1/products")
def list_products():
    with connect() as con:
        rows = con.execute("""
            SELECT * FROM products ORDER BY name
        """).fetchall()

    return [dict(row) for row in rows]


@app.post("/api/v1/orders")
def create_order(data: OrderInput):
    order_id = "ORD-" + uuid.uuid4().hex[:12].upper()
    created_at = now_utc()

    with connect() as con:
        customer = con.execute("""
            SELECT customer_id FROM customers
            WHERE customer_id=?
        """, (data.customer_id,)).fetchone()

        product = con.execute("""
            SELECT * FROM products WHERE product_id=?
        """, (data.product_id,)).fetchone()

        if not customer:
            raise HTTPException(404, "Customer not found.")

        if not product:
            raise HTTPException(404, "Product not found.")

        if product["stock"] < data.quantity:
            raise HTTPException(409, "Insufficient inventory.")

        amount = round(product["price"] * data.quantity, 2)
        remaining_stock = product["stock"] - data.quantity

        con.execute("""
            INSERT INTO orders
            VALUES (?, ?, ?, ?, ?, 'CREATED', ?)
        """, (
            order_id,
            data.customer_id,
            data.product_id,
            data.quantity,
            amount,
            created_at,
        ))

        con.execute("""
            UPDATE products SET stock=?, updated_at=?
            WHERE product_id=?
        """, (
            remaining_stock,
            created_at,
            data.product_id,
        ))

        order_event = create_outbox_event(
            con,
            "orders",
            "ORDER_CREATED",
            {
                "order_id": order_id,
                "customer_id": data.customer_id,
                "product_id": data.product_id,
                "quantity": data.quantity,
                "amount": amount,
                "currency": "INR",
                "status": "CREATED",
            },
        )

        inventory_event = create_outbox_event(
            con,
            "inventory",
            "INVENTORY_UPDATED",
            {
                "product_id": data.product_id,
                "quantity_change": -data.quantity,
                "remaining_stock": remaining_stock,
                "order_id": order_id,
            },
        )

        con.commit()

    return {
        "order_id": order_id,
        "amount": amount,
        "currency": "INR",
        "status": "created",
        "events": [order_event, inventory_event],
    }


@app.post("/api/v1/orders/{order_id}/payment")
def process_payment(order_id: str, data: PaymentInput):
    payment_id = "PAY-" + uuid.uuid4().hex[:10].upper()
    created_at = now_utc()

    with connect() as con:
        order = con.execute("""
            SELECT * FROM orders WHERE order_id=?
        """, (order_id,)).fetchone()

        if not order:
            raise HTTPException(404, "Order not found.")

        if data.status == "refunded" and order["status"] != "PAID":
            raise HTTPException(
                409, "Only paid orders can be refunded."
            )

        order_status = {
            "success": "PAID",
            "failed": "PAYMENT_FAILED",
            "refunded": "REFUNDED",
        }[data.status]

        con.execute("""
            INSERT INTO payments
            VALUES (?, ?, ?, ?, ?)
        """, (
            payment_id,
            order_id,
            order["amount"],
            data.status.upper(),
            created_at,
        ))

        con.execute("""
            UPDATE orders SET status=? WHERE order_id=?
        """, (order_status, order_id))

        event_id = create_outbox_event(
            con,
            "payments",
            "PAYMENT_" + data.status.upper(),
            {
                "payment_id": payment_id,
                "order_id": order_id,
                "amount": order["amount"],
                "currency": "INR",
                "status": data.status.upper(),
            },
        )

        con.commit()

    return {
        "payment_id": payment_id,
        "event_id": event_id,
        "order_status": order_status,
    }


@app.post("/api/v1/orders/{order_id}/shipment")
def update_shipment(order_id: str, data: ShipmentInput):
    shipment_id = "SHP-" + uuid.uuid4().hex[:10].upper()
    updated_at = now_utc()

    with connect() as con:
        order = con.execute("""
            SELECT * FROM orders WHERE order_id=?
        """, (order_id,)).fetchone()

        if not order:
            raise HTTPException(404, "Order not found.")

        if order["status"] != "PAID":
            raise HTTPException(
                409, "Shipment requires a successfully paid order."
            )

        con.execute("""
            INSERT INTO shipments
            VALUES (?, ?, ?, ?)
            ON CONFLICT(shipment_id) DO NOTHING
        """, (
            shipment_id,
            order_id,
            data.status.upper(),
            updated_at,
        ))

        event_id = create_outbox_event(
            con,
            "shipments",
            "SHIPMENT_" + data.status.upper(),
            {
                "shipment_id": shipment_id,
                "order_id": order_id,
                "status": data.status.upper(),
            },
        )

        con.commit()

    return {
        "shipment_id": shipment_id,
        "event_id": event_id,
        "status": data.status,
    }


@app.get("/api/v1/orders")
def list_orders():
    with connect() as con:
        rows = con.execute("""
            SELECT * FROM orders ORDER BY created_at DESC
        """).fetchall()

    return [dict(row) for row in rows]


@app.get("/api/v1/outbox/stats")
def outbox_stats():
    with connect() as con:
        rows = con.execute("""
            SELECT status, COUNT(*) AS count
            FROM outbox
            GROUP BY status
        """).fetchall()

        total = con.execute(
            "SELECT COUNT(*) FROM outbox"
        ).fetchone()[0]

        latest_error = con.execute("""
            SELECT last_error FROM outbox
            WHERE last_error IS NOT NULL
            ORDER BY id DESC LIMIT 1
        """).fetchone()

    return {
        "total_events": total,
        "by_status": {row["status"]: row["count"] for row in rows},
        "latest_error": (
            latest_error["last_error"] if latest_error else None
        ),
    }


@app.get("/api/v1/outbox")
def list_outbox(limit: int = 50):
    limit = max(1, min(limit, 200))

    with connect() as con:
        rows = con.execute("""
            SELECT
                event_id, status, attempts,
                created_at, published_at, last_error
            FROM outbox
            ORDER BY id DESC LIMIT ?
        """, (limit,)).fetchall()

    return [dict(row) for row in rows]
