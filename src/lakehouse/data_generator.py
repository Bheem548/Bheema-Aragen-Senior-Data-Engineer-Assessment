"""Create a repeatable AdventureWorks-shaped dataset with CDC edge cases."""

from __future__ import annotations

import csv
import random
from collections.abc import Iterable
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

PRODUCT_SOURCE_URL = (
    "https://raw.githubusercontent.com/mustafaabdelaziz/"
    "Adventureworks_Data_Exploration/main/AdventureWorks_Products.csv"
)

CUSTOMER_FIELDS = [
    "source_row_id", "customer_id", "first_name", "last_name", "email",
    "region", "signup_date",
]
ORDER_FIELDS = [
    "source_row_id", "sales_order_id", "customer_id", "order_date", "status",
    "source_updated_at", "op",
]
LINE_FIELDS = [
    "source_row_id", "sales_order_id", "line_number", "product_id", "order_qty",
    "unit_price", "discount_amount", "source_updated_at", "op",
]
DELTA_LINE_FIELDS = LINE_FIELDS + ["sales_channel"]


def _write_csv(path: Path, fieldnames: list[str], rows: Iterable[dict]) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    count = 0
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            writer.writerow(row)
            count += 1
    return count


def load_product_source(source_csv: Path) -> list[dict[str, str]]:
    """Read the public AdventureWorks Products extract and normalise key fields."""
    with source_csv.open(newline="", encoding="utf-8-sig") as handle:
        rows = list(csv.DictReader(handle))
    products = [
        row for row in rows
        if row.get("ProductKey") and row.get("ProductName")
    ]
    if not products:
        raise ValueError(f"No usable AdventureWorks products in {source_csv}")
    return products


def generate_demo_files(output_dir: Path, product_source_csv: Path) -> dict[str, int]:
    """Generate files deterministically apart from the current CDC event timestamp.

    The same output directory and source file always produce the same business keys,
    source row IDs, duplicate patterns and data defects. CDC timestamps are assigned
    at generation time so an incremental event is newer than a previous run.
    """
    rng = random.Random(20261216)
    products = load_product_source(product_source_csv)
    product_ids = [int(row["ProductKey"]) for row in products]
    price_by_product = {
        int(row["ProductKey"]): float(row.get("ProductPrice") or 10.0)
        for row in products
    }

    counts: dict[str, int] = {}
    product_out = []
    for i, source in enumerate(products, start=1):
        product_out.append({**source, "source_row_id": i})
    counts["products.csv"] = _write_csv(
        output_dir / "products.csv", [*products[0].keys(), "source_row_id"], product_out
    )

    customer_rows = []
    regions = ["North", "South", "East", "West", "Central"]
    first_names = ["Ava", "Noah", "Mia", "Ethan", "Isha", "Arjun", "Olivia", "Liam"]
    last_names = ["Shah", "Rao", "Patel", "Smith", "Kumar", "Jones", "Reddy", "Brown"]
    for customer_id in range(1, 2501):
        first = rng.choice(first_names)
        last = rng.choice(last_names)
        customer_rows.append({
            "source_row_id": customer_id,
            "customer_id": customer_id,
            "first_name": first,
            "last_name": last,
            "email": f"customer{customer_id}@example.local",
            "region": regions[customer_id % len(regions)],
            "signup_date": (date(2021, 1, 1) + timedelta(days=customer_id % 1400)).isoformat(),
        })
    counts["customers.csv"] = _write_csv(
        output_dir / "customers.csv", CUSTOMER_FIELDS, customer_rows
    )

    base_order_count = 20_000
    order_rows = []
    order_lookup: dict[int, tuple[int, date]] = {}
    order_base_date = date(2023, 1, 1)
    for idx in range(base_order_count):
        order_id = 100_000 + idx
        customer_id = 1 + (idx * 17) % 2500
        order_date = order_base_date + timedelta(days=(idx * 7) % 1000)
        order_lookup[order_id] = (customer_id, order_date)
        order_rows.append({
            "source_row_id": idx + 1,
            "sales_order_id": order_id,
            "customer_id": customer_id,
            "order_date": order_date.isoformat(),
            "status": "Shipped" if idx % 9 else "Complete",
            "source_updated_at": datetime.combine(
                order_date + timedelta(days=1), datetime.min.time(), tzinfo=UTC
            ).isoformat(),
            "op": "UPSERT",
        })
    counts["sales_orders.csv"] = _write_csv(
        output_dir / "sales_orders.csv", ORDER_FIELDS, order_rows
    )

    base_line_count = 120_000
    base_lines: list[dict] = []
    line_by_key: dict[tuple[int, int], dict] = {}
    for idx in range(base_line_count):
        order_id = 100_000 + idx // 6
        line_number = idx % 6 + 1
        customer_id, order_date = order_lookup[order_id]
        product_id = rng.choice(product_ids)
        product_price = price_by_product.get(product_id, 25.0)
        unit_price = round(product_price * rng.uniform(0.88, 1.12), 2)
        quantity = rng.randint(1, 10)
        discount = round(unit_price * quantity * rng.choice([0, 0.02, 0.05, 0.10]), 2)

        # Deliberate source defects; the Silver layer should quarantine/filter them.
        if idx % 997 == 0:
            quantity_value = ""
        else:
            quantity_value = quantity
        if idx % 1889 == 0:
            price_value = -1
        else:
            price_value = unit_price
        if idx % 2231 == 0:
            product_value = ""
        else:
            product_value = product_id

        row = {
            "source_row_id": idx + 1,
            "sales_order_id": order_id,
            "line_number": line_number,
            "product_id": product_value,
            "order_qty": quantity_value,
            "unit_price": price_value,
            "discount_amount": discount,
            "source_updated_at": datetime.combine(
                order_date + timedelta(days=1), datetime.min.time(), tzinfo=UTC
            ).isoformat(),
            "op": "UPSERT",
        }
        base_lines.append(row)
        line_by_key[(order_id, line_number)] = row

    # Inject repeated business keys while retaining unique source-row identities.
    next_source_row_id = base_line_count + 1
    for original in base_lines[::1000]:
        duplicate = dict(original)
        duplicate["source_row_id"] = next_source_row_id
        next_source_row_id += 1
        base_lines.append(duplicate)

    counts["sales_order_lines.csv"] = _write_csv(
        output_dir / "sales_order_lines.csv", LINE_FIELDS, base_lines
    )

    event_time = datetime.now(UTC).replace(microsecond=0)
    delta_rows: list[dict] = []
    delta_source_id = 1

    # Updates to existing records: old order dates, newer source_updated_at values.
    for idx in range(500):
        source = line_by_key[(100_000 + idx // 6, idx % 6 + 1)]
        updated = dict(source)
        updated.update({
            "source_row_id": delta_source_id,
            "unit_price": round(float(source["unit_price"] or 25) * 1.03, 2),
            "discount_amount": round(float(source["discount_amount"] or 0) + 0.25, 2),
            "source_updated_at": (event_time - timedelta(minutes=30)).isoformat(),
            "op": "UPSERT",
            "sales_channel": "Online" if idx % 2 == 0 else "Retail",
        })
        delta_rows.append(updated)
        delta_source_id += 1

    # Late-arriving inserts: the business date is old, but the change event is recent.
    delta_order_rows = []
    first_new_order_id = 120_000
    new_line_count = 1_200
    new_order_count = (new_line_count + 5) // 6
    for order_idx in range(new_order_count):
        order_id = first_new_order_id + order_idx
        customer_id = 1 + (order_idx * 29) % 2500
        old_order_date = date(2024, 4, 1) + timedelta(days=order_idx % 180)
        delta_order_rows.append({
            "source_row_id": order_idx + 1,
            "sales_order_id": order_id,
            "customer_id": customer_id,
            "order_date": old_order_date.isoformat(),
            "status": "Shipped",
            "source_updated_at": (event_time - timedelta(minutes=10)).isoformat(),
            "op": "UPSERT",
        })
        order_lookup[order_id] = (customer_id, old_order_date)

    for idx in range(new_line_count):
        order_id = first_new_order_id + idx // 6
        line_number = idx % 6 + 1
        product_id = rng.choice(product_ids)
        price = round(price_by_product.get(product_id, 30.0) * rng.uniform(0.9, 1.1), 2)
        qty = rng.randint(1, 8)
        delta_rows.append({
            "source_row_id": delta_source_id,
            "sales_order_id": order_id,
            "line_number": line_number,
            "product_id": product_id,
            "order_qty": qty,
            "unit_price": price,
            "discount_amount": round(price * qty * 0.03, 2),
            "source_updated_at": (event_time - timedelta(minutes=10)).isoformat(),
            "op": "UPSERT",
            "sales_channel": "Online",
        })
        delta_source_id += 1

    # Delete events for existing keys.
    for idx in range(100):
        order_id = 100_000 + (600 + idx) // 6
        line_number = (600 + idx) % 6 + 1
        source = line_by_key[(order_id, line_number)]
        deleted = dict(source)
        deleted.update({
            "source_row_id": delta_source_id,
            "source_updated_at": (event_time - timedelta(minutes=5)).isoformat(),
            "op": "DELETE",
            "sales_channel": "Online",
        })
        delta_rows.append(deleted)
        delta_source_id += 1

    # Duplicate a subset of CDC events to exercise source deduplication.
    for original in delta_rows[:50]:
        duplicate = dict(original)
        duplicate["source_row_id"] = delta_source_id
        delta_rows.append(duplicate)
        delta_source_id += 1

    counts["sales_orders_delta.csv"] = _write_csv(
        output_dir / "sales_orders_delta.csv", ORDER_FIELDS, delta_order_rows
    )
    counts["sales_order_lines_delta.csv"] = _write_csv(
        output_dir / "sales_order_lines_delta.csv", DELTA_LINE_FIELDS, delta_rows
    )
    return counts
