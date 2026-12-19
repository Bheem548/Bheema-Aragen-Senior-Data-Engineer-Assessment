import csv
import tempfile
import unittest
from pathlib import Path

from lakehouse.data_generator import generate_demo_files


class DataGeneratorTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.root = Path(self.temp_dir.name)
        self.products_file = self.root / "products_source.csv"
        self.output_dir = self.root / "generated"
        rows = [
            {
                "ProductKey": 100 + i,
                "ProductSubcategoryKey": 10 + i,
                "ProductSKU": f"SKU-{i}",
                "ProductName": f"Product {i}",
                "ModelName": f"Model {i}",
                "ProductDescription": "Test product",
                "ProductColor": "Blue",
                "ProductSize": "M",
                "ProductStyle": "U",
                "ProductCost": 12.50 + i,
                "ProductPrice": 25.00 + i,
            }
            for i in range(5)
        ]
        with self.products_file.open("w", newline="", encoding="utf-8") as handle:
            writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)
        self.counts = generate_demo_files(self.output_dir, self.products_file)

    def tearDown(self):
        self.temp_dir.cleanup()

    @staticmethod
    def read_rows(path: Path):
        with path.open(newline="", encoding="utf-8") as handle:
            return list(csv.DictReader(handle))

    def test_more_than_100k_order_lines_and_related_tables(self):
        self.assertEqual(self.counts["sales_order_lines.csv"], 120_120)
        self.assertEqual(self.counts["sales_order_lines_delta.csv"], 1_850)
        self.assertEqual(self.counts["products.csv"], 5)
        self.assertEqual(self.counts["customers.csv"], 2500)
        self.assertEqual(self.counts["sales_orders.csv"], 20_000)
        self.assertTrue((self.output_dir / "sales_orders_delta.csv").exists())
        self.assertTrue((self.output_dir / "sales_order_lines_delta.csv").exists())

    def test_duplicates_nulls_and_incremental_schema(self):
        base_lines = self.read_rows(self.output_dir / "sales_order_lines.csv")
        delta_lines = self.read_rows(self.output_dir / "sales_order_lines_delta.csv")
        business_keys = [(row["sales_order_id"], row["line_number"]) for row in base_lines]

        self.assertGreater(len(business_keys), len(set(business_keys)))
        self.assertTrue(any(row["order_qty"] == "" for row in base_lines))
        self.assertIn("sales_channel", delta_lines[0])
        self.assertEqual(sum(row["op"] == "DELETE" for row in delta_lines), 100)
        self.assertEqual(sum(row["op"] == "UPSERT" for row in delta_lines), 1_750)
        self.assertGreater(len({(r["sales_order_id"], r["line_number"]) for r in delta_lines}), 1_200)

    def test_incremental_feed_contains_late_arriving_events(self):
        order_rows = self.read_rows(self.output_dir / "sales_orders_delta.csv")
        line_rows = self.read_rows(self.output_dir / "sales_order_lines_delta.csv")
        self.assertTrue(order_rows)
        self.assertTrue(line_rows)
        late_row = next(
            row for row in line_rows
            if row["sales_channel"] == "Online" and int(row["sales_order_id"]) >= 120000
        )
        self.assertTrue(late_row["order_qty"])
        self.assertTrue(late_row["source_updated_at"].startswith("20"))
        self.assertGreaterEqual(int(late_row["sales_order_id"]), 120000)


if __name__ == "__main__":
    unittest.main()
