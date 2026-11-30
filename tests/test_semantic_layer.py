"""Unit tests kiểm tra hợp đồng MetricFlow Semantic Layer và sinh SQL đa engine."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from include.semantic_layer import (
    explain_semantic_query,
    list_semantic_catalog,
)

MANIFEST_PATH = PROJECT_ROOT / "dbt" / "target" / "semantic_manifest.json"


@unittest.skipUnless(
    MANIFEST_PATH.exists(),
    "Bỏ qua khi chưa chạy 'dbt parse' để sinh dbt/target/semantic_manifest.json.",
)
class SemanticLayerTests(unittest.TestCase):
    def test_catalog_contains_all_expected_models_metrics_and_saved_queries(self) -> None:
        catalog = list_semantic_catalog(MANIFEST_PATH)

        self.assertEqual(
            set(catalog["semantic_models"]),
            {"orders", "order_items", "customers", "products", "sellers"},
        )

        metric_names = {m["name"] for m in catalog["metrics"]}
        expected_core_metrics = {
            "gmv",
            "net_delivered_revenue",
            "net_delivered_payment_value",
            "net_merchandise_revenue",
            "delivered_freight_cost",
            "freight_cost_share",
            "delivered_aov",
            "units_per_transaction",
            "order_loss_rate",
            "on_time_delivery_rate",
            "late_delivery_rate",
            "avg_actual_lead_time_days",
            "avg_delay_days_when_late",
            "avg_payment_approval_days",
            "avg_seller_handling_days",
            "avg_carrier_transit_days",
            "seller_late_dispatch_rate",
            "unique_customers",
            "returning_customers",
            "repeat_purchase_rate",
            "total_customer_ltv",
            "avg_customer_ltv",
            "avg_review_score",
            "item_merchandise_revenue",
            "item_units_sold",
        }
        self.assertTrue(expected_core_metrics.issubset(metric_names))
        self.assertGreaterEqual(len(metric_names), 36)

        saved_query_names = {sq["name"] for sq in catalog["saved_queries"]}
        self.assertEqual(
            saved_query_names,
            {
                "executive_monthly_kpis",
                "logistics_sla_by_customer_state",
                "seller_sla_by_seller_state",
                "category_merchandise_performance",
                "customer_segment_ltv_summary",
            },
        )

    def test_every_metric_compiles_on_both_duckdb_and_redshift(self) -> None:
        catalog = list_semantic_catalog(MANIFEST_PATH)
        metric_names = [m["name"] for m in catalog["metrics"]]
        self.assertGreater(len(metric_names), 0)

        for backend in ("redshift", "duckdb"):
            for metric_name in metric_names:
                with self.subTest(backend=backend, metric=metric_name):
                    sql = explain_semantic_query(
                        manifest_path=MANIFEST_PATH,
                        backend=backend,
                        metrics=[metric_name],
                    )
                    self.assertIn("SELECT", sql.upper())

    def test_explain_generates_valid_redshift_and_duckdb_sql_for_cross_model_sla(self) -> None:
        for backend in ("redshift", "duckdb"):
            sql = explain_semantic_query(
                manifest_path=MANIFEST_PATH,
                backend=backend,
                metrics=[
                    "net_delivered_revenue",
                    "on_time_delivery_rate",
                    "avg_payment_approval_days",
                    "avg_seller_handling_days",
                    "avg_carrier_transit_days",
                ],
                group_by=["customer__customer_state"],
            )
            self.assertIn("fct_orders", sql)
            self.assertIn("dim_customers", sql)
            self.assertIn("customer_state", sql)

    def test_explain_seller_and_category_cross_model_joins(self) -> None:
        for backend in ("redshift", "duckdb"):
            sql_seller = explain_semantic_query(
                manifest_path=MANIFEST_PATH,
                backend=backend,
                metrics=["item_merchandise_revenue", "seller_late_dispatch_rate"],
                group_by=["seller__seller_state"],
            )
            self.assertIn("fct_order_items", sql_seller)
            self.assertIn("dim_sellers", sql_seller)

            sql_category = explain_semantic_query(
                manifest_path=MANIFEST_PATH,
                backend=backend,
                metrics=["item_merchandise_revenue", "item_units_sold"],
                group_by=["product__category_name"],
            )
            self.assertIn("fct_order_items", sql_category)
            self.assertIn("dim_products", sql_category)

    def test_all_saved_queries_compile_cleanly_on_both_backends(self) -> None:
        catalog = list_semantic_catalog(MANIFEST_PATH)
        for backend in ("redshift", "duckdb"):
            for sq in catalog["saved_queries"]:
                with self.subTest(backend=backend, saved_query=sq["name"]):
                    sql = explain_semantic_query(
                        manifest_path=MANIFEST_PATH,
                        backend=backend,
                        saved_query_name=sq["name"],
                    )
                    self.assertTrue(
                        len(sql.strip()) > 0,
                        f"Saved query {sq['name']} ({backend}) không sinh được SQL",
                    )


if __name__ == "__main__":
    unittest.main()
