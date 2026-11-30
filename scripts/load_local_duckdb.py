"""Nạp 9 CSV Olist từ data/ vào DuckDB local (schema raw_data) với chi phí $0."""

from __future__ import annotations

import os
from pathlib import Path

RAW_TABLE_FILES: dict[str, str] = {
    "orders": "olist_orders_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "order_payments": "olist_order_payments_dataset.csv",
    "order_reviews": "olist_order_reviews_dataset.csv",
    "customers": "olist_customers_dataset.csv",
    "products": "olist_products_dataset.csv",
    "sellers": "olist_sellers_dataset.csv",
    "product_category_name_translation": "product_category_name_translation.csv",
    "geolocation": "olist_geolocation_dataset.csv",
}


def load_olist_csvs_to_duckdb(
    data_dir: Path,
    db_path: Path,
) -> dict[str, int]:
    """Đọc 9 CSV vào schema raw_data trong DuckDB và trả về số dòng mỗi bảng."""
    import duckdb  # lazy import để unit test không phụ thuộc duckdb khi chỉ compile

    if not data_dir.exists():
        raise FileNotFoundError(f"Không tìm thấy thư mục dữ liệu: {data_dir}")

    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = duckdb.connect(str(db_path))
    row_counts: dict[str, int] = {}

    try:
        conn.execute("CREATE SCHEMA IF NOT EXISTS raw_data;")
        for table_name, filename in RAW_TABLE_FILES.items():
            csv_path = (data_dir / filename).resolve()
            if not csv_path.exists():
                raise FileNotFoundError(f"Thiếu file CSV nguồn: {csv_path}")

            safe_path = csv_path.as_posix().replace("'", "''")
            conn.execute(
                f"""
                CREATE OR REPLACE TABLE raw_data.{table_name} AS
                SELECT * FROM read_csv_auto('{safe_path}', header=true);
                """
            )
            count_row = conn.execute(
                f"SELECT COUNT(*) FROM raw_data.{table_name};"
            ).fetchone()
            row_counts[table_name] = int(count_row[0]) if count_row else 0
            print(f"Loaded raw_data.{table_name}: {row_counts[table_name]:,} rows")
    finally:
        conn.close()

    return row_counts


def main() -> None:
    project_root = Path(__file__).resolve().parent.parent
    data_dir = Path(os.getenv("OLIST_DATA_DIR", str(project_root / "data")))
    db_path = Path(
        os.getenv("DUCKDB_PATH", str(project_root / "local_warehouse" / "olist.duckdb"))
    )
    counts = load_olist_csvs_to_duckdb(data_dir=data_dir, db_path=db_path)
    total = sum(counts.values())
    print(f"✅ Hoàn tất nạp {len(counts)} bảng ({total:,} dòng) vào {db_path}")


if __name__ == "__main__":
    main()
