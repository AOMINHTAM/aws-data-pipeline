"""CLI truy vấn dbt MetricFlow Semantic Layer trên DuckDB local ($0) hoặc Redshift."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from include.semantic_layer import (
    explain_semantic_query,
    list_semantic_catalog,
    run_semantic_query,
)


def _split_csv_arg(raw_value: str) -> list[str]:
    return [item.strip() for item in raw_value.split(",") if item.strip()]


def _parse_order_by_arg(raw_value: str) -> list[str]:
    items: list[str] = []
    for item in _split_csv_arg(raw_value):
        if item.startswith("desc:"):
            items.append(f"-{item[5:].strip()}")
        else:
            items.append(item)
    return items


def _print_table(columns: list[str], rows: list[list[object]]) -> None:
    if not columns:
        print("(Không có cột trả về)")
        return
    try:
        from tabulate import tabulate

        print(tabulate(rows, headers=columns, tablefmt="github", floatfmt=".4f"))
    except ImportError:
        print(" | ".join(columns))
        for row in rows:
            print(" | ".join(str(cell) for cell in row))


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Truy vấn các chỉ số nghiệp vụ từ dbt MetricFlow Semantic Layer."
    )
    parser.add_argument(
        "--manifest",
        default=str(PROJECT_ROOT / "dbt" / "target" / "semantic_manifest.json"),
        help="Đường dẫn tới semantic_manifest.json",
    )
    parser.add_argument(
        "--backend",
        choices=["duckdb", "redshift"],
        default="duckdb",
        help="Engine thực thi SQL (mặc định: duckdb $0 local)",
    )
    parser.add_argument(
        "--duckdb-path",
        default=str(PROJECT_ROOT / "local_warehouse" / "olist.duckdb"),
        help="Đường dẫn file DuckDB local khi dùng --backend duckdb",
    )
    parser.add_argument(
        "--list",
        action="store_true",
        help="Liệt kê toàn bộ semantic models, metrics và saved queries",
    )
    parser.add_argument(
        "--metrics",
        default="",
        help="Danh sách metrics, cách nhau bởi dấu phẩy",
    )
    parser.add_argument(
        "--group-by",
        default="",
        help="Danh sách dimensions/entities, cách nhau bởi dấu phẩy",
    )
    parser.add_argument(
        "--where",
        action="append",
        default=[],
        help="Bộ lọc SQL theo MetricFlow syntax",
    )
    parser.add_argument(
        "--order-by",
        default="",
        help="Cột sắp xếp ('desc:col' hoặc '--order-by=-col' để giảm dần)",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Giới hạn số dòng trả về",
    )
    parser.add_argument("--saved-query", default="", help="Tên saved_query cần chạy")
    parser.add_argument(
        "--explain",
        action="store_true",
        help="Chỉ biên dịch và in câu SQL sinh ra bởi MetricFlow (không chạy DB)",
    )
    parser.add_argument(
        "--format",
        choices=["table", "json"],
        default="table",
        help="Định dạng hiển thị kết quả",
    )

    args = parser.parse_args()
    manifest_path = Path(args.manifest)

    if args.list:
        catalog = list_semantic_catalog(manifest_path)
        if args.format == "json":
            print(json.dumps(catalog, indent=2, ensure_ascii=False, default=str))
            return
        print(f"Semantic Models ({len(catalog['semantic_models'])}): {catalog['semantic_models']}")
        print(f"\nMetrics ({len(catalog['metrics'])}):")
        for item in catalog["metrics"]:
            print(f"  - {item['name']} [{item['type']}]: {item['description']}")
        print(f"\nSaved Queries ({len(catalog['saved_queries'])}):")
        for sq in catalog["saved_queries"]:
            print(f"  - {sq['name']}: metrics={sq['metrics']} | group_by={sq['group_by']}")
        return

    metrics = _split_csv_arg(args.metrics) if args.metrics else None
    group_by = _split_csv_arg(args.group_by) if args.group_by else None
    order_by = _parse_order_by_arg(args.order_by) if args.order_by else None
    saved_query_name = args.saved_query.strip() or None

    if args.explain:
        sql = explain_semantic_query(
            manifest_path=manifest_path,
            backend=args.backend,
            metrics=metrics,
            group_by=group_by,
            where=args.where or None,
            order_by=order_by,
            limit=args.limit,
            saved_query_name=saved_query_name,
        )
        print(sql)
        return

    result = run_semantic_query(
        manifest_path=manifest_path,
        backend=args.backend,
        duckdb_path=Path(args.duckdb_path),
        metrics=metrics,
        group_by=group_by,
        where=args.where or None,
        order_by=order_by,
        limit=args.limit,
        saved_query_name=saved_query_name,
    )
    if args.format == "json":
        print(json.dumps(result, indent=2, ensure_ascii=False, default=str))
    else:
        _print_table(result["columns"], result["rows"])


if __name__ == "__main__":
    main()
