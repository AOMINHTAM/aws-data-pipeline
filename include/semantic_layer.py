"""Trình kết nối và thực thi dbt MetricFlow Semantic Layer cho DuckDB local và Redshift."""

from __future__ import annotations

import datetime
import json
import os
from pathlib import Path
from typing import Any, Literal, Optional, Sequence

from metricflow.data_table.mf_table import MetricFlowDataTable
from metricflow.engine.metricflow_engine import MetricFlowEngine, MetricFlowQueryRequest
from metricflow.protocols.sql_client import SqlClient, SqlEngine
from metricflow.sql.render.duckdb_renderer import DuckDbSqlPlanRenderer
from metricflow.sql.render.redshift import RedshiftSqlPlanRenderer
from metricflow.sql.render.sql_plan_renderer import SqlPlanRenderer
from metricflow_semantic_interfaces.implementations.semantic_manifest import (
    PydanticSemanticManifest,
)
from metricflow_semantic_interfaces.transformations.semantic_manifest_transformer import (
    PydanticSemanticManifestTransformer,
)
from metricflow_semantics.model.semantic_manifest_lookup import SemanticManifestLookup
from metricflow_semantics.sql.sql_bind_parameters import SqlBindParameterSet

BackendType = Literal["duckdb", "redshift"]


def load_semantic_manifest(manifest_path: Path) -> PydanticSemanticManifest:
    """Đọc, parse và chuẩn hóa tệp semantic_manifest.json cho MetricFlowEngine."""
    if not manifest_path.exists():
        raise FileNotFoundError(
            f"Không tìm thấy '{manifest_path}'. Hãy chạy 'dbt parse --project-dir dbt "
            "--profiles-dir dbt' trước."
        )
    raw_json = manifest_path.read_text(encoding="utf-8")
    manifest = PydanticSemanticManifest.parse_raw(raw_json)
    return PydanticSemanticManifestTransformer.transform(manifest)


def detect_manifest_database(manifest: PydanticSemanticManifest) -> str:
    """Tìm tên database mặc định được ghi trong semantic_manifest.json."""
    for model in manifest.semantic_models:
        if model.node_relation and model.node_relation.database:
            return str(model.node_relation.database)
    return "dev"


def _bind_sql_params_for_qmark(
    stmt: str,
    sql_bind_parameter_set: SqlBindParameterSet,
) -> tuple[str, list[Any]]:
    """Chuyển named bind parameters của MetricFlow sang danh sách positional nếu có."""
    param_dict = sql_bind_parameter_set.param_dict
    if not param_dict:
        return stmt, []
    return stmt, list(param_dict.values())


class OfflineExplainSqlClient(SqlClient):
    """SqlClient biên dịch (explain) SQL MetricFlow ở chế độ offline ($0)."""

    def __init__(self, engine: SqlEngine = SqlEngine.REDSHIFT) -> None:
        self._engine = engine
        self._renderer = (
            DuckDbSqlPlanRenderer()
            if engine == SqlEngine.DUCKDB
            else RedshiftSqlPlanRenderer()
        )

    @property
    def sql_engine_type(self) -> SqlEngine:
        return self._engine

    @property
    def sql_plan_renderer(self) -> SqlPlanRenderer:
        return self._renderer

    def query(
        self,
        stmt: str,
        sql_bind_parameter_set: SqlBindParameterSet = SqlBindParameterSet(),
    ) -> MetricFlowDataTable:
        raise RuntimeError(
            "OfflineExplainSqlClient không hỗ trợ thực thi query trực tiếp."
        )

    def execute(
        self,
        stmt: str,
        sql_bind_parameter_set: SqlBindParameterSet = SqlBindParameterSet(),
    ) -> None:
        raise RuntimeError(
            "OfflineExplainSqlClient không hỗ trợ execute trực tiếp."
        )

    def dry_run(
        self,
        stmt: str,
        sql_bind_parameter_set: SqlBindParameterSet = SqlBindParameterSet(),
    ) -> None:
        return None

    def close(self) -> None:
        return None

    def render_bind_parameter_key(self, bind_parameter_key: str) -> str:
        return f":{bind_parameter_key}"


class DuckDbMetricFlowSqlClient(SqlClient):
    """SqlClient chạy MetricFlow trên DuckDB local bằng attach file DB."""

    def __init__(self, db_path: Path, catalog_alias: str = "dev") -> None:
        import duckdb

        if not db_path.exists():
            raise FileNotFoundError(
                f"Không tìm thấy DuckDB local tại '{db_path}'. "
                "Hãy chạy 'python scripts/load_local_duckdb.py' và 'dbt build --target "
                "local_duckdb' trước."
            )
        self._conn = duckdb.connect(":memory:")
        safe_db_path = db_path.resolve().as_posix().replace("'", "''")
        safe_alias = catalog_alias.replace('"', '""')
        self._conn.execute(
            f'ATTACH \'{safe_db_path}\' AS "{safe_alias}" (READ_ONLY);'
        )
        self._conn.execute(f'USE "{safe_alias}";')
        self._renderer = DuckDbSqlPlanRenderer()

    @property
    def sql_engine_type(self) -> SqlEngine:
        return SqlEngine.DUCKDB

    @property
    def sql_plan_renderer(self) -> SqlPlanRenderer:
        return self._renderer

    def query(
        self,
        stmt: str,
        sql_bind_parameter_set: SqlBindParameterSet = SqlBindParameterSet(),
    ) -> MetricFlowDataTable:
        params = sql_bind_parameter_set.param_dict
        cursor = self._conn.execute(stmt, params) if params else self._conn.execute(stmt)
        columns = [desc[0] for desc in (cursor.description or [])]
        rows = cursor.fetchall()
        return MetricFlowDataTable.create_from_rows(columns, rows)

    def execute(
        self,
        stmt: str,
        sql_bind_parameter_set: SqlBindParameterSet = SqlBindParameterSet(),
    ) -> None:
        params = sql_bind_parameter_set.param_dict
        if params:
            self._conn.execute(stmt, params)
        else:
            self._conn.execute(stmt)

    def dry_run(
        self,
        stmt: str,
        sql_bind_parameter_set: SqlBindParameterSet = SqlBindParameterSet(),
    ) -> None:
        self._conn.execute(f"EXPLAIN {stmt}")

    def close(self) -> None:
        self._conn.close()

    def render_bind_parameter_key(self, bind_parameter_key: str) -> str:
        return f"${bind_parameter_key}"


class RedshiftMetricFlowSqlClient(SqlClient):
    """SqlClient chạy MetricFlow trực tiếp trên Amazon Redshift Serverless."""

    def __init__(self) -> None:
        import redshift_connector

        host = os.getenv(
            "REDSHIFT_HOST",
            "ecommerce-workgroup.205506434601.us-east-1.redshift-serverless.amazonaws.com",
        )
        port = int(os.getenv("REDSHIFT_PORT", "5439"))
        database = os.getenv("REDSHIFT_DB", "dev")
        user = os.getenv("REDSHIFT_USER", "admin")
        password = os.getenv("DBT_REDSHIFT_PASSWORD", "")
        if not password:
            raise ValueError(
                "Thiếu biến môi trường DBT_REDSHIFT_PASSWORD để kết nối Redshift."
            )

        self._conn = redshift_connector.connect(
            host=host,
            port=port,
            database=database,
            user=user,
            password=password,
            ssl=True,
            timeout=30,
        )
        self._conn.autocommit = True
        self._renderer = RedshiftSqlPlanRenderer()

    @property
    def sql_engine_type(self) -> SqlEngine:
        return SqlEngine.REDSHIFT

    @property
    def sql_plan_renderer(self) -> SqlPlanRenderer:
        return self._renderer

    def query(
        self,
        stmt: str,
        sql_bind_parameter_set: SqlBindParameterSet = SqlBindParameterSet(),
    ) -> MetricFlowDataTable:
        sql, params = _bind_sql_params_for_qmark(stmt, sql_bind_parameter_set)
        cursor = self._conn.cursor()
        try:
            if params:
                cursor.execute(sql, params)
            else:
                cursor.execute(sql)
            columns = [desc[0] for desc in (cursor.description or [])]
            rows = cursor.fetchall()
            return MetricFlowDataTable.create_from_rows(columns, rows)
        finally:
            cursor.close()

    def execute(
        self,
        stmt: str,
        sql_bind_parameter_set: SqlBindParameterSet = SqlBindParameterSet(),
    ) -> None:
        cursor = self._conn.cursor()
        try:
            cursor.execute(stmt)
        finally:
            cursor.close()

    def dry_run(
        self,
        stmt: str,
        sql_bind_parameter_set: SqlBindParameterSet = SqlBindParameterSet(),
    ) -> None:
        cursor = self._conn.cursor()
        try:
            cursor.execute(f"EXPLAIN {stmt}")
        finally:
            cursor.close()

    def close(self) -> None:
        self._conn.close()

    def render_bind_parameter_key(self, bind_parameter_key: str) -> str:
        return "%s"


def build_metricflow_engine(
    manifest_path: Path,
    backend: BackendType = "duckdb",
    duckdb_path: Optional[Path] = None,
    explain_only: bool = False,
) -> tuple[MetricFlowEngine, SqlClient]:
    """Khởi tạo MetricFlowEngine cho DuckDB, Redshift hoặc Explain."""
    manifest = load_semantic_manifest(manifest_path)
    manifest_lookup = SemanticManifestLookup(manifest)

    if explain_only:
        engine_type = SqlEngine.DUCKDB if backend == "duckdb" else SqlEngine.REDSHIFT
        sql_client: SqlClient = OfflineExplainSqlClient(engine=engine_type)
    elif backend == "duckdb":
        resolved_duckdb = duckdb_path or Path("local_warehouse/olist.duckdb")
        catalog_alias = detect_manifest_database(manifest)
        sql_client = DuckDbMetricFlowSqlClient(
            resolved_duckdb, catalog_alias=catalog_alias
        )
    elif backend == "redshift":
        sql_client = RedshiftMetricFlowSqlClient()
    else:
        raise ValueError(f"Backend không được hỗ trợ: {backend}")

    engine = MetricFlowEngine(
        semantic_manifest_lookup=manifest_lookup,
        sql_client=sql_client,
    )
    return engine, sql_client


def list_semantic_catalog(manifest_path: Path) -> dict[str, Any]:
    """Liệt kê semantic models, metrics và saved queries từ manifest."""
    manifest = load_semantic_manifest(manifest_path)
    lookup = SemanticManifestLookup(manifest)
    sql_client = OfflineExplainSqlClient(engine=SqlEngine.REDSHIFT)
    engine = MetricFlowEngine(semantic_manifest_lookup=lookup, sql_client=sql_client)

    metrics = [
        {
            "name": m.name,
            "type": m.type.value,
            "description": m.description,
            "dimensions": sorted({d.name for d in m.dimensions}),
        }
        for m in engine.list_metrics()
    ]
    saved_queries = [
        {
            "name": sq.name,
            "description": sq.description,
            "metrics": list(sq.query_params.metrics),
            "group_by": list(sq.query_params.group_by),
        }
        for sq in engine.list_saved_queries()
    ]
    return {
        "semantic_models": [sm.name for sm in manifest.semantic_models],
        "metrics": metrics,
        "saved_queries": saved_queries,
    }


def _build_query_request(
    metrics: Optional[Sequence[str]] = None,
    group_by: Optional[Sequence[str]] = None,
    where: Optional[Sequence[str]] = None,
    order_by: Optional[Sequence[str]] = None,
    limit: Optional[int] = None,
    saved_query_name: Optional[str] = None,
    start_time: Optional[datetime.datetime] = None,
    end_time: Optional[datetime.datetime] = None,
) -> MetricFlowQueryRequest:
    if saved_query_name:
        return MetricFlowQueryRequest.create(
            saved_query_name=saved_query_name,
            limit=limit,
            where_constraints=list(where) if where else None,
            order_by_names=list(order_by) if order_by else None,
            time_constraint_start=start_time,
            time_constraint_end=end_time,
        )
    if not metrics:
        raise ValueError("Phải truyền ít nhất một metric hoặc saved_query_name.")
    return MetricFlowQueryRequest.create(
        metric_names=list(metrics),
        group_by_names=list(group_by) if group_by else None,
        where_constraints=list(where) if where else None,
        order_by_names=list(order_by) if order_by else None,
        limit=limit,
        time_constraint_start=start_time,
        time_constraint_end=end_time,
    )


def explain_semantic_query(
    manifest_path: Path,
    backend: BackendType = "duckdb",
    metrics: Optional[Sequence[str]] = None,
    group_by: Optional[Sequence[str]] = None,
    where: Optional[Sequence[str]] = None,
    order_by: Optional[Sequence[str]] = None,
    limit: Optional[int] = None,
    saved_query_name: Optional[str] = None,
) -> str:
    """Biên dịch truy vấn MetricFlow sang SQL thuần mà không cần kết nối DB."""
    engine, sql_client = build_metricflow_engine(
        manifest_path=manifest_path,
        backend=backend,
        explain_only=True,
    )
    try:
        request = _build_query_request(
            metrics=metrics,
            group_by=group_by,
            where=where,
            order_by=order_by,
            limit=limit,
            saved_query_name=saved_query_name,
        )
        return engine.explain(request).sql_statement.sql
    finally:
        sql_client.close()


def run_semantic_query(
    manifest_path: Path,
    backend: BackendType = "duckdb",
    duckdb_path: Optional[Path] = None,
    metrics: Optional[Sequence[str]] = None,
    group_by: Optional[Sequence[str]] = None,
    where: Optional[Sequence[str]] = None,
    order_by: Optional[Sequence[str]] = None,
    limit: Optional[int] = None,
    saved_query_name: Optional[str] = None,
) -> dict[str, Any]:
    """Thực thi truy vấn MetricFlow trên DuckDB hoặc Redshift."""
    engine, sql_client = build_metricflow_engine(
        manifest_path=manifest_path,
        backend=backend,
        duckdb_path=duckdb_path,
        explain_only=False,
    )
    try:
        request = _build_query_request(
            metrics=metrics,
            group_by=group_by,
            where=where,
            order_by=order_by,
            limit=limit,
            saved_query_name=saved_query_name,
        )
        result = engine.query(request)
        table = result.result_df
        columns = list(table.column_names) if table is not None else []
        rows = [list(r) for r in table.rows] if table is not None else []
        return {
            "columns": columns,
            "rows": rows,
            "sql": result.sql,
        }
    finally:
        sql_client.close()


def format_catalog_summary_json(manifest_path: Path) -> str:
    """Xuất bản tóm tắt catalog dạng JSON chuẩn."""
    return json.dumps(list_semantic_catalog(manifest_path), indent=2, ensure_ascii=False)
