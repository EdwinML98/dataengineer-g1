"""Configuración unificada para ejecución en entorno Local y Databricks Free Edition."""

from dataclasses import dataclass
import json
import os
from pathlib import Path
import platform
from typing import Any
import sys
from dotenv import load_dotenv
from pyspark.sql import SparkSession


def is_databricks() -> bool:
    """Detecta si el código se ejecuta en Databricks (Classic o Serverless)."""
    return bool(
        os.getenv("DATABRICKS_RUNTIME_VERSION")
        or os.getenv("SPARK_CONNECT_MODE_ENABLED")
        or Path.cwd().as_posix().startswith("/Workspace")
    )


def get_project_root() -> Path:
    """Resuelve la raíz del proyecto tanto en ejecución local como en Databricks Repos/Workspace."""
    current = Path(__file__).resolve().parent.parent
    if (current / "config" / "series_catalog.json").exists():
        return current
    cwd = Path.cwd()
    if (cwd / "config" / "series_catalog.json").exists():
        return cwd
    if (cwd.parent / "config" / "series_catalog.json").exists():
        return cwd.parent
    return current


@dataclass(frozen=True)
class PipelineConfig:
    env: str
    catalog: str
    start_date: str
    end_date: str
    source_mode: str
    max_reject_pct: float
    warehouse_dir: str
    backup_dir: Path
    export_dir: Path
    series_catalog: dict[str, Any]


def _configure_windows_env(project_root: Path) -> None:
    """Inyecta JAVA_HOME y HADOOP_HOME locales si estamos en Windows."""
    if platform.system() != "Windows":
        return

    java_base = project_root / ".java"
    java_executables = list(java_base.rglob("bin/java.exe")) if java_base.exists() else []
    if java_executables:
        jdk_dir = java_executables[0].parent.parent
        os.environ["JAVA_HOME"] = str(jdk_dir)
        os.environ["PATH"] = f"{jdk_dir / 'bin'};{os.environ.get('PATH', '')}"

    hadoop_dir = java_base / "hadoop"
    if (hadoop_dir / "bin" / "winutils.exe").exists():
        os.environ["HADOOP_HOME"] = str(hadoop_dir)
        os.environ["PATH"] = f"{hadoop_dir / 'bin'};{os.environ.get('PATH', '')}"


def load_config(overrides: dict[str, Any] | None = None) -> PipelineConfig:
    """Carga parámetros desde overrides, dbutils.widgets (Databricks) o .env (Local)."""
    project_root = get_project_root()
    if not is_databricks():
        load_dotenv(project_root / ".env", override=False)

    overrides = overrides or {}

    def _get_param(key: str, env_key: str, default: str) -> str:
        if key in overrides and overrides[key] is not None:
            return str(overrides[key])
        return os.getenv(env_key, default)

    running_dbx = is_databricks()
    default_catalog = "macro_peru" if running_dbx else "spark_catalog"

    catalog = _get_param("catalog", "MACRO_CATALOG", default_catalog)
    start_date = _get_param("start_date", "MACRO_START_DATE", "2022-01-01")
    end_date = _get_param("end_date", "MACRO_END_DATE", "2026-12-04")
    source_mode = _get_param("source_mode", "MACRO_SOURCE_MODE", "auto").lower()
    max_reject_pct = float(_get_param("max_reject_pct", "MACRO_MAX_REJECT_PCT", "5.0"))

    if source_mode not in {"auto", "api", "backup"}:
        raise ValueError(
            f"source_mode inválido: '{source_mode}'. Valores permitidos: auto, api, backup."
        )

    warehouse_dir = str((project_root / "lago_local" / "warehouse").resolve())
    backup_dir = Path(_get_param("backup_dir", "MACRO_BACKUP_DIR", str(project_root / "data" / "backup")))
    export_dir = project_root / "lago_local" / "exports_bi"

    catalog_path = project_root / "config" / "series_catalog.json"
    with open(catalog_path, "r", encoding="utf-8") as f:
        series_catalog = json.load(f)

    return PipelineConfig(
        env="databricks" if running_dbx else "local",
        catalog=catalog,
        start_date=start_date,
        end_date=end_date,
        source_mode=source_mode,
        max_reject_pct=max_reject_pct,
        warehouse_dir=warehouse_dir,
        backup_dir=backup_dir,
        export_dir=export_dir,
        series_catalog=series_catalog,
    )

def get_spark(cfg: PipelineConfig | None = None) -> SparkSession:
    """Retorna la SparkSession activa en Databricks o crea una sesión Delta local."""
    if is_databricks():
        spark = SparkSession.getActiveSession()
        if spark is not None:
            return spark
        return SparkSession.builder.getOrCreate()

    cfg = cfg or load_config()
    project_root = get_project_root()
    _configure_windows_env(project_root)

    from delta import configure_spark_with_delta_pip

    hadoop_home = (project_root / ".java" / "hadoop").resolve().as_posix()
    metastore_dir = (project_root / "lago_local" / "metastore_db").resolve().as_posix()
    java_opts = f"-Dhadoop.home.dir={hadoop_home}" if platform.system() == "Windows" else ""

    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    builder = (
        SparkSession.builder.appName("MacroPeruLakehouseLocal")
        .master("local[1]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.warehouse.dir", cfg.warehouse_dir)
        .config(
            "spark.hadoop.javax.jdo.option.ConnectionURL",
            f"jdbc:derby:;databaseName={metastore_dir};create=true",
        )
        .config("spark.sql.session.timeZone", "America/Lima")
        .config("spark.driver.memory", "2g")
        .config("spark.driver.extraJavaOptions", java_opts)
        .config("spark.python.worker.reuse", "true")
        .config("spark.ui.enabled", "false")
        .enableHiveSupport()
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark