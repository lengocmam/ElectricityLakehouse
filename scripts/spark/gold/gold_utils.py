from pyspark.errors import AnalysisException
from pyspark.sql import Column, SparkSession
from pyspark.sql.functions import date_format, hour

_MISSING_CATALOG_ERRORS = (
    "CATALOG_NOT_FOUND",
    "SCHEMA_NOT_FOUND",
    "REQUIRES_SINGLE_PART_NAMESPACE",
)


def build_date_key(col: Column) -> Column:
    """Convert date or timestamp column to integer date_key (YYYYMMDD)."""
    return date_format(col, "yyyyMMdd").cast("int")


def build_time_key(col: Column) -> Column:
    """Extract hour from timestamp as integer time_key (0-23)."""
    return hour(col).cast("int")


def table_exists_safe(spark: SparkSession, table_name: str) -> bool:
    """Check table existence, returning False if its catalog/schema is not configured."""
    try:
        return spark.catalog.tableExists(table_name)
    except AnalysisException as exc:
        if not any(code in str(exc) for code in _MISSING_CATALOG_ERRORS):
            raise
        return False
