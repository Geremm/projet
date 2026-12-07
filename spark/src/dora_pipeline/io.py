from typing import List, Optional
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StructType


def read_csv(spark: SparkSession, path: str, schema: StructType) -> DataFrame:
    return (
        spark.read
        .option("header", True)
        .schema(schema)
        .csv(path)
    )


def write_dataset(df: DataFrame, path: str, output_format: str = "parquet", partition_cols: Optional[List[str]] = None, mode: str = "overwrite") -> None:
    writer = df.write.mode(mode)
    if partition_cols:
        writer = writer.partitionBy(*partition_cols)
    if output_format.lower() == "orc":
        writer.orc(path)
    else:
        writer.parquet(path)
