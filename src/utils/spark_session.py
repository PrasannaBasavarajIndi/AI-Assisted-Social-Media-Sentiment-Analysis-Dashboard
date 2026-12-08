"""SparkSession factory configured for HDFS and local unit testing."""

from __future__ import annotations

from typing import Any

from pyspark.sql import SparkSession


def create_spark_session(
    app_name: str = "AirlineSentimentAnalysis",
    master: str = "local[*]",
    hdfs_default_fs: str | None = "hdfs://localhost:9000",
    shuffle_partitions: int = 4,
    timezone: str = "UTC",
) -> SparkSession:
    """Create or retrieve a configured SparkSession.

    Args:
        app_name: Display name shown in Spark UI and logs.
        master: Spark master URL (e.g., ``local[*]``).
        hdfs_default_fs: HDFS NameNode URI (e.g., ``hdfs://localhost:9000``).
            Pass ``None`` when running isolated unit tests without HDFS.
        shuffle_partitions: Number of partitions for Spark SQL shuffles.
        timezone: Session timezone used during timestamp parsing.

    Returns:
        Active ``SparkSession`` instance.
    """
    builder = (
        SparkSession.builder
        .appName(app_name)
        .master(master)
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.session.timeZone", timezone)
        .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
    )

    if hdfs_default_fs:
        builder = builder.config("spark.hadoop.fs.defaultFS", hdfs_default_fs)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def create_spark_from_config(config: dict[str, Any], use_hdfs: bool = True) -> SparkSession:
    """Build a SparkSession directly from the loaded YAML configuration."""
    spark_cfg = config.get("spark", {})
    hdfs_cfg = config.get("hdfs", {})
    default_fs = hdfs_cfg.get("default_fs") if use_hdfs else None

    return create_spark_session(
        app_name=spark_cfg.get("app_name", "AirlineSentimentAnalysis"),
        master=spark_cfg.get("master", "local[*]"),
        hdfs_default_fs=default_fs,
        shuffle_partitions=int(spark_cfg.get("shuffle_partitions", 4)),
        timezone=spark_cfg.get("timezone", "UTC"),
    )
