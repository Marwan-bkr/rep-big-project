# -*- coding: utf-8 -*-
"""
Shared SparkSession builder with optional Onyxia S3A configuration.

When the Onyxia service is running, it injects temporary STS credentials as
environment variables (AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY,
AWS_SESSION_TOKEN, AWS_S3_ENDPOINT).  Spark's Hadoop S3A connector does NOT pick
these up automatically: they must be configured explicitly on the
SparkSession.builder, including the TemporaryAWSCredentialsProvider (the
default provider ignores the session token).

This is the exact configuration from mylabs/07/lab-pyspark-silver.md, extracted
so that every entrypoint (pipeline, analytics) uses the same session.
"""

import logging
import os

from pyspark.sql import SparkSession

logger = logging.getLogger(__name__)


def build_spark(app_name: str, s3: bool = True, master: str = "local[*]") -> SparkSession:
    """Create a SparkSession, wiring S3A access when the Onyxia env is present.

    Parameters
    ----------
    app_name
        Name shown in the Spark UI.
    s3
        When True and ``AWS_S3_ENDPOINT`` is in the environment, configure the
        S3A connector.  Set to False to skip S3 entirely (e.g. pure local runs).
    master
        Spark master URL.  Defaults to ``local[*]`` because the Onyxia session
        runs driver + executors on the service machine; it works on a real
        cluster unchanged (see the lab).
    """
    builder = (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.sql.adaptive.enabled", "true")
    )

    if s3 and os.environ.get("AWS_S3_ENDPOINT"):
        builder = (
            builder
            # endpoint uses https:// prefix
            .config("spark.hadoop.fs.s3a.endpoint", f"https://{os.environ['AWS_S3_ENDPOINT']}")
            .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
            .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
            .config("spark.hadoop.fs.s3a.session.token", os.environ.get("AWS_SESSION_TOKEN", ""))
            .config(
                "spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider",
            )
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        )
        logger.info("S3A connector configured for endpoint https://%s", os.environ["AWS_S3_ENDPOINT"])
    else:
        logger.info(
            "AWS_S3_ENDPOINT not set — running WITHOUT S3 config "
            "(pass s3a:// paths only if you set the env vars)."
        )

    return builder.getOrCreate()
