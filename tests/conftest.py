"""Shared pytest fixtures.

spark: a local Spark session for the lakehouse transformation tests (DD-24). Spark needs Java 17 or later;
on a machine without Java the Spark tests are skipped and every other test still runs. CI installs Java,
so there they always run.
"""

import os
import shutil
import sys

import pytest


def java_is_available() -> bool:
    """True if a Java runtime can be found, through JAVA_HOME or on the PATH."""
    java_home = os.environ.get("JAVA_HOME", "")
    if java_home != "":
        # Example: java_is_available() returns True when JAVA_HOME is set
        return True

    # Example: java_is_available() returns False when java is neither in JAVA_HOME nor on the PATH
    return shutil.which("java") is not None


@pytest.fixture(scope="session")
def spark():
    if not java_is_available():
        pytest.skip("Spark tests need Java 17+ (not found); they run in CI")

    from pyspark.sql import SparkSession

    # The workers must use the same Python as the tests.
    os.environ["PYSPARK_PYTHON"] = sys.executable

    session = (
        SparkSession.builder.master("local[2]")
        .appName("lakehouse-tests")
        # Databricks sessions run in UTC; so do the tests, wherever they run.
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()
