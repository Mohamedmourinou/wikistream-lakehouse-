import glob
import os
import time
from pathlib import Path

import pytest

# PySpark returns timestamps in the local time zone of the Python process: pin UTC.
os.environ["TZ"] = "UTC"
time.tzset()

# Use a user-level JDK when JAVA_HOME is not set (Spark needs Java 17+).
if not os.environ.get("JAVA_HOME"):
    jdks = sorted(glob.glob(str(Path.home() / ".local/share/jdk/jdk-*")))
    if jdks:
        os.environ["JAVA_HOME"] = jdks[-1]


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[2]")
        .appName("wikistream-tests")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()
