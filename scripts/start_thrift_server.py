"""Start a Spark Thrift Server so BI tools (Power BI, DBeaver, Tableau) can query the
Gold tables over JDBC/ODBC.

Prerequisite: run the pipeline with `catalog.register_tables: true` (config/hdfs.yaml)
so the tables exist in the Hive metastore. The metastore is a local Derby database by
default, which allows a single process at a time: stop the pipeline first.

    python scripts/start_thrift_server.py --port 10001
"""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
from pathlib import Path

import pyspark

DELTA_PACKAGE = "io.delta:delta-spark_2.12:3.2.1"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--port", type=int, default=10001)
    args = parser.parse_args()

    spark_home = os.environ.get("SPARK_HOME") or os.path.dirname(pyspark.__file__)
    submit = Path(spark_home) / "bin" / ("spark-submit.cmd" if os.name == "nt" else "spark-submit")
    if not submit.exists():
        sys.exit(f"spark-submit not found at {submit}; set SPARK_HOME")

    command = [
        str(submit),
        "--packages", DELTA_PACKAGE,
        "--conf", "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension",
        "--conf", "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog",
        "--class", "org.apache.spark.sql.hive.thriftserver.HiveThriftServer2",
        "--master", "local[*]",
        # HTTP transport is more reliable than binary mode with the Simba ODBC driver
        "--hiveconf", "hive.server2.transport.mode=http",
        "--hiveconf", f"hive.server2.thrift.http.port={args.port}",
        "--hiveconf", "hive.server2.http.endpoint=cliservice",
    ]  # fmt: skip

    print(f"Spark Thrift Server on http://localhost:{args.port}/cliservice (Ctrl+C to stop)")
    try:
        subprocess.run(command, check=True)
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
