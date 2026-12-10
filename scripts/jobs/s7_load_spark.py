"""Synthetic core-only throughput probe; run inside the isolated S7 Compose project."""

import json
import time
from pathlib import Path

from pyspark.sql import functions as f

from shopvn.common.spark_runtime import session

result = []
spark = session("shopvn-s7-isolated-load")
try:
    # The first probe replay has already created the isolated bucket/namespace.
    for n, name in ((6300, "base"), (18900, "triple")):
        table = "shopvn.readiness.load_" + name
        started = time.monotonic()
        data = (spark.range(n, numPartitions=2)
                .selectExpr("id", "cast(1 + id % 4 as integer) as units",
                            "cast(id * 10 + 100 as decimal(18,2)) amount", "cast(id % 5 as int) channel"))
        data.writeTo(table).using("iceberg").createOrReplace()
        count, distinct, amount = spark.table(table).agg(f.count("*"), f.countDistinct("id"), f.sum("amount")).first()
        assert count == distinct == n and int(amount) == 5 * n * (n - 1) + 100 * n
        peak = Path("/sys/fs/cgroup/memory.peak")
        result.append({"profile": name, "rows": n, "distinct": distinct, "amount": str(amount),
                       "seconds": round(time.monotonic() - started, 2),
                       "namespace": "readiness",
                       "data_files": spark.table(table + ".files").count(),
                       "process_container_cumulative_peak_bytes": int(peak.read_text()) if peak.is_file() else None})
    print("S7_LOAD=" + json.dumps(result), flush=True)
finally:
    spark.stop()
