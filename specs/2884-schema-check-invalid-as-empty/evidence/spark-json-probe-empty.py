"""Probe of dropFieldIfAllNull on null-only arrays, single-resource batches and "" (spec 2884, R18, R36).

Run with lib/python/.venv/bin/python. Output: one line per case and option.
"""

import json, os, re, sys, tempfile
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.master("local[1]")
    .config("spark.ui.enabled", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
cases = {
    "[null] every row": ['{"id":1,"f":[null]}', '{"id":2,"f":[null]}'],
    "[null] beside _f metadata": [
        '{"id":1,"f":[null],"_f":[{"extension":[{"url":"u"}]}]}'
    ],
    "nested [null]": ['{"id":1,"s":{"f":[null]}}', '{"id":2,"a":[{"f":[null]}]}'],
    "null and [] mixed": ['{"id":1,"f":null}', '{"id":2,"f":[]}'],
    "[null] and [] mixed": ['{"id":1,"f":[null]}', '{"id":2,"f":[]}'],
    "single row active null": ['{"resourceType":"Patient","active":null}'],
    "single row only empties": [
        '{"resourceType":"Patient","active":null,"name":[],"maritalStatus":{}}'
    ],
    "single row all empty object": ["{}"],
    '"" every row': ['{"id":1,"f":""}', '{"id":2,"f":""}'],
    '"" beside content': ['{"id":1,"f":""}', '{"id":2,"f":"x"}'],
    '"" beside a number': ['{"id":1,"f":""}', '{"id":2,"f":5}'],
    '"" beside a double': ['{"id":1,"f":""}', '{"id":2,"f":1.5}'],
    '"" beside a boolean': ['{"id":1,"f":""}', '{"id":2,"f":true}'],
}
for name, rows in cases.items():
    for opt in ("default", "dropFieldIfAllNull"):
        df = None
        r = spark.read.option("mode", "FAILFAST")
        if opt != "default":
            r = r.option("dropFieldIfAllNull", "true")
        try:
            d = tempfile.mkdtemp(dir=None)
            open(os.path.join(d, "x.json"), "w").write("\n".join(rows) + "\n")
            df = r.json(d)
            print(
                f"{name} | {opt} | {df.schema.simpleString()} | rows={df.count()} | {[x.asDict(recursive=True) for x in df.collect()]}"
            )
        except Exception as e:
            schema = df.schema.simpleString() if df is not None else "no schema"
            causes = sorted(set(re.findall(r"\[([A-Z_]+(?:\.[A-Z_]+)?)\]", str(e))))
            print(f"{name} | {opt} | {schema} | FAILS {type(e).__name__}: {causes}")
