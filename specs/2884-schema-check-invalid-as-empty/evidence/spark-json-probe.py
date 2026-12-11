"""Probe Spark's JSON schema inference and fail-fast parsing for spec 2884.

Run from the repository root:

    lib/python/.venv/bin/python \
        specs/2884-schema-check-invalid-as-empty/evidence/spark-json-probe.py [TMP_DIR]

It uses a plain local SparkSession, with no Pathling jars, and prints Markdown
tables of the results. Each case is run on its own and forced with collect(),
so that one failure cannot mask another.
"""

import json
import os
import re
import sys
import tempfile

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

TMP = sys.argv[1] if len(sys.argv) > 1 else tempfile.mkdtemp(prefix="spark-json-probe-")
os.makedirs(TMP, exist_ok=True)

spark = (
    SparkSession.builder.master("local[1]")
    .appName("spark-json-probe")
    .config("spark.ui.enabled", "false")
    .config("spark.sql.shuffle.partitions", "1")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("OFF")

_counter = [0]


def write_lines(lines: list[str]) -> str:
    """Write JSON lines to a fresh file and return its path."""
    _counter[0] += 1
    path = os.path.join(TMP, f"case-{_counter[0]:03d}.json")
    with open(path, "w") as f:
        f.write("\n".join(lines) + "\n")
    return path


def error_of(e: Exception) -> str:
    """Summarise an exception as its condition and the innermost condition named in its text."""
    cond = None
    if hasattr(e, "getCondition"):
        try:
            cond = e.getCondition()
        except Exception:  # noqa: BLE001 - best effort only.
            cond = None
    text = str(e)
    names = re.findall(r"\[([A-Z][A-Z0-9_]+(?:\.[A-Z0-9_]+)?)\]", text)
    inner = [n for n in names if n != cond]
    java = re.findall(r"\b((?:[a-z]+\.)+[A-Z]\w*(?:Exception|Error))\b", text)
    java = [
        j for j in dict.fromkeys(java) if "py4j" not in j and "SparkException" not in j
    ]
    parts = [cond or type(e).__name__]
    if inner:
        parts.append("cause " + "/".join(dict.fromkeys(inner)))
    if java:
        parts.append("java " + "/".join(j.rsplit(".", 1)[-1] for j in java[:3]))
    return "FAIL " + ", ".join(parts)


def find_type(dtype, path: list[str]):
    """Return the data type at a path of field names, descending through arrays."""
    for name in path:
        while isinstance(dtype, ArrayType):
            dtype = dtype.elementType
        if not isinstance(dtype, StructType) or name not in dtype.fieldNames():
            return None
        dtype = dtype[name].dataType
    return dtype


def nest(value_json: str, depth: str) -> str:
    """Wrap a value for field f at top level, inside a struct, or inside an array of structs."""
    if depth == "top":
        return f'"f": {value_json}'
    if depth == "struct":
        return f'"s": {{"f": {value_json}}}'
    return f'"a": [{{"f": {value_json}}}]'


PATHS = {"top": ["f"], "struct": ["s", "f"], "array": ["a", "f"]}


def infer(values: list[str], depth: str, options: dict) -> tuple[str, list]:
    """Infer a schema over rows holding the given values of f and return f's type and stored values."""
    lines = [f'{{"id": {i}, {nest(v, depth)}}}' for i, v in enumerate(values)]
    path = write_lines(lines)
    try:
        reader = spark.read.option("mode", "FAILFAST")
        for k, v in options.items():
            reader = reader.option(k, v)
        df = reader.json(path)
        rows = df.collect()
        dtype = find_type(df.schema, PATHS[depth])
        col = {"top": "f", "struct": "s", "array": "a"}[depth]
        stored = [r[col] if col in df.columns else "(dropped)" for r in rows]
        return (dtype.simpleString() if dtype else "(absent)"), stored
    except Exception as e:  # noqa: BLE001 - report every failure.
        return error_of(e), []


def fmt(v) -> str:
    """Render a stored value compactly for a table cell."""
    if hasattr(v, "asDict"):
        v = v.asDict(recursive=True)
    if isinstance(v, list):
        v = [x.asDict(recursive=True) if hasattr(x, "asDict") else x for x in v]
    return json.dumps(v, default=str).replace("|", "\\|")


INFER_CASES = [
    ("null in every row", ["null", "null"]),
    ("[] in every row", ["[]", "[]"]),
    ("{} in every row", ["{}", "{}"]),
    ("null / struct", ["null", '{"x": 1}']),
    ("[] / array of structs", ["[]", '[{"x": 1}]']),
    ("{} / struct with fields", ["{}", '{"x": 1}']),
    ('"Smith" / ["Smith"]', ['"Smith"', '["Smith"]']),
    ('5 / "5"', ["5", '"5"']),
    ("5 / 1.5", ["5", "1.5"]),
    ("99999999999 alone", ["99999999999"]),
    ("1.50 alone", ["1.50"]),
]
NUMBER_CASES = {'5 / "5"', "5 / 1.5", "99999999999 alone", "1.50 alone"}

OPTION_SETS = [
    ("default", {}),
    ("dropFieldIfAllNull", {"dropFieldIfAllNull": "true"}),
    ("prefersDecimal", {"prefersDecimal": "true"}),
]


def probe1() -> None:
    print(f"## Probe 1: schema inference (Spark {spark.version})\n")
    for opt_name, opts in OPTION_SETS:
        print(f"### Options: {opt_name}\n")
        print(
            "| Case | Top level | In struct | In array of structs | Stored (top level) |"
        )
        print("|---|---|---|---|---|")
        for name, values in INFER_CASES:
            if opt_name == "prefersDecimal" and name not in NUMBER_CASES:
                continue
            cells = []
            stored_top = []
            for depth in ("top", "struct", "array"):
                t, stored = infer(values, depth, opts)
                cells.append(f"`{t}`")
                if depth == "top":
                    stored_top = stored
            print(f"| {name} | {' | '.join(cells)} | {fmt(stored_top)} |")
        print()

    print("### Full schemas for `{}` in every row\n")
    for opt_name, opts in OPTION_SETS[:2]:
        for depth in ("top", "struct", "array"):
            path = write_lines(
                [f'{{"id": {i}, {nest("{}", depth)}}}' for i in range(2)]
            )
            reader = spark.read.option("mode", "FAILFAST")
            for k, v in opts.items():
                reader = reader.option(k, v)
            df = reader.json(path)
            rows = df.collect()
            print(
                f"- {opt_name}, {depth}: `{df.schema.simpleString()}`, rows {fmt(rows)}"
            )
    print()

    print('### Single-row batch `{"active": null}`\n')
    for opt_name, opts in OPTION_SETS[:2]:
        path = write_lines(['{"active": null}'])
        try:
            reader = spark.read.option("mode", "FAILFAST")
            for k, v in opts.items():
                reader = reader.option(k, v)
            df = reader.json(path)
            rows = df.collect()
            print(
                f"- {opt_name}: schema `{df.schema.simpleString()}`, rows {[r.asDict() for r in rows]}"
            )
        except Exception as e:  # noqa: BLE001 - report every failure.
            print(f"- {opt_name}: {error_of(e)}")
    print()


PARSE_CASES = [
    (
        "IntegerType",
        IntegerType(),
        ["5", '"5"', "1.5", "99999999999", "true", "null", "[5]", "{}"],
    ),
    ("BooleanType", BooleanType(), ["true", '"true"', "1"]),
    (
        "StringType",
        StringType(),
        ['"x"', "123", "1.50", "true", '["A","B"]', '{"a":1}', '""'],
    ),
    ("ArrayType(StringType)", ArrayType(StringType()), ['["a"]', '"a"', "[]", "{}"]),
    (
        "StructType([a: string])",
        StructType([StructField("a", StringType())]),
        ['{"a":"x"}', "{}", '[{"a":"x"}]', '"x"'],
    ),
]


def parse_read(dtype, value: str) -> str:
    """Parse one row with spark.read.schema(...).json in FAILFAST mode."""
    schema = StructType([StructField("f", dtype)])
    path = write_lines([f'{{"f": {value}}}'])
    try:
        rows = spark.read.schema(schema).option("mode", "FAILFAST").json(path).collect()
        return fmt([r["f"] for r in rows])
    except Exception as e:  # noqa: BLE001 - report every failure.
        return error_of(e)


def parse_from_json(dtype, value: str) -> str:
    """Parse one row with from_json in FAILFAST mode."""
    schema = StructType([StructField("f", dtype)])
    # Read the text from a file, so that no Python worker is involved and nothing is constant-folded.
    df = spark.read.text(write_lines([f'{{"f": {value}}}']))
    try:
        rows = df.select(
            F.from_json("value", schema, {"mode": "FAILFAST"}).alias("j")
        ).collect()
        return fmt([r["j"]["f"] if r["j"] is not None else "(row null)" for r in rows])
    except Exception as e:  # noqa: BLE001 - report every failure.
        return error_of(e)


def probe2() -> None:
    print("## Probe 2: parsing with a given schema, FAILFAST\n")
    print(
        "spark.sql.json.enablePartialResults default: "
        f"`{spark.conf.get('spark.sql.json.enablePartialResults')}`\n"
    )
    results = {}
    for ansi in ("false", "true"):
        spark.conf.set("spark.sql.ansi.enabled", ansi)
        for tname, dtype, values in PARSE_CASES:
            for v in values:
                results[(ansi, tname, v)] = (
                    parse_read(dtype, v),
                    parse_from_json(dtype, v),
                )
    print(
        "| Field type | Input | read.schema().json (ANSI off) | from_json (ANSI off) | Changed with ANSI on |"
    )
    print("|---|---|---|---|---|")
    for tname, _, values in PARSE_CASES:
        for v in values:
            off = results[("false", tname, v)]
            on = results[("true", tname, v)]
            changed = "no" if off == on else f"yes: {on[0]} / {on[1]}"
            print(f"| {tname} | `{v}` | {off[0]} | {off[1]} | {changed} |")
    print()


if __name__ == "__main__":
    probe1()
    probe2()
    spark.stop()
