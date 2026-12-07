#
# Copyright © 2018-2026 Commonwealth Scientific and Industrial Research
# Organisation (CSIRO) ABN 41 687 119 230.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

"""Tests for URI-addressed locations such as ``s3a://`` and ``file:``.

A location with a URI scheme must reach Spark and Hadoop exactly as the user
typed it. ``pathlib.Path`` collapses the ``//`` after the scheme, so
``s3a://fhir/warehouse`` would become ``s3a:/fhir/warehouse``, which has no
bucket. Local paths keep their pre-Spark checks; URIs skip them, since the
local filesystem says nothing about a remote one.

The unit tests use fakes in place of Spark and record the locations they are
given. The end-to-end tests use ``file:`` URIs, which take the URI code path
against real Spark without needing an object store.

Author: John Grimes.
"""

import csv
import io
import json
import os
import shutil

import pytest
from pytest import fixture

from pathling.cli.errors import CliError
from pathling.cli.io import (
    SourceFormat,
    SourceSpec,
    is_uri,
    read_source,
    resolve_source,
)
from pathling.cli.main import cli
from pathling.cli.render import (
    OutputFormat,
    _write_file,
    check_overwrite,
    resolve_output,
)

REMOTE_SOURCE = "s3a://fhir/warehouse"
REMOTE_OUTPUT = "s3a://fhir/output"
SNOMED = "http://snomed.info/sct"
VALUE_SET = "http://snomed.info/sct?fhir_vs=refset/723264001"
PATIENT_COUNT = 9

PATIENT_VIEW = {
    "resource": "Patient",
    "select": [{"column": [{"path": "id", "name": "id"}]}],
}


def _forbid_context(monkeypatch):
    """Fails the test if a command starts a Spark session.

    :param monkeypatch: the pytest monkeypatch fixture.
    """

    def spy(config, console=None):
        raise AssertionError("context must not be created on a usage error")

    monkeypatch.setattr("pathling.cli.session.create_context", spy)


def _make_mangled_local_path(tmp_path, monkeypatch, location):
    """Creates a local directory at the path ``pathlib`` would mangle a URI to.

    ``Path("s3a://fhir/output")`` is ``s3a:/fhir/output``, a relative local path.
    Creating it under the working directory means any code that checks the URI
    on the local filesystem would find something there.

    :param tmp_path: the pytest temporary directory, made the working directory.
    :param monkeypatch: the pytest monkeypatch fixture.
    :param location: the URI whose mangled form to create.
    """
    monkeypatch.chdir(tmp_path)
    scheme, rest = location.split("://", 1)
    (tmp_path / f"{scheme}:" / rest).mkdir(parents=True)


# ========== Location classification ==========


@pytest.mark.parametrize(
    "location",
    [
        "s3a://fhir/warehouse",
        "s3://bucket/key",
        "hdfs://namenode:8020/data",
        "gs://bucket/data",
        "abfss://container@account.dfs.core.windows.net/data",
        "file:///tmp/data",
        "file:/tmp/data",
    ],
)
def test_locations_with_a_scheme_are_uris(location):
    """A location with a scheme of two or more letters is a URI."""
    assert is_uri(location)


@pytest.mark.parametrize(
    "location",
    [
        "data/ndjson",
        "./ndjson",
        "/var/data/ndjson",
        "out.csv",
        "C:\\data\\ndjson",
        "C:/data/ndjson",
    ],
)
def test_locations_without_a_scheme_are_local(location):
    """Relative, absolute, and Windows drive-letter paths are local."""
    assert not is_uri(location)


# ========== Sources ==========


def test_resolve_source_keeps_a_remote_location_verbatim():
    """A remote source with --from is passed on unchanged and not checked
    locally."""
    spec = resolve_source(REMOTE_SOURCE, from_format=SourceFormat.DELTA)

    assert spec.path == REMOTE_SOURCE
    assert spec.format == SourceFormat.DELTA


@pytest.mark.parametrize("location", [REMOTE_SOURCE, "file:///tmp/data"])
def test_resolve_source_without_from_requires_from_for_a_uri(location):
    """Format detection only inspects local paths, so a URI needs --from."""
    with pytest.raises(CliError) as exc_info:
        resolve_source(location)

    assert exc_info.value.exit_code == 2
    message = str(exc_info.value)
    # The location is reported as typed, not in its pathlib-mangled form.
    assert location in message
    assert "--from" in message


class _RecordingReader:
    """Records the location passed to each reader method."""

    def __init__(self):
        self.calls = []

    def ndjson(self, path):
        self.calls.append(("ndjson", path))

    def parquet(self, path):
        self.calls.append(("parquet", path))

    def delta(self, path):
        self.calls.append(("delta", path))

    def bundles(self, path, types):
        self.calls.append(("bundles", path))


class _RecordingPc:
    """A minimal context exposing a recording ``read`` reader."""

    def __init__(self):
        self.read = _RecordingReader()
        self.spark = "spark"


@fixture
def missing_remote_sources(monkeypatch):
    """Replaces the Hadoop existence check on URI sources with a fake.

    :param monkeypatch: the pytest monkeypatch fixture.
    :return: the set of locations the fake reports as missing; every other
             location exists.
    """
    missing = set()
    monkeypatch.setattr(
        "pathling.cli.io.path_exists",
        lambda spark, location: location not in missing,
    )
    return missing


@pytest.mark.parametrize(
    "fmt",
    [
        SourceFormat.NDJSON,
        SourceFormat.BUNDLES,
        SourceFormat.PARQUET,
        SourceFormat.DELTA,
    ],
)
def test_read_source_passes_a_remote_location_verbatim(fmt, missing_remote_sources):
    """Every source format hands the reader the location as typed."""
    pc = _RecordingPc()

    read_source(pc, SourceSpec(path=REMOTE_SOURCE, format=fmt), types=["Patient"])

    assert pc.read.calls == [(fmt, REMOTE_SOURCE)]


def test_read_source_rejects_a_missing_remote_location(missing_remote_sources):
    """A missing URI source is an error rather than an empty data source, which
    is what the readers would otherwise return for it."""
    missing_remote_sources.add(REMOTE_SOURCE)
    pc = _RecordingPc()

    with pytest.raises(CliError) as exc_info:
        read_source(pc, SourceSpec(path=REMOTE_SOURCE, format=SourceFormat.DELTA))

    assert exc_info.value.exit_code == 2
    assert f"Input path does not exist: {REMOTE_SOURCE}" in str(exc_info.value)
    assert pc.read.calls == []


# ========== convert ==========


class _RecordingSink:
    """Records the target and save mode of each write."""

    def __init__(self):
        self.writes = []

    def ndjson(self, target, save_mode=None):
        self.writes.append(("ndjson", target, save_mode))

    def parquet(self, target, save_mode=None):
        self.writes.append(("parquet", target, save_mode))

    def delta(self, target, save_mode=None):
        self.writes.append(("delta", target, save_mode))


class _ConvertDataSource:
    """A data source whose writes are recorded."""

    def __init__(self):
        self.write = _RecordingSink()

    def resource_types(self):
        return ["Patient"]


class _ConvertReader:
    """Records the source location and returns a recording data source."""

    def __init__(self):
        self.calls = []
        self.data_source = _ConvertDataSource()

    def _read(self, fmt, path):
        self.calls.append((fmt, path))
        return self.data_source

    def ndjson(self, path):
        return self._read("ndjson", path)

    def delta(self, path):
        return self._read("delta", path)

    def bundles(self, path, types):
        return self._read("bundles", path)


class _ConvertPc:
    """A minimal context for convert that records reads and writes."""

    def __init__(self):
        self.read = _ConvertReader()
        self.spark = "spark"


@pytest.mark.parametrize("to_format", ["ndjson", "parquet", "delta"])
def test_convert_passes_remote_source_and_output_verbatim(
    runner, monkeypatch, wide_stderr, missing_remote_sources, to_format
):
    """The issue's reproduction: a remote source and output reach the reader
    and writer exactly as typed."""
    pc = _ConvertPc()
    monkeypatch.setattr(
        "pathling.cli.session.create_context", lambda config, console=None: pc
    )

    result = runner.invoke(
        cli,
        [
            "convert",
            REMOTE_SOURCE,
            "--from",
            "delta",
            "--to",
            to_format,
            "-o",
            REMOTE_OUTPUT,
        ],
    )

    assert result.exit_code == 0, result.stderr
    assert pc.read.calls == [("delta", REMOTE_SOURCE)]
    assert pc.read.data_source.write.writes == [(to_format, REMOTE_OUTPUT, "error")]
    assert f"Written to {REMOTE_OUTPUT}" in result.stderr


def test_convert_does_not_check_a_remote_output_locally(
    runner, monkeypatch, tmp_path, wide_stderr, missing_remote_sources
):
    """A local path that happens to match the mangled URI does not trip the
    existing-output check; whether a remote output exists is Spark's call."""
    _make_mangled_local_path(tmp_path, monkeypatch, REMOTE_OUTPUT)
    pc = _ConvertPc()
    monkeypatch.setattr(
        "pathling.cli.session.create_context", lambda config, console=None: pc
    )

    result = runner.invoke(
        cli,
        [
            "convert",
            REMOTE_SOURCE,
            "--from",
            "delta",
            "--to",
            "delta",
            "--mode",
            "merge",
            "-o",
            REMOTE_OUTPUT,
        ],
    )

    assert result.exit_code == 0, result.stderr
    assert pc.read.data_source.write.writes == [("delta", REMOTE_OUTPUT, "merge")]


def test_convert_remote_source_without_from_is_a_usage_error(runner, monkeypatch):
    """The issue's second reproduction: a remote source without --from fails
    before Spark, naming the location as typed and the --from option."""
    _forbid_context(monkeypatch)

    result = runner.invoke(
        cli, ["convert", REMOTE_SOURCE, "--to", "ndjson", "-o", "out"]
    )

    assert result.exit_code == 2
    assert REMOTE_SOURCE in result.stderr
    assert "--from" in result.stderr


def test_convert_remote_bundles_without_type_is_a_usage_error(runner, monkeypatch):
    """Bundle resource type discovery reads local files, so a remote Bundles
    source needs --type, and fails before Spark without it."""
    _forbid_context(monkeypatch)

    result = runner.invoke(
        cli,
        [
            "convert",
            REMOTE_SOURCE,
            "--from",
            "bundles",
            "--to",
            "ndjson",
            "-o",
            REMOTE_OUTPUT,
        ],
    )

    assert result.exit_code == 2
    assert "--type" in result.stderr


def test_convert_remote_bundles_with_type_reads_the_location(
    runner, monkeypatch, missing_remote_sources
):
    """With --type, a remote Bundles source is read without discovery."""
    pc = _ConvertPc()
    monkeypatch.setattr(
        "pathling.cli.session.create_context", lambda config, console=None: pc
    )

    result = runner.invoke(
        cli,
        [
            "convert",
            REMOTE_SOURCE,
            "--from",
            "bundles",
            "--type",
            "Patient",
            "--to",
            "ndjson",
            "-o",
            REMOTE_OUTPUT,
        ],
    )

    assert result.exit_code == 0, result.stderr
    assert pc.read.calls == [("bundles", REMOTE_SOURCE)]


# ========== Tabular output ==========


@pytest.mark.parametrize(
    "location, fmt",
    [
        ("s3a://bucket/results/out.csv", OutputFormat.CSV),
        ("s3a://bucket/results/out.ndjson", OutputFormat.NDJSON),
        ("s3a://bucket/results/out.parquet", OutputFormat.PARQUET),
    ],
)
def test_resolve_output_keeps_a_uri_and_infers_its_format(location, fmt):
    """A URI output is kept as typed, and its format comes from its extension."""
    spec = resolve_output(location, None)

    assert spec.path == location
    assert spec.format == fmt


def test_resolve_output_infers_a_tab_from_a_tsv_uri():
    """A .tsv URI defaults the delimiter to a tab, as a local .tsv path does."""
    spec = resolve_output("s3a://bucket/results/out.tsv", None)

    assert spec.format == OutputFormat.CSV
    assert spec.delimiter == "\t"


def test_check_overwrite_skips_a_uri(tmp_path, monkeypatch):
    """A URI is not checked against the local filesystem."""
    _make_mangled_local_path(tmp_path, monkeypatch, REMOTE_OUTPUT)

    check_overwrite(REMOTE_OUTPUT, overwrite=False)


class _FakeFrame:
    """A stand-in DataFrame for :func:`_write_file`, which only needs its
    session and ``repartition``."""

    sparkSession = "spark"

    def repartition(self, partitions):
        return self


@fixture
def recorded_writes(monkeypatch):
    """Replaces the Spark and Hadoop calls made by :func:`_write_file` with
    recorders.

    :param monkeypatch: the pytest monkeypatch fixture.
    :return: a dict of the recorded ``write``, ``departition`` and ``remove``
             calls.
    """
    calls = {"write": [], "departition": [], "remove": []}
    monkeypatch.setattr(
        "pathling.cli.render._write_spark_directory",
        lambda frame, fmt, target, delimiter, header, overwrite: calls["write"].append(
            target
        ),
    )
    monkeypatch.setattr(
        "pathling.cli.render.departition",
        lambda spark, source, target, extension, overwrite: calls["departition"].append(
            (source, target)
        ),
    )
    monkeypatch.setattr(
        "pathling.cli.render.remove_path",
        lambda spark, path: calls["remove"].append(path),
    )
    return calls


def test_departition_temp_directory_is_a_sibling_of_a_uri_target(recorded_writes):
    """The temporary directory sits beside a URI target on the same bucket,
    and the single file is moved to the target as typed."""
    target = "s3a://bucket/results/out.csv"

    _write_file(_FakeFrame(), resolve_output(target, None))

    [temp_dir] = recorded_writes["write"]
    assert temp_dir.startswith("s3a://bucket/results/.out.csv.departition-")
    assert recorded_writes["departition"] == [(temp_dir, target)]
    # The temporary directory is always cleaned up.
    assert recorded_writes["remove"] == [temp_dir]


def test_no_departition_writes_to_a_uri_target_verbatim(recorded_writes):
    """Without departitioning, Spark writes its directory at the URI as typed."""
    target = "s3a://bucket/results/out.csv"

    _write_file(_FakeFrame(), resolve_output(target, None, departition=False))

    assert recorded_writes["write"] == [target]
    assert recorded_writes["departition"] == []


def test_departition_temp_directory_beside_a_uri_without_a_slash(recorded_writes):
    """A URI whose path has no slash keeps its temporary directory beside it,
    rather than at the filesystem root."""
    _write_file(_FakeFrame(), resolve_output("file:out.csv", None))

    [temp_dir] = recorded_writes["write"]
    assert temp_dir.startswith("file:.out.csv.departition-")


# ========== Terminology dataset ==========


def test_terminology_remote_dataset_without_from_is_a_usage_error(runner, monkeypatch):
    """A remote dataset cannot be format-detected, so --from is required."""
    _forbid_context(monkeypatch)

    result = runner.invoke(
        cli,
        [
            "member-of",
            "s3a://bucket/codes.csv",
            "--code-column",
            "code",
            "--system",
            SNOMED,
            "--value-set",
            VALUE_SET,
        ],
    )

    assert result.exit_code == 2
    assert "s3a://bucket/codes.csv" in result.stderr
    assert "--from" in result.stderr


# ========== export ==========


class _ExportReader:
    """Records the keyword arguments passed to ``bulk``."""

    def __init__(self):
        self.calls = []

    def bulk(self, **kwargs):
        self.calls.append(kwargs)
        return _ConvertDataSource()


class _ExportPc:
    """A minimal context for export that records bulk calls."""

    def __init__(self):
        self.spark = "spark"
        self.read = _ExportReader()


@fixture
def export_pc(monkeypatch):
    """Routes export at a recording context and a fake Hadoop filesystem.

    :param monkeypatch: the pytest monkeypatch fixture.
    :return: a tuple of the fake context and the set of locations the fake
             filesystem reports as existing.
    """
    pc = _ExportPc()
    existing = set()

    def fake_exists(spark, location):
        assert spark is pc.spark
        return location in existing

    monkeypatch.setattr(
        "pathling.cli.session.create_context", lambda config, console=None: pc
    )
    monkeypatch.setattr("pathling.cli.export.path_exists", fake_exists)
    # Only the .ndjson files are counted.
    monkeypatch.setattr(
        "pathling.cli.export.list_file_names",
        lambda spark, location: [
            "Patient.0000.ndjson",
            "Condition.0000.ndjson",
            "manifest.json",
        ],
    )
    return pc, existing


def test_export_writes_to_a_remote_output_verbatim(runner, export_pc, wide_stderr):
    """The bulk client receives the remote output directory as typed."""
    pc, _ = export_pc

    result = runner.invoke(cli, ["export", "https://server/fhir", "-o", REMOTE_OUTPUT])

    assert result.exit_code == 0, result.stderr
    assert [call["output_dir"] for call in pc.read.calls] == [REMOTE_OUTPUT]
    assert f"2 files downloaded to {REMOTE_OUTPUT}" in result.stderr


def test_export_refuses_an_existing_remote_output(runner, export_pc):
    """An existing remote output is not deleted without --overwrite.

    The bulk reader deletes an existing output directory before downloading, so
    the existence check must happen first, through Hadoop.
    """
    pc, existing = export_pc
    existing.add(REMOTE_OUTPUT)

    result = runner.invoke(cli, ["export", "https://server/fhir", "-o", REMOTE_OUTPUT])

    assert result.exit_code == 1
    assert "--overwrite" in result.stderr
    assert pc.read.calls == []


def test_export_replaces_an_existing_remote_output_with_overwrite(runner, export_pc):
    """--overwrite allows an existing remote output to be replaced."""
    pc, existing = export_pc
    existing.add(REMOTE_OUTPUT)

    result = runner.invoke(
        cli, ["export", "https://server/fhir", "-o", REMOTE_OUTPUT, "--overwrite"]
    )

    assert result.exit_code == 0, result.stderr
    assert [call["output_dir"] for call in pc.read.calls] == [REMOTE_OUTPUT]


# ========== End to end with file: URIs ==========


@fixture
def ndjson_input(test_data_dir, tmp_path):
    """A local ndjson directory with Patient and Condition data."""
    target = tmp_path / "ndjson"
    target.mkdir()
    for name in ("Patient.ndjson", "Condition.ndjson"):
        shutil.copy(os.path.join(test_data_dir, "ndjson", name), target / name)
    return target


def test_convert_and_view_with_file_uris(
    runner, patched_context, ndjson_input, tmp_path
):
    """convert and view read and write file: URIs end to end, including a
    departitioned single-file output."""
    warehouse = tmp_path / "warehouse"
    view_file = tmp_path / "view.json"
    view_file.write_text(json.dumps(PATIENT_VIEW), encoding="utf-8")
    results = tmp_path / "results" / "patients.csv"

    converted = runner.invoke(
        cli,
        [
            "convert",
            ndjson_input.as_uri(),
            "--from",
            "ndjson",
            "--to",
            "parquet",
            "-o",
            warehouse.as_uri(),
        ],
    )
    assert converted.exit_code == 0, converted.stderr
    assert list(warehouse.glob("Patient.*.parquet"))

    viewed = runner.invoke(
        cli,
        [
            "view",
            warehouse.as_uri(),
            "--from",
            "parquet",
            "--view",
            str(view_file),
            "-o",
            results.as_uri(),
        ],
    )
    assert viewed.exit_code == 0, viewed.stderr
    rows = list(csv.reader(io.StringIO(results.read_text())))
    assert rows[0] == ["id"]
    assert len(rows) == PATIENT_COUNT + 1
    # Only the single file remains; the temporary directory has been removed.
    assert [entry.name for entry in results.parent.iterdir()] == ["patients.csv"]


def test_convert_rejects_a_missing_file_uri_source(runner, patched_context, tmp_path):
    """A missing URI source fails rather than converting nothing."""
    missing = (tmp_path / "missing").as_uri()

    result = runner.invoke(
        cli,
        [
            "convert",
            missing,
            "--from",
            "delta",
            "--to",
            "ndjson",
            "-o",
            str(tmp_path / "out"),
        ],
    )

    assert result.exit_code == 2
    assert "does not exist" in result.stderr
    assert not (tmp_path / "out").exists()


def test_terminology_reads_and_writes_file_uris(
    runner, patched_context, delimited_csv, tmp_path
):
    """A terminology command reads a dataset URI with --from, inferring a tab
    from its .tsv extension, and writes to a URI output."""
    dataset = delimited_csv(
        [["368529001", SNOMED], ["439319006", SNOMED]],
        header=["code", "system"],
        delimiter="\t",
        name="codes.tsv",
    )
    out = tmp_path / "out.tsv"

    result = runner.invoke(
        cli,
        [
            "member-of",
            dataset.as_uri(),
            "--from",
            "csv",
            "--code-column",
            "code",
            "--system",
            SNOMED,
            "--value-set",
            VALUE_SET,
            "-o",
            out.as_uri(),
        ],
    )

    assert result.exit_code == 0, result.stderr
    rows = list(csv.reader(io.StringIO(out.read_text()), delimiter="\t"))
    assert rows[0] == ["code", "system", "member_of"]
    assert len(rows) == 3


def test_export_to_a_file_uri_counts_the_downloaded_files(
    runner, patched_context, bulk_server, tmp_path, wide_stderr
):
    """export downloads to a file: URI and counts the files through Hadoop."""
    out = tmp_path / "export"

    with bulk_server.run():
        result = runner.invoke(
            cli, ["export", bulk_server.url("/fhir"), "-o", out.as_uri()]
        )

    assert result.exit_code == 0, result.stderr
    assert len(list(out.glob("*.ndjson"))) == 2
    assert f"2 files downloaded to {out.as_uri()}" in result.stderr


def test_directory_output_does_not_replace_an_existing_uri(pathling_ctx, tmp_path):
    """Without --overwrite, Spark refuses to write a directory of part files
    over an existing URI target, which the CLI cannot check before Spark starts.
    """
    df = pathling_ctx.spark.createDataFrame([("1",)], "id string")
    existing = tmp_path / "results"
    existing.mkdir()
    (existing / "keep.txt").write_text("existing data")

    with pytest.raises(Exception, match="already exists"):
        _write_file(df, resolve_output(existing.as_uri(), "csv", departition=False))

    assert [entry.name for entry in existing.iterdir()] == ["keep.txt"]


def test_single_file_output_does_not_replace_an_existing_uri(pathling_ctx, tmp_path):
    """Without --overwrite, a departitioned result is not moved over an existing
    file at a URI target, which a local Hadoop rename would silently replace."""
    df = pathling_ctx.spark.createDataFrame([("1",)], "id string")
    existing = tmp_path / "results.csv"
    existing.write_text("existing data")

    with pytest.raises(CliError, match="--overwrite"):
        _write_file(df, resolve_output(existing.as_uri(), None))

    assert existing.read_text() == "existing data"
    # The temporary directory is removed.
    assert [entry.name for entry in tmp_path.iterdir()] == ["results.csv"]


def test_overwrite_writes_a_directory_over_an_existing_uri(pathling_ctx, tmp_path):
    """With --overwrite, a directory of part files replaces an existing target.

    The target is replaced by the write itself rather than removed beforehand,
    since some object stores keep an empty directory after a recursive delete.
    """
    df = pathling_ctx.spark.createDataFrame([("1",)], "id string")
    existing = tmp_path / "results"
    existing.mkdir()
    (existing / "keep.txt").write_text("existing data")

    _write_file(
        df,
        resolve_output(existing.as_uri(), "csv", overwrite=True, departition=False),
    )

    names = [entry.name for entry in existing.iterdir()]
    assert "keep.txt" not in names
    assert any(name.endswith(".csv") for name in names)
