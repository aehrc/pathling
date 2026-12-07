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

"""Output rendering and progress reporting for the command line interface.

Tabular results render to a human-readable table by default, with CSV and
NDJSON alternatives for piping, and file output (CSV, NDJSON, Parquet, and
Delta) via ``-o``. File output is produced by Spark's native writers and, by
default, departitioned to a single file at the requested path. Data is written
to stdout; progress, status, and the write confirmation go to stderr so that
piped output stays clean.

Author: John Grimes.
"""

from __future__ import annotations

import codecs
import csv
import io
import json
import uuid
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path, PurePath
from typing import TYPE_CHECKING, Callable, Iterator, List, Optional, Sequence, Union

import click
from rich.console import Console
from rich.table import Table

from pathling.cli.departition import departition, remove_path
from pathling.cli.errors import EXIT_USAGE, CliError, existing_output_error
from pathling.cli.io import is_uri

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

# The default cap on rows collected for stdout table rendering.
DEFAULT_LIMIT = 50


class OutputFormat:
    """The recognised output formats."""

    TABLE = "table"
    CSV = "csv"
    NDJSON = "ndjson"
    PARQUET = "parquet"
    DELTA = "delta"


# Formats that require ``-o`` because they cannot render to stdout.
PATH_REQUIRED_FORMATS = (OutputFormat.PARQUET, OutputFormat.DELTA)

# Maps each departitioned file format to the extension Spark gives its part
# files, used to select the single data file from the temporary output
# directory.
_PART_EXTENSIONS = {
    OutputFormat.CSV: "csv",
    OutputFormat.NDJSON: "json",
    OutputFormat.PARQUET: "parquet",
}

# The complete set of output formats accepted by the ``--format`` option, shared
# by every command that produces tabular output.
OUTPUT_FORMAT_CHOICE = click.Choice(
    [
        OutputFormat.TABLE,
        OutputFormat.CSV,
        OutputFormat.NDJSON,
        OutputFormat.PARQUET,
        OutputFormat.DELTA,
    ]
)


def decode_delimiter(value: str) -> str:
    """Decodes and validates a CSV field separator supplied on the command line.

    The raw value is escape-decoded so a tab can be supplied as ``\\t`` rather
    than a literal tab, then validated to be exactly one character that is not a
    CSV row terminator. Validation runs at option-parse time (before any Spark
    session starts) by raising :class:`click.BadParameter`, which Click renders
    as a usage error with a non-zero exit code.

    :param value: the raw ``--delimiter`` value.
    :return: the decoded single-character delimiter.
    :raises click.BadParameter: when the value cannot be escape-decoded, is not
            exactly one character (including empty), or decodes to a carriage
            return or line feed.
    :example:
        >>> decode_delimiter("\\t")
        '\\t'
        >>> decode_delimiter(";")
        ';'
    """
    try:
        decoded = codecs.decode(value, "unicode_escape")
    except UnicodeDecodeError as exc:
        raise click.BadParameter(
            f"could not decode {value!r}. Provide a single character, "
            "optionally as a backslash escape such as '\\t'."
        ) from exc
    if len(decoded) != 1:
        raise click.BadParameter(
            f"must be a single character, but {value!r} is "
            f"{'empty' if decoded == '' else f'{len(decoded)} characters'}."
        )
    if decoded in ("\r", "\n"):
        raise click.BadParameter(
            "must not be a carriage return or line feed, which would collide "
            "with CSV row terminators."
        )
    return decoded


def default_delimiter_for_path(path: Optional[Union[str, PurePath]]) -> str:
    """Resolves the default field separator implied by a path's extension.

    A ``.tsv`` path means tab-separated, matched case-insensitively as format
    inference is; every other path, and the absence of a path (stdout), takes the
    base comma default. This is consulted only when ``--delimiter`` was not
    supplied, and independently for the input and the output side, so each side's
    default comes from its own path.

    :param path: the path or URI for the side being resolved, or None when there
           is no path (CSV to stdout).
    :return: the default single-character field separator for that side.
    :example:
        >>> default_delimiter_for_path(Path("codes.tsv"))
        '\\t'
        >>> default_delimiter_for_path(Path("codes.csv"))
        ','
        >>> default_delimiter_for_path(None)
        ','
    """
    if path is not None and PurePath(path).suffix.lower() == ".tsv":
        return "\t"
    return ","


def tab_inference_notice(action: str, path: Union[str, Path]) -> str:
    """Builds the notice announcing a tab delimiter derived from a path.

    A default the user did not type, derived from their filename, is announced
    rather than assumed. Both sides share this wording so they cannot drift; only
    the leading verb differs.

    :param action: the leading verb, ``Reading`` for the input side or
           ``Writing`` for the output side.
    :param path: the path the delimiter was inferred from, as the user gave it.
    :return: the notice text, for printing on standard error.
    :example:
        >>> tab_inference_notice("Reading", "codes.tsv")
        'Reading codes.tsv as tab-separated CSV, inferred from the .tsv extension.'
    """
    return f"{action} {path} as tab-separated CSV, inferred from the .tsv extension."


def _delimiter_callback(
    ctx: click.Context, param: click.Parameter, value: Optional[str]
) -> Optional[str]:
    """Click callback that decodes and validates the ``--delimiter`` value.

    An absent value is passed through untouched, meaning "not supplied - infer
    each side from its own path" (see :func:`default_delimiter_for_path`).

    :param ctx: the Click context (unused).
    :param param: the Click parameter (unused).
    :param value: the raw option value, or None when the option was omitted.
    :return: the decoded single-character delimiter, or None when omitted.
    :raises click.BadParameter: when a supplied value is invalid (see
            :func:`decode_delimiter`).
    """
    if value is None:
        return None
    return decode_delimiter(value)


def output_options(func: Callable) -> Callable:
    """Applies the shared output options to a command callback.

    These options form the common output surface of every command that emits a
    result DataFrame - ``--format``, ``-o``/``--output``, ``--limit``,
    ``--overwrite``, ``--departition/--no-departition``, ``--delimiter``, and
    ``--header/--no-header`` - and are resolved together by
    :func:`resolve_output` and consumed by :func:`write_output`. The delimiter
    and header apply to CSV output only and are no-ops for other formats.
    ``--delimiter`` has no fixed default: when it is omitted each side resolves
    its own separator from its own path (see
    :func:`default_delimiter_for_path`), and a supplied value applies to both.

    :param func: the command callback to decorate.
    :return: the decorated callback.
    """
    options = [
        click.option(
            "--format",
            "output_format",
            type=OUTPUT_FORMAT_CHOICE,
            help="Output format (default: table; inferred from -o extension).",
        ),
        click.option(
            "-o", "--output", "output", help="Write results to this path or URI."
        ),
        click.option(
            "--limit",
            default=DEFAULT_LIMIT,
            show_default=True,
            help="Row cap for table output.",
        ),
        click.option(
            "--overwrite", is_flag=True, help="Replace an existing output path."
        ),
        click.option(
            "--departition/--no-departition",
            "departition",
            default=True,
            show_default=True,
            help="Write file output as a single file (or a Spark directory of "
            "part files).",
        ),
        click.option(
            "--delimiter",
            "delimiter",
            callback=_delimiter_callback,
            help="Field separator for CSV input and output (default: a tab for "
            "a .tsv path, otherwise ',').",
        ),
        click.option(
            "--header/--no-header",
            "header",
            default=True,
            show_default=True,
            help="Include a header row in CSV output (default: enabled).",
        ),
    ]
    for option in reversed(options):
        func = option(func)
    return func


# Maps file extensions to output formats for inference.
_EXTENSION_FORMATS = {
    ".csv": OutputFormat.CSV,
    # A .tsv file is CSV output; the extension governs the delimiter rather than
    # the format, defaulting it to a tab (see default_delimiter_for_path).
    ".tsv": OutputFormat.CSV,
    ".ndjson": OutputFormat.NDJSON,
    ".jsonl": OutputFormat.NDJSON,
    ".parquet": OutputFormat.PARQUET,
}


@dataclass
class OutputSpec:
    """Describes where and how results leave the CLI.

    :param path: the output path, or None to write to stdout.
    :param format: one of the :class:`OutputFormat` values.
    :param limit: the row cap for stdout table rendering.
    :param overwrite: whether an existing output path may be replaced.
    :param departition: whether file output is departitioned to a single file
           (the default) rather than left as a Spark directory of part files.
    :param delimiter: the resolved field separator for CSV output (stdout and
           file), always a concrete character; applies to CSV only, a no-op for
           other formats.
    :param delimiter_inferred: whether the delimiter was resolved from the output
           path rather than supplied as a flag. Only an inference is announced to
           the user, since an explicit value needs no announcement.
    :param header: whether CSV output includes a header row; applies to CSV
           only, a no-op for other formats.
    """

    path: Optional[str]
    format: str
    limit: int = DEFAULT_LIMIT
    overwrite: bool = False
    departition: bool = True
    delimiter: str = ","
    delimiter_inferred: bool = False
    header: bool = True


def infer_format_from_extension(path: Union[str, PurePath]) -> Optional[str]:
    """Infers an output format from a file extension.

    :param path: the output path or URI. Only its final component is examined,
           so a URI may be given as it is.
    :return: the inferred format, or None when the extension is unrecognised.
    """
    return _EXTENSION_FORMATS.get(PurePath(path).suffix.lower())


def resolve_output(
    output_path: Optional[str],
    format_flag: Optional[str],
    limit: int = DEFAULT_LIMIT,
    overwrite: bool = False,
    departition: bool = True,
    delimiter: Optional[str] = None,
    header: bool = True,
) -> OutputSpec:
    """Resolves and validates output options.

    :param output_path: the ``-o`` path, or None for stdout.
    :param format_flag: the ``--format`` value, or None to default/infer.
    :param limit: the stdout table row cap.
    :param overwrite: whether replacing an existing output path is allowed.
    :param departition: whether file output is departitioned to a single file.
    :param delimiter: the CSV field separator, already decoded and validated by
           the option callback, or None to derive the output-side default from
           the output path; a no-op for non-CSV formats.
    :param header: whether CSV output includes a header row; a no-op for non-CSV
           formats.
    :return: the resolved :class:`OutputSpec`.
    :raises CliError: when the combination of options is invalid.
    """
    path = output_path or None

    if format_flag is not None:
        fmt = format_flag
    elif path is not None:
        if PurePath(path).suffix.lower() == ".json":
            # The JSON-array format has been removed; point the user at NDJSON
            # rather than silently treating a .json file as newline-delimited.
            raise CliError(
                "The JSON-array output format has been removed. Use --format "
                "ndjson, or a .ndjson filename, for newline-delimited JSON.",
                exit_code=EXIT_USAGE,
            )
        inferred = infer_format_from_extension(path)
        if inferred is None:
            raise CliError(
                f"Could not infer an output format from '{path}'. "
                "Use --format csv|ndjson|parquet|delta.",
                exit_code=EXIT_USAGE,
            )
        fmt = inferred
    else:
        fmt = OutputFormat.TABLE

    if fmt == OutputFormat.TABLE and path is not None:
        raise CliError(
            "The table format cannot be written to a file. Use --format "
            "csv|ndjson|parquet|delta with -o, or drop -o for a table.",
            exit_code=EXIT_USAGE,
        )
    if fmt in PATH_REQUIRED_FORMATS and path is None:
        raise CliError(
            f"The {fmt} format requires an output path. Add -o <path>.",
            exit_code=EXIT_USAGE,
        )

    # An omitted delimiter takes its default from the output path, so a .tsv
    # target is tab-separated without the user naming the separator. Recording
    # that it was inferred lets the impure layer announce it.
    delimiter_inferred = delimiter is None
    resolved_delimiter = (
        default_delimiter_for_path(path) if delimiter_inferred else delimiter
    )

    return OutputSpec(
        path=path,
        format=fmt,
        limit=limit,
        overwrite=overwrite,
        departition=departition,
        delimiter=resolved_delimiter,
        delimiter_inferred=delimiter_inferred,
        header=header,
    )


def check_overwrite(path: str, overwrite: bool) -> None:
    """Fails when a local output path already exists and overwrite was not
    requested.

    A URI is not checked: the local filesystem says nothing about it, and
    checking it would need a Spark session.

    :param path: the output path or URI to check.
    :param overwrite: whether overwriting is permitted.
    :raises CliError: when the path exists and overwrite is False.
    """
    if not overwrite and not is_uri(path) and Path(path).exists():
        raise existing_output_error(path)


def _cell(value: object) -> str:
    """Formats a value as a table cell string.

    :param value: the cell value.
    :return: an empty string for None, otherwise the string form.
    """
    return "" if value is None else str(value)


def render_table(columns: Sequence[str], rows: Sequence[Sequence]) -> str:
    """Renders rows as a human-readable table with a row-count caption.

    :param columns: the column names.
    :param rows: the row values.
    :return: the rendered table as a string.
    """
    table = Table(caption=f"{len(rows)} rows", caption_justify="left")
    for column in columns:
        table.add_column(str(column))
    for row in rows:
        table.add_row(*[_cell(value) for value in row])
    buffer = io.StringIO()
    # Disable markup and highlighting so that data values containing square
    # brackets (e.g. Spark error codes or array-like strings) render verbatim
    # rather than being interpreted as Rich markup.
    Console(file=buffer, width=120, markup=False, highlight=False).print(table)
    return buffer.getvalue()


def render_csv(
    columns: Sequence[str],
    rows: Sequence[Sequence],
    delimiter: str = ",",
    header: bool = True,
) -> str:
    """Renders rows as CSV, optionally with a header line.

    :param columns: the column names.
    :param rows: the row values.
    :param delimiter: the field separator (default comma).
    :param header: whether to emit the header line (default True).
    :return: the CSV text.
    """
    buffer = io.StringIO()
    writer = csv.writer(buffer, delimiter=delimiter, lineterminator="\n")
    if header:
        writer.writerow(list(columns))
    for row in rows:
        writer.writerow(["" if value is None else value for value in row])
    return buffer.getvalue()


def _records(columns: Sequence[str], rows: Sequence[Sequence]) -> List[dict]:
    """Builds a list of column-keyed dicts from rows.

    :param columns: the column names.
    :param rows: the row values.
    :return: a list of record dicts preserving column order.
    """
    return [dict(zip(columns, row)) for row in rows]


def render_ndjson(columns: Sequence[str], rows: Sequence[Sequence]) -> str:
    """Renders rows as newline-delimited JSON objects.

    :param columns: the column names.
    :param rows: the row values.
    :return: the NDJSON text.
    """
    return "\n".join(
        json.dumps(record, default=str) for record in _records(columns, rows)
    )


def render_rows(
    columns: Sequence[str],
    rows: Sequence[Sequence],
    fmt: str,
    delimiter: str = ",",
    header: bool = True,
) -> str:
    """Renders rows in the requested stdout format.

    :param columns: the column names.
    :param rows: the row values.
    :param fmt: one of table, csv, or ndjson.
    :param delimiter: the CSV field separator; ignored for non-CSV formats.
    :param header: whether CSV output includes a header line; ignored for
           non-CSV formats.
    :return: the rendered text.
    :raises CliError: when the format cannot render to stdout.
    """
    if fmt == OutputFormat.TABLE:
        return render_table(columns, rows)
    if fmt == OutputFormat.CSV:
        return render_csv(columns, rows, delimiter, header)
    if fmt == OutputFormat.NDJSON:
        return render_ndjson(columns, rows)
    raise CliError(
        f"The {fmt} format cannot be rendered to stdout.", exit_code=EXIT_USAGE
    )


def stderr_console() -> Console:
    """Creates a Rich console that writes to stderr.

    Markup and highlighting are disabled so that arbitrary message text - error
    messages, file paths, and JVM error codes that may contain square brackets -
    is printed verbatim and never misinterpreted as Rich markup (which would
    otherwise raise a ``MarkupError``).

    :return: a console bound to stderr for progress and status messages.
    """
    return Console(stderr=True, markup=False, highlight=False)


@contextmanager
def progress_status(
    console: Console, message: str, verbose: bool = False
) -> Iterator[None]:
    """Shows a status spinner on stderr for a long-running stage.

    :param console: the stderr console.
    :param message: the status message to display.
    :param verbose: when True, print a plain line instead of a spinner so that
           it does not interfere with verbose log output.
    """
    if verbose:
        console.print(message)
        yield
        return
    with console.status(message):
        yield


def write_output(df: DataFrame, spec: OutputSpec, console: Console) -> None:
    """Writes a result DataFrame to stdout or a file per the output spec.

    For stdout, the table format is capped at ``spec.limit`` rows; other
    formats stream the full result. File output is produced by Spark's native
    writers (see :func:`_write_file`) and confirmed with a single stderr line
    naming the format and path. A tab delimiter derived from a ``.tsv`` target is
    announced on stderr before the write begins, since the user did not name it.

    :param df: the result Spark DataFrame.
    :param spec: the resolved output specification.
    :param console: the stderr console for the notice and confirmation messages.
    :raises CliError: when the output path exists without ``--overwrite``.
    """
    columns = list(df.columns)

    if spec.path is None:
        if spec.format == OutputFormat.TABLE:
            rows = [list(row) for row in df.limit(spec.limit).collect()]
        else:
            rows = [list(row) for row in df.collect()]
        text = render_rows(columns, rows, spec.format, spec.delimiter, spec.header)
        # Strip any trailing newline so print's own newline does not introduce
        # a spurious blank line (which would parse as an empty CSV row).
        print(text.rstrip("\n"))
        return

    check_overwrite(spec.path, spec.overwrite)
    # Announce an inferred tab before writing, and only where the delimiter is
    # actually consulted: a non-CSV format ignores it entirely, and an explicit
    # value was the user's own choice.
    if (
        spec.format == OutputFormat.CSV
        and spec.delimiter_inferred
        and spec.delimiter == "\t"
    ):
        console.print(tab_inference_notice("Writing", spec.path))
    _write_file(df, spec)
    console.print(f"Wrote {spec.format} output to {spec.path}.")


def _write_file(df: DataFrame, spec: OutputSpec) -> None:
    """Writes a result DataFrame to a file using Spark's native writers.

    CSV, NDJSON, and Parquet are written by Spark rather than collected onto
    the driver, so a result larger than driver memory can be written. By
    default the output is departitioned to a single file: the frame is
    repartitioned to one partition, written to a uniquely named temporary
    directory beside the target (on the same filesystem, so the final move is a
    rename), and the single data part file is moved to the target path before
    the temporary directory is removed. Delta is always written as a Spark
    table directory and is never departitioned.

    No row count is reported: a Spark write returns none, and obtaining one
    would require collecting the result or re-executing the query (re-running
    terminology UDFs against the server).

    :param df: the result Spark DataFrame.
    :param spec: the resolved output specification with a non-None path.
    :raises CliError: when departitioning finds more than one data part file.
    """
    path = spec.path
    spark = df.sparkSession

    if spec.format == OutputFormat.DELTA:
        writer = df.write.format("delta")
        if spec.overwrite:
            writer = writer.mode("overwrite")
        writer.save(path)
        return

    # An existing target is replaced only under --overwrite, at the moment of
    # the write or move, rather than removed up front: some object stores keep an
    # empty directory after a recursive delete, which would still be in the way.
    if not spec.departition:
        # Leave Spark's native directory of part files at the target, written
        # with full parallelism (no repartition to a single partition).
        _write_spark_directory(
            df,
            spec.format,
            path,
            spec.delimiter,
            spec.header,
            overwrite=spec.overwrite,
        )
        return

    part_extension = _PART_EXTENSIONS[spec.format]
    # A uniquely named, hidden sibling of the target keeps the temporary output
    # on the same filesystem so departitioning moves rather than copies.
    temp_dir = _sibling(path, f".departition-{uuid.uuid4().hex}")
    try:
        _write_spark_directory(
            df.repartition(1),
            spec.format,
            temp_dir,
            spec.delimiter,
            spec.header,
            overwrite=False,
        )
        departition(spark, temp_dir, path, part_extension, overwrite=spec.overwrite)
    finally:
        # Always remove the temporary directory, including on a write failure.
        remove_path(spark, temp_dir)


def _sibling(location: str, suffix: str) -> str:
    """Builds the location of a hidden sibling of a path or URI.

    The sibling is named after the location's final component, with a leading
    dot and the given suffix. A URI is split after its last ``/``, or after its
    scheme when its path has none, rather than parsed with ``pathlib``, which
    would collapse the ``//`` after its scheme.

    :param location: the path or URI.
    :param suffix: the text appended to the final component's name.
    :return: the sibling's location, in the same form as ``location``.
    :example:
        >>> _sibling("s3a://bucket/results/out.csv", ".tmp")
        's3a://bucket/results/.out.csv.tmp'
        >>> _sibling("file:out.csv", ".tmp")
        'file:.out.csv.tmp'
        >>> _sibling("results/out.csv", ".tmp")
        'results/.out.csv.tmp'
    """
    if is_uri(location):
        location = location.rstrip("/")
        cut = max(location.rfind("/"), location.find(":")) + 1
        return f"{location[:cut]}.{location[cut:]}{suffix}"
    path = Path(location)
    return str(path.parent / f".{path.name}{suffix}")


def _write_spark_directory(
    frame: DataFrame,
    fmt: str,
    target_dir: Union[str, Path],
    delimiter: str = ",",
    header: bool = True,
    overwrite: bool = False,
) -> None:
    """Writes a frame to a Spark directory of part files in the given format.

    :param frame: the Spark DataFrame to write (already repartitioned as
           required by the caller).
    :param fmt: the file format - CSV, NDJSON, or Parquet.
    :param target_dir: the directory Spark writes its part files into.
    :param delimiter: the CSV field separator; ignored for non-CSV formats.
    :param header: whether a CSV header row is written; ignored for non-CSV
           formats.
    :param overwrite: whether an existing target is replaced; when False, Spark
           refuses to write over one.
    """
    writer = frame.write.mode("overwrite" if overwrite else "errorifexists")
    if fmt == OutputFormat.CSV:
        writer.option("header", "true" if header else "false").option(
            "sep", delimiter
        ).csv(str(target_dir))
    elif fmt == OutputFormat.NDJSON:
        # Retain null-valued fields so every record carries the same keys,
        # matching the prior driver-side behaviour.
        writer.option("ignoreNullFields", "false").json(str(target_dir))
    else:
        writer.parquet(str(target_dir))
