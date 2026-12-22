---
sidebar_position: 3
description: The Pathling library can be used to query datasets of FHIR resources using SQL on FHIR views. This is useful for creating tabular views of FHIR data for use in analytic tools.
---

# Running SQL on FHIR views

import Tabs from "@theme/Tabs";
import TabItem from "@theme/TabItem";

The Pathling library leverages the SQL on FHIR specification to provide a way to
project FHIR data into easy-to-use tabular forms.

Once you have transformed your FHIR data into tabular views, you can choose to
keep it in a Spark dataframe and continue to work with in Apache Spark, or
export it to Python or R dataframes or a variety of different file formats for
use in the tool of your choice.

<!--suppress CheckEmptyScriptTag -->
<Tabs>
<TabItem value="python" label="Python">

```python
from pathling import PathlingContext

pc = PathlingContext.create()
data = pc.read.ndjson("/some/file/location")

result = data.view(
    resource="Patient",
    select=[
        {"column": [{"path": "getResourceKey()", "name": "patient_id"}]},
        {
            "forEach": "address",
            "column": [
                {"path": "line.join('\\n')", "name": "street"},
                {"path": "use", "name": "use"},
                {"path": "city", "name": "city"},
                {"path": "postalCode", "name": "zip"},
            ],
        },
    ],
)

display(result)
```

</TabItem>
<TabItem value="r" label="R">

```r
library(pathling)

pc <- pathling_connect()
data <- pc %>% pathling_read_ndjson("/some/file/location")

result <- data %>% ds_view(
        resource = "Patient",
        select = list(
                list(
                        column = list(
                                list(path = "getResourceKey()", name = "patient_id")
                        )
                ),
                list(
                        forEach = "address",
                        column = list(
                                list(path = "line.join('\\n')", name = "street"),
                                list(path = "use", name = "use"),
                                list(path = "city", name = "city"),
                                list(path = "postalCode", name = "zip")
                        )
                )
        )
)

result %>% show()
```

</TabItem>
<TabItem value="java" label="Java">

```java
package au.csiro.pathling.examples;

import static au.csiro.pathling.views.FhirView.column;
import static au.csiro.pathling.views.FhirView.columns;
import static au.csiro.pathling.views.FhirView.forEach;

import au.csiro.pathling.library.PathlingContext;
import au.csiro.pathling.library.io.source.QueryableDataSource;
import au.csiro.pathling.views.FhirView;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;

class MyApp {

    public static void main(String[] args) {
        PathlingContext pc = PathlingContext.create();
        QueryableDataSource data = pc.read()
                .ndjson("/some/file/location");

        FhirView view = FhirView.ofResource("Patient")
                .select(
                        columns(
                                column("patient_id", "getResourceKey()")
                        ),
                        forEach("address",
                                column("street", "line.join('\\n')"),
                                column("use", "use"),
                                column("city", "city"),
                                column("zip", "postalCode")
                        )
                ).build();

        Dataset<Row> result = data.view(view).execute();

        result.show();
    }
}
```

</TabItem>
<TabItem value="scala" label="Scala">

```scala
import au.csiro.pathling.library.PathlingContext
import au.csiro.pathling.library.io.source.QueryableDataSource
import au.csiro.pathling.views.FhirView
import au.csiro.pathling.views.FhirView._
import org.apache.spark.sql.{Dataset, Row, SparkSession}

val pc = PathlingContext.create()
val data: QueryableDataSource = pc.read()
        .ndjson("/some/file/location")

val view: FhirView = FhirView.ofResource("Patient")
        .select(
            columns(
                column("patient_id", "getResourceKey()")
            ),
            forEach("address",
                column("street", "line.join('\\n')"),
                column("use", "use"),
                column("city", "city"),
                column("zip", "postalCode")
            )
        ).build()

val result: Dataset[Row] = data.view(view).execute()

result.show()
```

</TabItem>
</Tabs>

The result of this query would look something like this:

| patient_id | street                     | use  | city       | zip   |
| ---------- | -------------------------- | ---- | ---------- | ----- |
| Patient/1  | 398 Kautzer Walk Suite 62  | home | Barnstable | 02675 |
| Patient/1  | 186 Nitzsche Forge         | work | Revere     | 02151 |
| Patient/2  | 1087 Quitzon Club          | home | Plymouth   | NULL  |
| Patient/3  | 442 Bruen Arcade           | home | Nantucket  | NULL  |
| Patient/4  | 858 Miller Junction Apt 61 | work | Brockton   | 02301 |

To join the rows of one view to the rows of another, use the `getResourceKey()`
and `getReferenceKey()` functions. See
[SQL on FHIR functions](../fhirpath/sql-on-fhir-functions.md) for the keys that
they produce and the references that they support.

Recursive elements, such as `item` within a Questionnaire, are stored to the
depth that the data reaches. Paths that navigate deeper than this
behave as if the data were absent: a `forEach` produces no rows, a
`forEachOrNull` produces a single row of nulls, and a column is null, or an
empty array if it is a collection column. See
[Navigation beyond the encoded depth](../fhirpath/index.md#navigation-beyond-the-encoded-depth)
for how this applies to FHIRPath expressions in general.

For a more comprehensive example demonstrating SQL on FHIR queries with multiple
views, complex transformations and joins, see
the [SQL on FHIR example](examples/prostate-cancer.md).

## Other view features

The `view` method (`ds_view` in R) accepts `resource`, `select`, `constant` and
`where`. It also accepts a whole view definition as a JSON string through its
`json` argument, which replaces the other parts. In Java and Scala, use
`data.view("Patient").json(viewJson).execute()`.

The following view definition uses the features described below:

```json
{
    "resource": "Patient",
    "constant": [{ "name": "name_use", "valueString": "official" }],
    "where": [{ "path": "gender = 'male'" }],
    "select": [
        {
            "column": [
                { "path": "getResourceKey()", "name": "patient_id" },
                {
                    "path": "name.where(use = %name_use).family.first()",
                    "name": "family"
                },
                { "path": "name.given", "name": "given", "collection": true },
                {
                    "path": "birthDate",
                    "name": "birth_date",
                    "tag": [{ "name": "ansi/type", "value": "DATE" }]
                }
            ]
        },
        {
            "unionAll": [
                {
                    "forEach": "address",
                    "column": [
                        { "path": "city", "name": "city" },
                        { "path": "%rowIndex", "name": "position" }
                    ]
                },
                {
                    "forEach": "contact.address",
                    "column": [
                        { "path": "city", "name": "city" },
                        { "path": "%rowIndex", "name": "position" }
                    ]
                }
            ]
        }
    ]
}
```

### Constants and filters

Each `constant` has a `name` and one typed value, such as `valueString` or
`valueInteger`, and is referred to as `%name` in paths. A resource is included
only if every `where` path is `true` for it.

### Collection columns

A column must have a single value for each row. Set `collection` to `true` for a
path that can give several values, which produces an array. Otherwise the query
fails when a row has more than one value.

### Combining selections

`unionAll` concatenates the rows of several selections. The selections must have
columns with the same names, types and `collection` settings, in the same order.

### Row index

`%rowIndex` is the position, from zero, of the current item within the `forEach`,
`forEachOrNull` or `repeat` that contains it. Outside these it is zero.

### SQL types

A column tag named `ansi/type` sets the SQL type of the output column, using an
ANSI SQL type name such as `DATE`, `TIMESTAMP`, `INTEGER` or `DECIMAL(10,2)`.

## Column types

A column that declares a FHIR type, with the `type` property, has an output
column of that type whether or not the data carries the element. A column that
declares no type takes its type from the FHIR definitions of the element, so it
also has the same type whether or not the element is present in the data.
Declaring column types is still good practice, and is what shareable views do.

The declared `type` must be the FHIR type of the path, or the query fails. For
example, `gender` is a `code`, so declaring it as `string` is an error. A column
must also be a primitive value: a path that gives a complex type, including
Coding or Quantity, is an error. Select its primitive elements instead.

A `decimal` column is output as a string, whether or not it declares its type,
so that a stored decimal keeps its text. Cast it to a numeric type to compute
with it. A column from `fhirpath_to_column` over a decimal is a `DECIMAL(38,8)`
instead.

## Column values

A column gives the FHIRPath value of each item that its expression selects. An
item that has no value is left out: a `date`, `dateTime`, `instant`, `time` or
`decimal` whose stored text is not valid for its type, a decimal whose value,
rounded to eight fractional digits, has more than 30 integer digits, and a
primitive element that has only an id or extensions. A singular column over
such an item is null, and a collection column leaves it out, so a collection column over the
decimals `1.5` and `abc` gives `["1.5"]`. A `forEach`, `forEachOrNull` or
`repeat` still gives a row for every item, so that a nested column can read its
id and extensions.

A column with no declared SQL type gives a stored date, time or decimal as its
stored text. A decimal read from JSON is stored as the text of the number Spark
parsed, so `1.50` in the source gives `1.5`; a decimal written as `1.50` by
another producer gives `1.50`. A decimal computed by the view, such as a
constant, gives its number. A column that selects `toString()` gives the
FHIRPath string of the value, so a stored decimal `1.50` gives `1.5` there.

See [Conformance](./io/schema.md#conformance) for how Pathling reads data that
does not conform to the FHIR definitions.
