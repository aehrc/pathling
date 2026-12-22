---
sidebar_position: 6
description: The Pathling library provides functions for converting FHIRPath expressions into Spark Columns for filtering and extracting data.
---

# FHIRPath

The library provides functions for converting FHIRPath expressions into Spark Columns. These columns can be used for filtering resources with boolean expressions or extracting values from complex FHIR data structures.

FHIRPath is a path-based navigation and extraction language designed specifically for FHIR data. It provides more expressive power than search parameters, enabling complex queries and data extraction operations.

import Tabs from "@theme/Tabs";
import TabItem from "@theme/TabItem";

## Boolean filtering

FHIRPath expressions that evaluate to boolean values can be used with the `filter` operation to select resources that match specific criteria.

In this example, we filter patients by gender using a FHIRPath boolean expression.

<!--suppress CheckEmptyScriptTag -->
<Tabs>
<TabItem value="python" label="Python">

```python
from pathling import PathlingContext

pc = PathlingContext.create()
data_source = pc.read.ndjson("data/ndjson")
patients = data_source.read("Patient")

# Filter patients using a boolean FHIRPath expression.
gender_filter = pc.fhirpath_to_column("Patient", "gender = 'male'")
patients.filter(gender_filter).select("id", "gender").show()
```

</TabItem>
<TabItem value="r" label="R">

```r
library(sparklyr)
library(pathling)

pc <- pathling_connect()
data_source <- pc %>% pathling_read_ndjson("data/ndjson")
patients <- data_source %>% ds_read("Patient")

# Filter patients using a boolean FHIRPath expression.
patients %>%
        pathling_filter(pc, "Patient", "gender = 'male'") %>%
        select(id, gender) %>%
        show()

pc %>% pathling_disconnect()
```

</TabItem>
<TabItem value="scala" label="Scala">

```scala
import au.csiro.pathling.library.PathlingContext

val pc = PathlingContext.create()
val dataSource = pc.read.ndjson("data/ndjson")
val patients = dataSource.read("Patient")

// Filter patients using a boolean FHIRPath expression.
val genderFilter = pc.fhirPathToColumn("Patient", "gender = 'male'")
patients.filter(genderFilter).select("id", "gender").show()
```

</TabItem>
<TabItem value="java" label="Java">

```java
import au.csiro.pathling.library.PathlingContext;
import au.csiro.pathling.library.io.source.DataSource;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.Column;

class MyApp {

    public static void main(String[] args) {
        PathlingContext pc = PathlingContext.create();
        DataSource dataSource = pc.read().ndjson("data/ndjson");
        Dataset<Row> patients = dataSource.read("Patient");

        // Filter patients using a boolean FHIRPath expression.
        Column genderFilter = pc.fhirPathToColumn("Patient", "gender = 'male'");
        patients.filter(genderFilter)
                .select("id", "gender")
                .show();
    }
}
```

</TabItem>
</Tabs>

Results in:

| id                                   | gender |
| ------------------------------------ | ------ |
| 8ee183e2-b3c0-4151-be94-b945d6aa8c6d | male   |
| 93ee0b14-4f22-4c1a-93e2-b4e5c0d7f0d6 | male   |

## Value extraction

FHIRPath expressions can extract values from FHIR resources. These expressions can be used with `select` or `withColumn` operations to add derived columns to your dataset.

The expression should evaluate to a single value per resource to avoid collection-valued results.

<!--suppress CheckEmptyScriptTag -->
<Tabs>
<TabItem value="python" label="Python">

```python
from pathling import PathlingContext

pc = PathlingContext.create()
data_source = pc.read.ndjson("data/ndjson")
patients = data_source.read("Patient")

# Extract the first given name using FHIRPath.
first_name = pc.fhirpath_to_column("Patient", "name.given.first()")
patients.withColumn("given_name", first_name).select("id", "given_name").show()
```

</TabItem>
<TabItem value="r" label="R">

```r
library(sparklyr)
library(pathling)

pc <- pathling_connect()
data_source <- pc %>% pathling_read_ndjson("data/ndjson")
patients <- data_source %>% ds_read("Patient")

# Extract the first given name using FHIRPath.
patients %>%
        pathling_with_column(pc, "Patient", "name.given.first()", column = "given_name") %>%
        select(id, given_name) %>%
        show()

pc %>% pathling_disconnect()
```

</TabItem>
<TabItem value="scala" label="Scala">

```scala
import au.csiro.pathling.library.PathlingContext

val pc = PathlingContext.create()
val dataSource = pc.read.ndjson("data/ndjson")
val patients = dataSource.read("Patient")

// Extract the first given name using FHIRPath.
val firstName = pc.fhirPathToColumn("Patient", "name.given.first()")
patients.withColumn("given_name", firstName).select("id", "given_name").show()
```

</TabItem>
<TabItem value="java" label="Java">

```java
import au.csiro.pathling.library.PathlingContext;
import au.csiro.pathling.library.io.source.DataSource;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.Column;

class MyApp {

    public static void main(String[] args) {
        PathlingContext pc = PathlingContext.create();
        DataSource dataSource = pc.read().ndjson("data/ndjson");
        Dataset<Row> patients = dataSource.read("Patient");

        // Extract the first given name using FHIRPath.
        Column firstName = pc.fhirPathToColumn("Patient", "name.given.first()");
        patients.withColumn("given_name", firstName)
                .select("id", "given_name")
                .show();
    }
}
```

</TabItem>
</Tabs>

Results in:

| id                                   | given_name |
| ------------------------------------ | ---------- |
| 8ee183e2-b3c0-4151-be94-b945d6aa8c6d | Collin     |
| 7b4d8c2f-9a3e-4d5b-8c1f-2e3d4c5b6a7d | Patrica    |
| 93ee0b14-4f22-4c1a-93e2-b4e5c0d7f0d6 | John       |

## Complex expressions

FHIRPath supports complex expressions including path traversal, filtering, and function calls. This enables sophisticated queries that would be difficult to express with search parameters alone.

<!--suppress CheckEmptyScriptTag -->
<Tabs>
<TabItem value="python" label="Python">

```python
from pathling import PathlingContext

pc = PathlingContext.create()
data_source = pc.read.ndjson("data/ndjson")
patients = data_source.read("Patient")

# Extract the family name from official names only.
official_family = pc.fhirpath_to_column(
    "Patient",
    "name.where(use = 'official').family.first()"
)
patients.withColumn("official_family", official_family).select(
    "id", "official_family"
).show()
```

</TabItem>
<TabItem value="r" label="R">

```r
library(sparklyr)
library(pathling)

pc <- pathling_connect()
data_source <- pc %>% pathling_read_ndjson("data/ndjson")
patients <- data_source %>% ds_read("Patient")

# Extract the family name from official names only.
patients %>%
        pathling_with_column(
                pc,
                "Patient",
                "name.where(use = 'official').family.first()",
                column = "official_family"
        ) %>%
        select(id, official_family) %>%
        show()

pc %>% pathling_disconnect()
```

</TabItem>
<TabItem value="scala" label="Scala">

```scala
import au.csiro.pathling.library.PathlingContext

val pc = PathlingContext.create()
val dataSource = pc.read.ndjson("data/ndjson")
val patients = dataSource.read("Patient")

// Extract the family name from official names only.
val officialFamily = pc.fhirPathToColumn(
    "Patient",
    "name.where(use = 'official').family.first()"
)
patients.withColumn("official_family", officialFamily)
    .select("id", "official_family")
    .show()
```

</TabItem>
<TabItem value="java" label="Java">

```java
import au.csiro.pathling.library.PathlingContext;
import au.csiro.pathling.library.io.source.DataSource;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.Column;

class MyApp {

    public static void main(String[] args) {
        PathlingContext pc = PathlingContext.create();
        DataSource dataSource = pc.read().ndjson("data/ndjson");
        Dataset<Row> patients = dataSource.read("Patient");

        // Extract the family name from official names only.
        Column officialFamily = pc.fhirPathToColumn(
            "Patient",
            "name.where(use = 'official').family.first()"
        );
        patients.withColumn("official_family", officialFamily)
                .select("id", "official_family")
                .show();
    }
}
```

</TabItem>
</Tabs>

Results in:

| id                                   | official_family |
| ------------------------------------ | --------------- |
| 8ee183e2-b3c0-4151-be94-b945d6aa8c6d | Runte378        |
| 7b4d8c2f-9a3e-4d5b-8c1f-2e3d4c5b6a7d | Donnelly735     |

## Combining with other operations

FHIRPath columns can be integrated into larger transformation pipelines, combining filtering and value extraction with other DataFrame operations.

<!--suppress CheckEmptyScriptTag -->
<Tabs>
<TabItem value="python" label="Python">

```python
from pathling import PathlingContext

pc = PathlingContext.create()
data_source = pc.read.ndjson("data/ndjson")
patients = data_source.read("Patient")

# Build a pipeline that filters and extracts data.
gender_filter = pc.fhirpath_to_column("Patient", "gender = 'male'")
birth_year = pc.fhirpath_to_column("Patient", "birthDate.toString().substring(0, 4)")

result = (
    patients
    .filter(gender_filter)
    .withColumn("birth_year", birth_year)
    .select("id", "gender", "birth_year")
    .orderBy("birth_year")
)
result.show()
```

</TabItem>
<TabItem value="r" label="R">

```r
library(sparklyr)
library(pathling)

pc <- pathling_connect()
data_source <- pc %>% pathling_read_ndjson("data/ndjson")
patients <- data_source %>% ds_read("Patient")

# Build a pipeline that filters and extracts data.
result <- patients %>%
        pathling_filter(pc, "Patient", "gender = 'male'") %>%
        pathling_with_column(
                pc,
                "Patient",
                "birthDate.toString().substring(0, 4)",
                column = "birth_year"
        ) %>%
        select(id, gender, birth_year) %>%
        arrange(birth_year)

result %>% show()

pc %>% pathling_disconnect()
```

</TabItem>
<TabItem value="scala" label="Scala">

```scala
import au.csiro.pathling.library.PathlingContext

val pc = PathlingContext.create()
val dataSource = pc.read.ndjson("data/ndjson")
val patients = dataSource.read("Patient")

// Build a pipeline that filters and extracts data.
val genderFilter = pc.fhirPathToColumn("Patient", "gender = 'male'")
val birthYear = pc.fhirPathToColumn("Patient", "birthDate.toString().substring(0, 4)")

val result = patients
    .filter(genderFilter)
    .withColumn("birth_year", birthYear)
    .select("id", "gender", "birth_year")
    .orderBy("birth_year")

result.show()
```

</TabItem>
<TabItem value="java" label="Java">

```java
import au.csiro.pathling.library.PathlingContext;
import au.csiro.pathling.library.io.source.DataSource;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.Column;

class MyApp {

    public static void main(String[] args) {
        PathlingContext pc = PathlingContext.create();
        DataSource dataSource = pc.read().ndjson("data/ndjson");
        Dataset<Row> patients = dataSource.read("Patient");

        // Build a pipeline that filters and extracts data.
        Column genderFilter = pc.fhirPathToColumn("Patient", "gender = 'male'");
        Column birthYear = pc.fhirPathToColumn(
            "Patient",
            "birthDate.toString().substring(0, 4)"
        );

        Dataset<Row> result = patients
                .filter(genderFilter)
                .withColumn("birth_year", birthYear)
                .select("id", "gender", "birth_year")
                .orderBy("birth_year");

        result.show();
    }
}
```

</TabItem>
</Tabs>

Results in:

| id                                   | gender | birth_year |
| ------------------------------------ | ------ | ---------- |
| 8ee183e2-b3c0-4151-be94-b945d6aa8c6d | male   | 1967       |
| 93ee0b14-4f22-4c1a-93e2-b4e5c0d7f0d6 | male   | 1995       |

## Absent elements

A column created from a FHIRPath expression does not depend on any particular dataset. It can be applied to any dataset of the resource type, whatever columns its [schema](./io/schema.md#inferred-schemas) carries, and one column applied to two datasets that hold the same resources under schemas of different widths gives the same results, with the same type.

Where an element that an expression refers to is absent from the schema of a dataset, it evaluates as empty. If the element is primitive, the column has the type that the FHIR definitions give the element, so `birthDate` gives a string column and `name.given` an array of strings, whether or not the data carries them. Such a column can be written to Parquet, and combined with the same column computed over other datasets.

If the result of an expression is a complex element, such as `maritalStatus` or `name`, and the dataset does not carry it, the column has Spark's null type (`void`), or an array of that type for a repeating element. A column of this type cannot be written to Parquet or ORC, and is left out, rather than written as null, when written as JSON. To write such a result, select the primitive elements you need, such as `maritalStatus.coding.code`. The columns of a SQL on FHIR view are always primitive, so views are not affected.

## Single resource evaluation

FHIRPath expressions can also be evaluated against a single FHIR resource provided as a JSON string, without requiring the resource to be part of a DataFrame. This is useful for ad-hoc evaluation, testing expressions, or working with individual resources.

The method returns a list of typed results along with the inferred return type of the expression. In Python, it also returns the output of any `trace()` calls under `traces`.

It also accepts:

- a context expression, which the main expression is evaluated within. The main expression is evaluated once, over all of the items that the context expression selects, rather than once for each item. With the context `name`, the expression `given` gives every given name, and `given.first()` gives only the first of them, as `name.given.first()` does. Use `name.select(given.first())` to get the first given name of each name.
- variables, which the expression can refer to by name. With the variables `{"greeting": "hi"}`, the expression `%greeting` gives `hi`. A variable can be a string, an integer, a boolean or a decimal.

A value of a complex type, such as a `HumanName`, a `Quantity` or an `Extension`, is returned as a string of FHIR JSON. It holds the elements of the value as they are stored, so a quantity keeps its extensions, and each decimal is a JSON number with the text it is stored with.

<!--suppress CheckEmptyScriptTag -->
<Tabs>
<TabItem value="python" label="Python">

```python
from pathling import PathlingContext

pc = PathlingContext.create()

patient_json = '{"resourceType": "Patient", "id": "example", "gender": "male", "name": [{"family": "Smith", "given": ["John"]}]}'

# Evaluate a FHIRPath expression against a single resource.
result = pc.evaluate_fhirpath("Patient", patient_json, "name.family")
for value in result["results"]:
    print(f"{value['type']}: {value['value']}")
print(f"Return type: {result['expectedReturnType']}")
```

</TabItem>
<TabItem value="r" label="R">

```r
library(pathling)

pc <- pathling_connect()

patient_json <- '{"resourceType": "Patient", "id": "example", "gender": "male", "name": [{"family": "Smith", "given": ["John"]}]}'

# Evaluate a FHIRPath expression against a single resource.
result <- pathling_evaluate_fhirpath(pc, "Patient", patient_json, "name.family")
for (entry in result$results) {
  cat(entry$type, ": ", entry$value, "\n")
}
cat("Return type:", result$expectedReturnType, "\n")

pc %>% pathling_disconnect()
```

</TabItem>
<TabItem value="scala" label="Scala">

```scala
import au.csiro.pathling.library.PathlingContext

val pc = PathlingContext.create()

val patientJson = """{"resourceType": "Patient", "id": "example", "gender": "male", "name": [{"family": "Smith", "given": ["John"]}]}"""

// Evaluate a FHIRPath expression against a single resource.
val result = pc.evaluateFhirPath("Patient", patientJson, "name.family")
result.getResults.forEach { value =>
    println(s"${value.getType}: ${value.getValue}")
}
println(s"Return type: ${result.getExpectedReturnType}")
```

</TabItem>
<TabItem value="java" label="Java">

```java
import au.csiro.pathling.library.PathlingContext;
import au.csiro.pathling.fhirpath.evaluation.SingleInstanceEvaluationResult;

class MyApp {

    public static void main(String[] args) {
        PathlingContext pc = PathlingContext.create();

        String patientJson = "{\"resourceType\": \"Patient\", \"id\": \"example\", \"gender\": \"male\", \"name\": [{\"family\": \"Smith\", \"given\": [\"John\"]}]}";

        // Evaluate a FHIRPath expression against a single resource.
        SingleInstanceEvaluationResult result = pc.evaluateFhirPath(
            "Patient", patientJson, "name.family"
        );
        for (SingleInstanceEvaluationResult.TypedValue value : result.getResults()) {
            System.out.println(value.getType() + ": " + value.getValue());
        }
        System.out.println("Return type: " + result.getExpectedReturnType());
    }
}
```

</TabItem>
</Tabs>

Results in:

```
string: Smith
Return type: string
```
