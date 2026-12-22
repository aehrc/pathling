---
sidebar_position: 5
description: The Pathling library provides functions for converting FHIR search expressions into Spark Columns for filtering resources.
---

# Search

The library provides functions for converting FHIR search expressions into Spark Columns. These columns can be used to filter resources based on search criteria defined in the FHIR specification.

Search parameters provide a standardised way to filter FHIR resources. For example, you can filter patients by gender, birth date, or active status using the same search syntax used in FHIR API queries.

import Tabs from "@theme/Tabs";
import TabItem from "@theme/TabItem";

## Basic filtering

The `search_to_column` function converts a FHIR search expression into a boolean Column that can be used with the `filter` operation.

In this example, we filter patients by gender using a simple search parameter.

<!--suppress CheckEmptyScriptTag -->
<Tabs>
<TabItem value="python" label="Python">

```python
from pathling import PathlingContext

pc = PathlingContext.create()
data_source = pc.read.ndjson("data/ndjson")
patients = data_source.read("Patient")

# Filter patients by gender.
gender_filter = pc.search_to_column("Patient", "gender=male")
patients.filter(gender_filter).select("id", "gender", "name.family").show()
```

</TabItem>
<TabItem value="r" label="R">

```r
library(sparklyr)
library(pathling)

pc <- pathling_connect()
data_source <- pc %>% pathling_read_ndjson("data/ndjson")
patients <- data_source %>% ds_read("Patient")

# Filter patients by gender using search syntax.
patients %>%
        pathling_filter(pc, "Patient", "gender=male", type = "search") %>%
        pathling_with_column(pc, "Patient", "name.family.join(', ')", column = "family") %>%
        select(id, gender, family) %>%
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

// Filter patients by gender.
val genderFilter = pc.searchToColumn("Patient", "gender=male")
patients.filter(genderFilter).select("id", "gender", "name.family").show()
```

</TabItem>
<TabItem value="java" label="Java">

```java
import au.csiro.pathling.library.PathlingContext;
import au.csiro.pathling.io.source.DataSource;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.Column;

class MyApp {

    public static void main(String[] args) {
        PathlingContext pc = PathlingContext.create();
        DataSource dataSource = pc.read().ndjson("data/ndjson");
        Dataset<Row> patients = dataSource.read("Patient");

        // Filter patients by gender.
        Column genderFilter = pc.searchToColumn("Patient", "gender=male");
        patients.filter(genderFilter)
                .select("id", "gender", "name.family")
                .show();
    }
}
```

</TabItem>
</Tabs>

Results in:

| id                                   | gender | family   |
| ------------------------------------ | ------ | -------- |
| 8ee183e2-b3c0-4151-be94-b945d6aa8c6d | male   | Runte378 |
| 93ee0b14-4f22-4c1a-93e2-b4e5c0d7f0d6 | male   | Smith    |

## Boolean logic

### AND logic

Multiple search parameters can be combined using `&`, which applies AND logic. All conditions must be satisfied for a resource to match.

<!--suppress CheckEmptyScriptTag -->
<Tabs>
<TabItem value="python" label="Python">

```python
from pathling import PathlingContext

pc = PathlingContext.create()
data_source = pc.read.ndjson("data/ndjson")
patients = data_source.read("Patient")

# Filter patients by gender AND active status.
combined_filter = pc.search_to_column("Patient", "gender=male&active=true")
patients.filter(combined_filter).select("id", "gender", "active").show()
```

</TabItem>
<TabItem value="r" label="R">

```r
library(sparklyr)
library(pathling)

pc <- pathling_connect()
data_source <- pc %>% pathling_read_ndjson("data/ndjson")
patients <- data_source %>% ds_read("Patient")

# Filter patients by gender AND active status.
patients %>%
        pathling_filter(pc, "Patient", "gender=male&active=true", type = "search") %>%
        select(id, gender, active) %>%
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

// Filter patients by gender AND active status.
val combinedFilter = pc.searchToColumn("Patient", "gender=male&active=true")
patients.filter(combinedFilter).select("id", "gender", "active").show()
```

</TabItem>
<TabItem value="java" label="Java">

```java
import au.csiro.pathling.library.PathlingContext;
import au.csiro.pathling.io.source.DataSource;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.Column;

class MyApp {

    public static void main(String[] args) {
        PathlingContext pc = PathlingContext.create();
        DataSource dataSource = pc.read().ndjson("data/ndjson");
        Dataset<Row> patients = dataSource.read("Patient");

        // Filter patients by gender AND active status.
        Column combinedFilter = pc.searchToColumn("Patient", "gender=male&active=true");
        patients.filter(combinedFilter)
                .select("id", "gender", "active")
                .show();
    }
}
```

</TabItem>
</Tabs>

Results in:

| id                                   | gender | active |
| ------------------------------------ | ------ | ------ |
| 8ee183e2-b3c0-4151-be94-b945d6aa8c6d | male   | true   |

### OR logic

Multiple values for the same parameter can be combined using commas, which applies OR logic. A resource matches if any of the values match.

<!--suppress CheckEmptyScriptTag -->
<Tabs>
<TabItem value="python" label="Python">

```python
from pathling import PathlingContext

pc = PathlingContext.create()
data_source = pc.read.ndjson("data/ndjson")
patients = data_source.read("Patient")

# Filter patients with gender male OR female.
or_filter = pc.search_to_column("Patient", "gender=male,female")
patients.filter(or_filter).select("id", "gender").show()
```

</TabItem>
<TabItem value="r" label="R">

```r
library(sparklyr)
library(pathling)

pc <- pathling_connect()
data_source <- pc %>% pathling_read_ndjson("data/ndjson")
patients <- data_source %>% ds_read("Patient")

# Filter patients with gender male OR female.
patients %>%
        pathling_filter(pc, "Patient", "gender=male,female", type = "search") %>%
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

// Filter patients with gender male OR female.
val orFilter = pc.searchToColumn("Patient", "gender=male,female")
patients.filter(orFilter).select("id", "gender").show()
```

</TabItem>
<TabItem value="java" label="Java">

```java
import au.csiro.pathling.library.PathlingContext;
import au.csiro.pathling.io.source.DataSource;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.Column;

class MyApp {

    public static void main(String[] args) {
        PathlingContext pc = PathlingContext.create();
        DataSource dataSource = pc.read().ndjson("data/ndjson");
        Dataset<Row> patients = dataSource.read("Patient");

        // Filter patients with gender male OR female.
        Column orFilter = pc.searchToColumn("Patient", "gender=male,female");
        patients.filter(orFilter)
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
| 7b4d8c2f-9a3e-4d5b-8c1f-2e3d4c5b6a7d | female |

## Value encoding and escaping

Search values are URL-decoded, as in a query string, so a literal `+` becomes a
space. Write `+` as `%2B`, `&` as `%26` and `%` as `%25`. This matters for a
date with a positive time zone offset, such as
`date=ge2020-01-01T00:00:00%2B10:00`.

A backslash escapes the next character: `\,` is a literal comma rather than a
separator between alternative values, and `\\` is a literal backslash.

## Comparison prefixes

Search parameters support prefixes for comparisons on dates, numbers, and quantities. The following prefixes are supported:

- `eq` (equal, default)
- `ne` (not equal)
- `lt` (less than)
- `le` (less than or equal)
- `gt` (greater than)
- `ge` (greater than or equal)

### Date comparisons

Prefixes can be applied to date search parameters to filter based on temporal relationships.

A date search value and a stored date are each treated as the range their precision implies, as described in the [FHIR search specification](https://hl7.org/fhir/R4/search.html#prefix). Without a prefix, or with `eq`, a resource matches when the search range fully contains the stored range: `birthdate=1980-06` matches a birth date of `1980-06-15`, but `birthdate=1980-06-15` does not match a birth date of `1980`. `ne` matches when the search range does not fully contain the stored range. `ge` matches when the stored range continues after the search range or is contained in it, so `birthdate=ge1980-06` matches a birth date of `1980`, and `le` matches when the stored range starts before the search range or is contained in it.

<!--suppress CheckEmptyScriptTag -->
<Tabs>
<TabItem value="python" label="Python">

```python
from pathling import PathlingContext

pc = PathlingContext.create()
data_source = pc.read.ndjson("data/ndjson")
patients = data_source.read("Patient")

# Filter patients born on or after 1990-01-01.
date_filter = pc.search_to_column("Patient", "birthdate=ge1990-01-01")
patients.filter(date_filter).select("id", "birthDate").show()
```

</TabItem>
<TabItem value="r" label="R">

```r
library(sparklyr)
library(pathling)

pc <- pathling_connect()
data_source <- pc %>% pathling_read_ndjson("data/ndjson")
patients <- data_source %>% ds_read("Patient")

# Filter patients born on or after 1990-01-01.
patients %>%
        pathling_filter(pc, "Patient", "birthdate=ge1990-01-01", type = "search") %>%
        select(id, birthDate) %>%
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

// Filter patients born on or after 1990-01-01.
val dateFilter = pc.searchToColumn("Patient", "birthdate=ge1990-01-01")
patients.filter(dateFilter).select("id", "birthDate").show()
```

</TabItem>
<TabItem value="java" label="Java">

```java
import au.csiro.pathling.library.PathlingContext;
import au.csiro.pathling.io.source.DataSource;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.Column;

class MyApp {

    public static void main(String[] args) {
        PathlingContext pc = PathlingContext.create();
        DataSource dataSource = pc.read().ndjson("data/ndjson");
        Dataset<Row> patients = dataSource.read("Patient");

        // Filter patients born on or after 1990-01-01.
        Column dateFilter = pc.searchToColumn("Patient", "birthdate=ge1990-01-01");
        patients.filter(dateFilter)
                .select("id", "birthDate")
                .show();
    }
}
```

</TabItem>
</Tabs>

Results in:

| id                                   | birthDate  |
| ------------------------------------ | ---------- |
| 93ee0b14-4f22-4c1a-93e2-b4e5c0d7f0d6 | 1995-06-15 |

### Quantity comparisons

Prefixes also apply to quantity parameters, enabling filtering based on numeric values with units.

<!--suppress CheckEmptyScriptTag -->
<Tabs>
<TabItem value="python" label="Python">

```python
from pathling import PathlingContext

pc = PathlingContext.create()
data_source = pc.read.ndjson("data/ndjson")
observations = data_source.read("Observation")

# Filter observations with value greater than or equal to 80 mmHg.
quantity_filter = pc.search_to_column("Observation", "value-quantity=ge80|http://unitsofmeasure.org|mm[Hg]")
observations.filter(quantity_filter).select("id", "code.coding.code", "valueQuantity.value", "valueQuantity.unit").show()
```

</TabItem>
<TabItem value="r" label="R">

```r
library(sparklyr)
library(pathling)

pc <- pathling_connect()
data_source <- pc %>% pathling_read_ndjson("data/ndjson")
observations <- data_source %>% ds_read("Observation")

# Filter observations with value greater than or equal to 80 mmHg.
observations %>%
        pathling_filter(pc, "Observation", "value-quantity=ge80|http://unitsofmeasure.org|mm[Hg]", type = "search") %>%
        pathling_with_column(pc, "Observation", "code.coding.code.first()", column = "obs_code") %>%
        pathling_with_column(pc, "Observation", "value.ofType(Quantity).value", column = "obs_value") %>%
        pathling_with_column(pc, "Observation", "value.ofType(Quantity).unit", column = "obs_unit") %>%
        select(id, obs_code, obs_value, obs_unit) %>%
        show()

pc %>% pathling_disconnect()
```

</TabItem>
<TabItem value="scala" label="Scala">

```scala
import au.csiro.pathling.library.PathlingContext

val pc = PathlingContext.create()
val dataSource = pc.read.ndjson("data/ndjson")
val observations = dataSource.read("Observation")

// Filter observations with value greater than or equal to 80 mmHg.
val quantityFilter = pc.searchToColumn("Observation", "value-quantity=ge80|http://unitsofmeasure.org|mm[Hg]")
observations.filter(quantityFilter).select("id", "code.coding.code", "valueQuantity.value", "valueQuantity.unit").show()
```

</TabItem>
<TabItem value="java" label="Java">

```java
import au.csiro.pathling.library.PathlingContext;
import au.csiro.pathling.io.source.DataSource;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.Column;

class MyApp {

    public static void main(String[] args) {
        PathlingContext pc = PathlingContext.create();
        DataSource dataSource = pc.read().ndjson("data/ndjson");
        Dataset<Row> observations = dataSource.read("Observation");

        // Filter observations with value greater than or equal to 80 mmHg.
        Column quantityFilter = pc.searchToColumn("Observation", "value-quantity=ge80|http://unitsofmeasure.org|mm[Hg]");
        observations.filter(quantityFilter)
                .select("id", "code.coding.code", "valueQuantity.value", "valueQuantity.unit")
                .show();
    }
}
```

</TabItem>
</Tabs>

Results in:

| id                                   | code    | value | unit   |
| ------------------------------------ | ------- | ----- | ------ |
| 1a2b3c4d-5e6f-7g8h-9i0j-1k2l3m4n5o6p | 85354-9 | 120.0 | mm[Hg] |
| 2b3c4d5e-6f7g-8h9i-0j1k-2l3m4n5o6p7q | 8480-6  | 90.0  | mm[Hg] |

## Search parameter types

Different FHIR search parameter types support different matching behaviours.

Where a search parameter's expression is a choice element, such as `Observation.effective[x]` for the Observation `date` parameter, each type of the choice that the parameter type supports is searched, and a resource matches if any of them does. Types that the parameter type does not support are not searched. For example, `Observation?date=2020` matches an Observation whose `effective` is a `dateTime`, `instant` or `Period` in 2020, but not one whose `effective` is a `Timing`.

Some search parameters cover elements of more than one type. Elements of a type that the parameter type does not support are not matched. For example, `value-quantity` covers both `Observation.value as Quantity` and `Observation.value as SampledData`, and matches only the `Quantity` values. Likewise, `context-quantity` matches `Quantity` values but not `Range` values. A search on a parameter none of whose elements is of a supported type fails.

### Token parameters

Token parameters match coded values, identifiers and similar elements, such as
`gender`, `active`, `code` and `identifier`.

| Format         | Example                                  | Matches                     |
| -------------- | ---------------------------------------- | --------------------------- |
| `code`         | `code=444814009`                         | The code, in any system     |
| `system\|code` | `code=http://snomed.info/sct\|444814009` | The code in that system     |
| `\|code`       | `code=\|444814009`                       | The code with no system     |
| `system\|`     | `code=http://snomed.info/sct\|`          | Any code in that system     |

The forms that are accepted, and how values are compared, depend on the type of
the element being searched:

| Element type        | Accepted forms     | Comparison                              |
| ------------------- | ------------------ | --------------------------------------- |
| `Coding`            | All                | Case-sensitive                          |
| `CodeableConcept`   | All                | Case-sensitive, against any coding      |
| `Identifier`        | All                | Case-sensitive; the code is the `value` |
| `ContactPoint`      | `code`, `\|code`   | Case-sensitive, against the `value`     |
| `code`, `uri`, `id` | `code`, `\|code`   | Case-sensitive                          |
| `string`            | `code`, `\|code`   | Case-insensitive, whole value           |
| `boolean`           | `code`, `\|code`   | `true` or `false`                       |

A form that includes a system raises an error for the types that do not accept
it. For example, `gender=male` is valid but
`gender=http://hl7.org/fhir/administrative-gender|male` is not.

<!--suppress CheckEmptyScriptTag -->
<Tabs>
<TabItem value="python" label="Python">

```python
from pathling import PathlingContext

pc = PathlingContext.create()
data_source = pc.read.ndjson("data/ndjson")
conditions = data_source.read("Condition")

# Filter conditions by SNOMED CT code.
code_filter = pc.search_to_column("Condition", "code=http://snomed.info/sct|444814009")
conditions.filter(code_filter).select("id", "code.coding.code").show()
```

</TabItem>
<TabItem value="r" label="R">

```r
library(sparklyr)
library(pathling)

pc <- pathling_connect()
data_source <- pc %>% pathling_read_ndjson("data/ndjson")
conditions <- data_source %>% ds_read("Condition")

# Filter conditions by SNOMED CT code.
conditions %>%
        pathling_filter(pc, "Condition", "code=http://snomed.info/sct|444814009", type = "search") %>%
        pathling_with_column(pc, "Condition", "code.coding.code.first()", column = "condition_code") %>%
        select(id, condition_code) %>%
        show()

pc %>% pathling_disconnect()
```

</TabItem>
<TabItem value="scala" label="Scala">

```scala
import au.csiro.pathling.library.PathlingContext

val pc = PathlingContext.create()
val dataSource = pc.read.ndjson("data/ndjson")
val conditions = dataSource.read("Condition")

// Filter conditions by SNOMED CT code.
val codeFilter = pc.searchToColumn("Condition", "code=http://snomed.info/sct|444814009")
conditions.filter(codeFilter).select("id", "code.coding.code").show()
```

</TabItem>
<TabItem value="java" label="Java">

```java
import au.csiro.pathling.library.PathlingContext;
import au.csiro.pathling.io.source.DataSource;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.Column;

class MyApp {

    public static void main(String[] args) {
        PathlingContext pc = PathlingContext.create();
        DataSource dataSource = pc.read().ndjson("data/ndjson");
        Dataset<Row> conditions = dataSource.read("Condition");

        // Filter conditions by SNOMED CT code.
        Column codeFilter = pc.searchToColumn("Condition", "code=http://snomed.info/sct|444814009");
        conditions.filter(codeFilter)
                .select("id", "code.coding.code")
                .show();
    }
}
```

</TabItem>
</Tabs>

### Quantity parameters

Quantity parameters match numeric values with units. The syntax is `[prefix]value|system|code` where the system and code identify the unit.

| Format                | Example                              | Matches                                                      |
| --------------------- | ------------------------------------ | ------------------------------------------------------------ |
| `value`               | `5.4`                                | The value, in any unit                                       |
| `value\|system\|code` | `5.4\|http://unitsofmeasure.org\|mg` | The value in that unit                                       |
| `value\|\|code`       | `5.4\|\|mg`                          | The value, where the code or the unit is `mg`, in any system |

A system without a code, such as `5.4|http://unitsofmeasure.org|`, is not supported.

<!--suppress CheckEmptyScriptTag -->
<Tabs>
<TabItem value="python" label="Python">

```python
from pathling import PathlingContext

pc = PathlingContext.create()
data_source = pc.read.ndjson("data/ndjson")
observations = data_source.read("Observation")

# Filter observations by quantity with specific unit.
quantity_filter = pc.search_to_column("Observation", "value-quantity=5.4|http://unitsofmeasure.org|mmol/L")
observations.filter(quantity_filter).select("id", "valueQuantity.value", "valueQuantity.unit").show()
```

</TabItem>
<TabItem value="r" label="R">

```r
library(sparklyr)
library(pathling)

pc <- pathling_connect()
data_source <- pc %>% pathling_read_ndjson("data/ndjson")
observations <- data_source %>% ds_read("Observation")

# Filter observations by quantity with specific unit.
observations %>%
        pathling_filter(pc, "Observation", "value-quantity=5.4|http://unitsofmeasure.org|mmol/L", type = "search") %>%
        pathling_with_column(pc, "Observation", "value.ofType(Quantity).value", column = "obs_value") %>%
        pathling_with_column(pc, "Observation", "value.ofType(Quantity).unit", column = "obs_unit") %>%
        select(id, obs_value, obs_unit) %>%
        show()

pc %>% pathling_disconnect()
```

</TabItem>
<TabItem value="scala" label="Scala">

```scala
import au.csiro.pathling.library.PathlingContext

val pc = PathlingContext.create()
val dataSource = pc.read.ndjson("data/ndjson")
val observations = dataSource.read("Observation")

// Filter observations by quantity with specific unit.
val quantityFilter = pc.searchToColumn("Observation", "value-quantity=5.4|http://unitsofmeasure.org|mmol/L")
observations.filter(quantityFilter).select("id", "valueQuantity.value", "valueQuantity.unit").show()
```

</TabItem>
<TabItem value="java" label="Java">

```java
import au.csiro.pathling.library.PathlingContext;
import au.csiro.pathling.io.source.DataSource;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.Column;

class MyApp {

    public static void main(String[] args) {
        PathlingContext pc = PathlingContext.create();
        DataSource dataSource = pc.read().ndjson("data/ndjson");
        Dataset<Row> observations = dataSource.read("Observation");

        // Filter observations by quantity with specific unit.
        Column quantityFilter = pc.searchToColumn("Observation", "value-quantity=5.4|http://unitsofmeasure.org|mmol/L");
        observations.filter(quantityFilter)
                .select("id", "valueQuantity.value", "valueQuantity.unit")
                .show();
    }
}
```

</TabItem>
</Tabs>

Results in:

| id                                   | value | unit   |
| ------------------------------------ | ----- | ------ |
| 3c4d5e6f-7g8h-9i0j-1k2l-3m4n5o6p7q8r | 5.4   | mmol/L |

Without a prefix, or with `eq` or `ne`, a quantity search matches the implicit range of the search value, which is set by its significant figures. `5.4` is the range from 5.35 up to but not including 5.45, and `5.40` is the range from 5.395 up to but not including 5.405. Where the system is UCUM, the range is converted to the canonical unit, so `5.4|http://unitsofmeasure.org|mg` also matches a value of `0.00541 g`. The prefixes `gt`, `ge`, `lt` and `le` compare with the search value itself.

### String parameters

String parameters perform case-insensitive prefix matching by default. The search value matches if the target string starts with it, so `family=smith` matches `Smithson` but not `Goldsmith`.

A string search on an element of type `HumanName` or `Address` matches if any of its parts does. For a `HumanName`, these are `family`, `given`, `text`, `prefix` and `suffix`. For an `Address`, they are `text`, `line`, `city`, `district`, `state`, `postalCode` and `country`.

<!--suppress CheckEmptyScriptTag -->
<Tabs>
<TabItem value="python" label="Python">

```python
from pathling import PathlingContext

pc = PathlingContext.create()
data_source = pc.read.ndjson("data/ndjson")
patients = data_source.read("Patient")

# Filter patients by family name starting with "smith".
name_filter = pc.search_to_column("Patient", "family=smith")
patients.filter(name_filter).select("id", "name.family").show()
```

</TabItem>
<TabItem value="r" label="R">

```r
library(sparklyr)
library(pathling)

pc <- pathling_connect()
data_source <- pc %>% pathling_read_ndjson("data/ndjson")
patients <- data_source %>% ds_read("Patient")

# Filter patients by family name starting with "smith".
patients %>%
        pathling_filter(pc, "Patient", "family=smith", type = "search") %>%
        pathling_with_column(pc, "Patient", "name.family.join(', ')", column = "family") %>%
        select(id, family) %>%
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

// Filter patients by family name starting with "smith".
val nameFilter = pc.searchToColumn("Patient", "family=smith")
patients.filter(nameFilter).select("id", "name.family").show()
```

</TabItem>
<TabItem value="java" label="Java">

```java
import au.csiro.pathling.library.PathlingContext;
import au.csiro.pathling.io.source.DataSource;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.Column;

class MyApp {

    public static void main(String[] args) {
        PathlingContext pc = PathlingContext.create();
        DataSource dataSource = pc.read().ndjson("data/ndjson");
        Dataset<Row> patients = dataSource.read("Patient");

        // Filter patients by family name starting with "smith".
        Column nameFilter = pc.searchToColumn("Patient", "family=smith");
        patients.filter(nameFilter)
                .select("id", "name.family")
                .show();
    }
}
```

</TabItem>
</Tabs>

Results in:

| id                                   | family   |
| ------------------------------------ | -------- |
| 93ee0b14-4f22-4c1a-93e2-b4e5c0d7f0d6 | Smith    |
| 4d5e6f7g-8h9i-0j1k-2l3m-4n5o6p7q8r9s | Smithson |

### Reference parameters

Reference parameters filter resources based on references to other resources. The value can be a resource ID or a full reference.

<!--suppress CheckEmptyScriptTag -->
<Tabs>
<TabItem value="python" label="Python">

```python
from pathling import PathlingContext

pc = PathlingContext.create()
data_source = pc.read.ndjson("data/ndjson")
observations = data_source.read("Observation")

# Filter observations by patient reference.
ref_filter = pc.search_to_column("Observation", "subject=Patient/8ee183e2-b3c0-4151-be94-b945d6aa8c6d")
observations.filter(ref_filter).select("id", "subject.reference").show()
```

</TabItem>
<TabItem value="r" label="R">

```r
library(sparklyr)
library(pathling)

pc <- pathling_connect()
data_source <- pc %>% pathling_read_ndjson("data/ndjson")
observations <- data_source %>% ds_read("Observation")

# Filter observations by patient reference.
observations %>%
        pathling_filter(pc, "Observation", "subject=Patient/8ee183e2-b3c0-4151-be94-b945d6aa8c6d", type = "search") %>%
        pathling_with_column(pc, "Observation", "subject.reference", column = "reference") %>%
        select(id, reference) %>%
        show()

pc %>% pathling_disconnect()
```

</TabItem>
<TabItem value="scala" label="Scala">

```scala
import au.csiro.pathling.library.PathlingContext

val pc = PathlingContext.create()
val dataSource = pc.read.ndjson("data/ndjson")
val observations = dataSource.read("Observation")

// Filter observations by patient reference.
val refFilter = pc.searchToColumn("Observation", "subject=Patient/8ee183e2-b3c0-4151-be94-b945d6aa8c6d")
observations.filter(refFilter).select("id", "subject.reference").show()
```

</TabItem>
<TabItem value="java" label="Java">

```java
import au.csiro.pathling.library.PathlingContext;
import au.csiro.pathling.io.source.DataSource;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.Column;

class MyApp {

    public static void main(String[] args) {
        PathlingContext pc = PathlingContext.create();
        DataSource dataSource = pc.read().ndjson("data/ndjson");
        Dataset<Row> observations = dataSource.read("Observation");

        // Filter observations by patient reference.
        Column refFilter = pc.searchToColumn("Observation", "subject=Patient/8ee183e2-b3c0-4151-be94-b945d6aa8c6d");
        observations.filter(refFilter)
                .select("id", "subject.reference")
                .show();
    }
}
```

</TabItem>
</Tabs>

Results in:

| id                                   | reference                                    |
| ------------------------------------ | -------------------------------------------- |
| 5e6f7g8h-9i0j-1k2l-3m4n-5o6p7q8r9s0t | Patient/8ee183e2-b3c0-4151-be94-b945d6aa8c6d |

### Number parameters

Number parameters match numeric values without units. Prefixes can be used for range comparisons.

For a decimal element, `eq` (the default) and `ne` match the implicit range set
by the significant figures of the search value, as for quantities:
`probability=0.5` is the range from 0.45 up to but not including 0.55. An integer
element is compared exactly. The prefixes `gt`, `ge`, `lt` and `le` compare with
the search value itself.

<!--suppress CheckEmptyScriptTag -->
<Tabs>
<TabItem value="python" label="Python">

```python
from pathling import PathlingContext

pc = PathlingContext.create()
data_source = pc.read.ndjson("data/ndjson")
risk_assessments = data_source.read("RiskAssessment")

# Filter risk assessments by probability.
number_filter = pc.search_to_column("RiskAssessment", "probability=gt0.5")
risk_assessments.filter(number_filter).select("id", "prediction.probabilityDecimal").show()
```

</TabItem>
<TabItem value="r" label="R">

```r
library(sparklyr)
library(pathling)

pc <- pathling_connect()
data_source <- pc %>% pathling_read_ndjson("data/ndjson")
risk_assessments <- data_source %>% ds_read("RiskAssessment")

# Filter risk assessments by probability.
risk_assessments %>%
        pathling_filter(pc, "RiskAssessment", "probability=gt0.5", type = "search") %>%
        pathling_with_column(pc, "RiskAssessment", "prediction.probability.ofType(decimal).first()", column = "probability_decimal") %>%
        select(id, probability_decimal) %>%
        show()

pc %>% pathling_disconnect()
```

</TabItem>
<TabItem value="scala" label="Scala">

```scala
import au.csiro.pathling.library.PathlingContext

val pc = PathlingContext.create()
val dataSource = pc.read.ndjson("data/ndjson")
val riskAssessments = dataSource.read("RiskAssessment")

// Filter risk assessments by probability.
val numberFilter = pc.searchToColumn("RiskAssessment", "probability=gt0.5")
riskAssessments.filter(numberFilter).select("id", "prediction.probabilityDecimal").show()
```

</TabItem>
<TabItem value="java" label="Java">

```java
import au.csiro.pathling.library.PathlingContext;
import au.csiro.pathling.io.source.DataSource;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.Column;

class MyApp {

    public static void main(String[] args) {
        PathlingContext pc = PathlingContext.create();
        DataSource dataSource = pc.read().ndjson("data/ndjson");
        Dataset<Row> riskAssessments = dataSource.read("RiskAssessment");

        // Filter risk assessments by probability.
        Column numberFilter = pc.searchToColumn("RiskAssessment", "probability=gt0.5");
        riskAssessments.filter(numberFilter)
                .select("id", "prediction.probabilityDecimal")
                .show();
    }
}
```

</TabItem>
</Tabs>

Results in:

| id                                   | probabilityDecimal |
| ------------------------------------ | ------------------ |
| 6f7g8h9i-0j1k-2l3m-4n5o-6p7q8r9s0t1u | 0.75               |

### URI parameters

URI parameters compare the whole URI string, case-sensitively. An example is the
`url` parameter of ValueSet and other canonical resources. The `identifier`
parameter is a [token parameter](#token-parameters), not a URI parameter.

<!--suppress CheckEmptyScriptTag -->
<Tabs>
<TabItem value="python" label="Python">

```python
from pathling import PathlingContext

pc = PathlingContext.create()
data_source = pc.read.ndjson("data/ndjson")
value_sets = data_source.read("ValueSet")

# Filter value sets by canonical URL.
uri_filter = pc.search_to_column("ValueSet", "url=http://hl7.org/fhir/ValueSet/administrative-gender")
value_sets.filter(uri_filter).select("id", "url").show()
```

</TabItem>
<TabItem value="r" label="R">

```r
library(sparklyr)
library(pathling)

pc <- pathling_connect()
data_source <- pc %>% pathling_read_ndjson("data/ndjson")
value_sets <- data_source %>% ds_read("ValueSet")

# Filter value sets by canonical URL.
value_sets %>%
        pathling_filter(pc, "ValueSet", "url=http://hl7.org/fhir/ValueSet/administrative-gender", type = "search") %>%
        select(id, url) %>%
        show()

pc %>% pathling_disconnect()
```

</TabItem>
<TabItem value="scala" label="Scala">

```scala
import au.csiro.pathling.library.PathlingContext

val pc = PathlingContext.create()
val dataSource = pc.read.ndjson("data/ndjson")
val valueSets = dataSource.read("ValueSet")

// Filter value sets by canonical URL.
val uriFilter = pc.searchToColumn("ValueSet", "url=http://hl7.org/fhir/ValueSet/administrative-gender")
valueSets.filter(uriFilter).select("id", "url").show()
```

</TabItem>
<TabItem value="java" label="Java">

```java
import au.csiro.pathling.library.PathlingContext;
import au.csiro.pathling.io.source.DataSource;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.Column;

class MyApp {

    public static void main(String[] args) {
        PathlingContext pc = PathlingContext.create();
        DataSource dataSource = pc.read().ndjson("data/ndjson");
        Dataset<Row> valueSets = dataSource.read("ValueSet");

        // Filter value sets by canonical URL.
        Column uriFilter = pc.searchToColumn("ValueSet", "url=http://hl7.org/fhir/ValueSet/administrative-gender");
        valueSets.filter(uriFilter)
                .select("id", "url")
                .show();
    }
}
```

</TabItem>
</Tabs>

Results in:

| id                    | url                                                |
| --------------------- | -------------------------------------------------- |
| administrative-gender | http://hl7.org/fhir/ValueSet/administrative-gender |

## Search modifiers

Modifiers alter the behaviour of search parameters. They are appended to the parameter name using a colon.

| Modifier          | Parameter types       | Behaviour                                |
| ----------------- | --------------------- | ---------------------------------------- |
| `:not`            | Token, reference, URI | Negates the condition                    |
| `:exact`          | String                | Case-sensitive match of the whole string |
| `:below`          | URI                   | The stored URI starts with the value     |
| `:above`          | URI                   | The value starts with the stored URI     |
| `:[ResourceType]` | Reference             | Restricts a bare ID to a resource type   |

Date, number and quantity parameters accept no modifiers. A modifier that the
parameter type does not support, such as `:missing`, `:contains` or `:text`,
raises an `InvalidModifierException`.

For example, `url:below=http://hl7.org/fhir/ValueSet/` matches any value set
whose URL starts with that string, and
`subject:Patient=8ee183e2-b3c0-4151-be94-b945d6aa8c6d` matches a reference to
the Patient with that ID, but not to a resource of another type with the same
ID.

### :not modifier

The `:not` modifier negates the search condition, matching resources where the parameter does NOT have the specified value. This includes resources that have no value for the parameter. With several comma-separated values, a matching resource has none of them.

<!--suppress CheckEmptyScriptTag -->
<Tabs>
<TabItem value="python" label="Python">

```python
from pathling import PathlingContext

pc = PathlingContext.create()
data_source = pc.read.ndjson("data/ndjson")
patients = data_source.read("Patient")

# Filter patients where gender is NOT male.
not_filter = pc.search_to_column("Patient", "gender:not=male")
patients.filter(not_filter).select("id", "gender").show()
```

</TabItem>
<TabItem value="r" label="R">

```r
library(sparklyr)
library(pathling)

pc <- pathling_connect()
data_source <- pc %>% pathling_read_ndjson("data/ndjson")
patients <- data_source %>% ds_read("Patient")

# Filter patients where gender is NOT male.
patients %>%
        pathling_filter(pc, "Patient", "gender:not=male", type = "search") %>%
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

// Filter patients where gender is NOT male.
val notFilter = pc.searchToColumn("Patient", "gender:not=male")
patients.filter(notFilter).select("id", "gender").show()
```

</TabItem>
<TabItem value="java" label="Java">

```java
import au.csiro.pathling.library.PathlingContext;
import au.csiro.pathling.io.source.DataSource;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.Column;

class MyApp {

    public static void main(String[] args) {
        PathlingContext pc = PathlingContext.create();
        DataSource dataSource = pc.read().ndjson("data/ndjson");
        Dataset<Row> patients = dataSource.read("Patient");

        // Filter patients where gender is NOT male.
        Column notFilter = pc.searchToColumn("Patient", "gender:not=male");
        patients.filter(notFilter)
                .select("id", "gender")
                .show();
    }
}
```

</TabItem>
</Tabs>

Results in:

| id                                   | gender  |
| ------------------------------------ | ------- |
| 7b4d8c2f-9a3e-4d5b-8c1f-2e3d4c5b6a7d | female  |
| 9c0d1e2f-3a4b-5c6d-7e8f-9g0h1i2j3k4l | unknown |

### :exact modifier

The `:exact` modifier changes string matching from case-insensitive prefix matching to case-sensitive exact matching.

<!--suppress CheckEmptyScriptTag -->
<Tabs>
<TabItem value="python" label="Python">

```python
from pathling import PathlingContext

pc = PathlingContext.create()
data_source = pc.read.ndjson("data/ndjson")
patients = data_source.read("Patient")

# Filter patients with exact family name "Smith".
exact_filter = pc.search_to_column("Patient", "family:exact=Smith")
patients.filter(exact_filter).select("id", "name.family").show()
```

</TabItem>
<TabItem value="r" label="R">

```r
library(sparklyr)
library(pathling)

pc <- pathling_connect()
data_source <- pc %>% pathling_read_ndjson("data/ndjson")
patients <- data_source %>% ds_read("Patient")

# Filter patients with exact family name "Smith".
patients %>%
        pathling_filter(pc, "Patient", "family:exact=Smith", type = "search") %>%
        pathling_with_column(pc, "Patient", "name.family.join(', ')", column = "family") %>%
        select(id, family) %>%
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

// Filter patients with exact family name "Smith".
val exactFilter = pc.searchToColumn("Patient", "family:exact=Smith")
patients.filter(exactFilter).select("id", "name.family").show()
```

</TabItem>
<TabItem value="java" label="Java">

```java
import au.csiro.pathling.library.PathlingContext;
import au.csiro.pathling.io.source.DataSource;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.Column;

class MyApp {

    public static void main(String[] args) {
        PathlingContext pc = PathlingContext.create();
        DataSource dataSource = pc.read().ndjson("data/ndjson");
        Dataset<Row> patients = dataSource.read("Patient");

        // Filter patients with exact family name "Smith".
        Column exactFilter = pc.searchToColumn("Patient", "family:exact=Smith");
        patients.filter(exactFilter)
                .select("id", "name.family")
                .show();
    }
}
```

</TabItem>
</Tabs>

Results in:

| id                                   | family |
| ------------------------------------ | ------ |
| 93ee0b14-4f22-4c1a-93e2-b4e5c0d7f0d6 | Smith  |

Note that "smith" (lowercase) and "Goldsmith" would not match with the `:exact` modifier.

## Unsupported parameters

The following raise an error:

- Parameters defined for all resource types, such as `_id`, `_lastUpdated`,
  `_tag`, `_profile`, `_security` and `_source`, along with chained parameters,
  `_has`, `_include` and any other name that is not a search parameter of the
  resource type (`UnknownSearchParameterException`).
- Composite parameters, such as `code-value-quantity` on Observation, and special
  parameters, such as `near` on Location (`InvalidSearchParameterException`).

## FHIRPath expressions

For more complex filtering requirements beyond what search parameters support, you can use FHIRPath expressions directly.

### Using fhirpath_to_column

The `fhirpath_to_column` method provides direct access to the FHIRPath engine, allowing you to evaluate arbitrary FHIRPath expressions against resources.

<!--suppress CheckEmptyScriptTag -->
<Tabs>
<TabItem value="python" label="Python">

```python
from pathling import PathlingContext

pc = PathlingContext.create()
data_source = pc.read.ndjson("data/ndjson")
patients = data_source.read("Patient")

# Filter patients using FHIRPath expression.
fhirpath_filter = pc.fhirpath_to_column("Patient", "name.family.where(contains('Smith')).exists()")
patients.filter(fhirpath_filter).select("id", "name.family").show()
```

</TabItem>
<TabItem value="r" label="R">

```r
library(sparklyr)
library(pathling)

pc <- pathling_connect()
data_source <- pc %>% pathling_read_ndjson("data/ndjson")
patients <- data_source %>% ds_read("Patient")

# Filter patients using FHIRPath expression.
patients %>%
        pathling_filter(pc, "Patient", "name.family.where(contains('Smith')).exists()") %>%
        pathling_with_column(pc, "Patient", "name.family.join(', ')", column = "family") %>%
        select(id, family) %>%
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

// Filter patients using FHIRPath expression.
val fhirpathFilter = pc.fhirPathToColumn("Patient", "name.family.where(contains('Smith')).exists()")
patients.filter(fhirpathFilter).select("id", "name.family").show()
```

</TabItem>
<TabItem value="java" label="Java">

```java
import au.csiro.pathling.library.PathlingContext;
import au.csiro.pathling.io.source.DataSource;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.Column;

class MyApp {

    public static void main(String[] args) {
        PathlingContext pc = PathlingContext.create();
        DataSource dataSource = pc.read().ndjson("data/ndjson");
        Dataset<Row> patients = dataSource.read("Patient");

        // Filter patients using FHIRPath expression.
        Column fhirpathFilter = pc.fhirPathToColumn("Patient", "name.family.where(contains('Smith')).exists()");
        patients.filter(fhirpathFilter)
                .select("id", "name.family")
                .show();
    }
}
```

</TabItem>
</Tabs>

Results in:

| id                                   | family    |
| ------------------------------------ | --------- |
| 93ee0b14-4f22-4c1a-93e2-b4e5c0d7f0d6 | Smith     |
| 4d5e6f7g-8h9i-0j1k-2l3m-4n5o6p7q8r9s | Smithson  |

The expression matches family names that contain "Smith" anywhere, which a
string search parameter cannot express. The `contains()` function is
case-sensitive, so it does not match "Goldsmith".

## Combining filters

Multiple search column expressions can be combined using boolean operators to create complex filter conditions.

<!--suppress CheckEmptyScriptTag -->
<Tabs>
<TabItem value="python" label="Python">

```python
from pathling import PathlingContext

pc = PathlingContext.create()
data_source = pc.read.ndjson("data/ndjson")
patients = data_source.read("Patient")

# Create separate filters.
male_filter = pc.search_to_column("Patient", "gender=male")
female_filter = pc.search_to_column("Patient", "gender=female")

# Combine with OR logic using | operator.
gender_filter = male_filter | female_filter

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

# Chain multiple filter operations.
patients %>%
        pathling_filter(pc, "Patient", "gender=male", type = "search") %>%
        pathling_filter(pc, "Patient", "birthdate=ge1990-01-01", type = "search") %>%
        select(id, gender, birthDate) %>%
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

// Create separate filters.
val maleFilter = pc.searchToColumn("Patient", "gender=male")
val femaleFilter = pc.searchToColumn("Patient", "gender=female")

// Combine with OR logic using || operator.
val genderFilter = maleFilter || femaleFilter

patients.filter(genderFilter).select("id", "gender").show()
```

</TabItem>
<TabItem value="java" label="Java">

```java
import au.csiro.pathling.library.PathlingContext;
import au.csiro.pathling.io.source.DataSource;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.Column;

class MyApp {

    public static void main(String[] args) {
        PathlingContext pc = PathlingContext.create();
        DataSource dataSource = pc.read().ndjson("data/ndjson");
        Dataset<Row> patients = dataSource.read("Patient");

        // Create separate filters.
        Column maleFilter = pc.searchToColumn("Patient", "gender=male");
        Column femaleFilter = pc.searchToColumn("Patient", "gender=female");

        // Combine with OR logic using or() method.
        Column genderFilter = maleFilter.or(femaleFilter);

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
| 7b4d8c2f-9a3e-4d5b-8c1f-2e3d4c5b6a7d | female |

## Empty query

An empty search expression matches all resources, which is useful for dynamic filtering scenarios where the filter may be conditionally applied.

<!--suppress CheckEmptyScriptTag -->
<Tabs>
<TabItem value="python" label="Python">

```python
from pathling import PathlingContext

pc = PathlingContext.create()
data_source = pc.read.ndjson("data/ndjson")
patients = data_source.read("Patient")

# Empty search expression matches all resources.
all_filter = pc.search_to_column("Patient", "")
patients.filter(all_filter).select("id", "gender").show()
```

</TabItem>
<TabItem value="r" label="R">

```r
library(sparklyr)
library(pathling)

pc <- pathling_connect()
data_source <- pc %>% pathling_read_ndjson("data/ndjson")
patients <- data_source %>% ds_read("Patient")

# Empty search expression matches all resources.
patients %>%
        pathling_filter(pc, "Patient", "", type = "search") %>%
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

// Empty search expression matches all resources.
val allFilter = pc.searchToColumn("Patient", "")
patients.filter(allFilter).select("id", "gender").show()
```

</TabItem>
<TabItem value="java" label="Java">

```java
import au.csiro.pathling.library.PathlingContext;
import au.csiro.pathling.io.source.DataSource;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.Column;

class MyApp {

    public static void main(String[] args) {
        PathlingContext pc = PathlingContext.create();
        DataSource dataSource = pc.read().ndjson("data/ndjson");
        Dataset<Row> patients = dataSource.read("Patient");

        // Empty search expression matches all resources.
        Column allFilter = pc.searchToColumn("Patient", "");
        patients.filter(allFilter)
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
| 7b4d8c2f-9a3e-4d5b-8c1f-2e3d4c5b6a7d | female |
| 93ee0b14-4f22-4c1a-93e2-b4e5c0d7f0d6 | male   |
