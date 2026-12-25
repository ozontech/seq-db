---
id: aggregations
---

# Aggregations

seq-db support various types of aggregations: functional aggregations, histograms and timeseries. Each of the types
relies on the usage of the inverted-index, therefore to calculate aggregations for the fields, the field must be
indexed.

## Function aggregations

Aggregations allow the computation of statistical values over document fields that match the query. E.g. calculating
number of logs written by each service in the given interval, or all unique values of the field.

seq-db supports various aggregation functions:

- `AGG_FUNC_SUM` — sum of field values
- `AGG_FUNC_AVG` — average value of the field
- `AGG_FUNC_MIN` — minimum value of the field
- `AGG_FUNC_MAX` — maximum value of the field
- `AGG_FUNC_QUANTILE` — quantile value for the field
- `AGG_FUNC_UNIQUE` — computation of unique field values (not supported in timeseries)
- `AGG_FUNC_UNIQUE_COUNT` — number of unique values of the field in each group
- `AGG_FUNC_COUNT` — number of documents for each unique value of the field

For the API of the functions, please refer to [public API](10-public-api.md#aggregation-examples)

To better understand how aggregations work, let's illustrate examples with identical SQL queries.

### Sum, average, minimum, maximum, quantile

Calculation of the aforementioned aggregations requires:

- `AGG_FUNC` which is one of `AGG_FUNC_SUM`, `AGG_FUNC_AVG`, `AGG_FUNC_MIN`, `AGG_FUNC_MAX`, `AGG_FUNC_QUANTILE`,
- `aggregate_by_field` - the field on which aggregation will be applied
- `group_by_field` - the field by which values will be grouped (used in not all aggregations)
- `filtering_query`- query to filter only relevant logs for the aggregation
- `quantile` - only for the `AGG_FUNC_QUANTILE`

In general, this translates to the following SQL query:

```sql
SELECT <group_by_field>, AGG_FUNC(<aggregate_by_field>)
FROM db
WHERE <filtering_query>
GROUP BY <group_by_field>
```

Translating to our API:

```sh
grpcurl -plaintext -d '
{
  "query": {
    "from": "2000-01-01T00:00:00Z",
    "to": "2077-01-01T00:00:00Z",
    "query": "<filtering_query>"
  },
  "aggs": [
    {
      "field": "<aggregate_by_field>",
      "func": "AGG_FUNC",
      "group_by": "<group_by_field>"
    }
  ]
}' localhost:9004 seqproxyapi.v1.SeqProxyApi/GetAggregation
```

### Multiple fields in one aggregation

A single aggregation query can calculate several functions for the same groups:

```sql
SELECT service,
       MIN(latency),
       MAX(latency),
       SUM(request_size),
       COUNT(*)
FROM db
WHERE <filtering_query>
GROUP BY service
ORDER BY SUM(request_size) DESC
LIMIT 10
```

Use the repeated `fields` field instead of the deprecated top-level `field`, `func`, and `quantiles` fields:

- all entries share the aggregation's `group_by` or `group_by_fields` and `interval`.
- `group_by` or `group_by_fields` is required.
- the same source field may appear multiple times with different functions.
- `AGG_FUNC_COUNT` is represented by an entry without `field`.
- `AGG_FUNC_UNIQUE` is not supported in `fields`.
- each `AGG_FUNC_QUANTILE` entry has its own `quantiles`.
- response values are aligned with the request `fields` order.
- for non-timeseries buckets, each returned value has its own `not_exists` counter for documents in the group without that source field.
- the aggregation-level `not_exists` counter counts matching documents without all group fields.

For top-k results, `order_by` selects the zero-based `fields` index used for ranking. The default value is `0`.

For a complete request and response example, see [public API](10-public-api.md#multiple-aggregation-fields).

### Grouping by several fields

Aggregations can group by 2–5 fields. Use `group_by_fields` for this form:

```sql
SELECT COUNT(*)
FROM db
WHERE <filtering_query>
GROUP BY service, pod
```

Rules:

- `group_by_fields` and `group_by` must not be set together.
- every group field must be non-empty.
- response buckets contain `keys`, aligned with the request `group_by_fields` order.
- the legacy `key` field contains the first group value.
- a missing group value is represented as `"_not_exists"` in that key position.
- documents without all group fields are counted in aggregation-level `not_exists` and do not create a bucket.
- `StreamSearch` does not support grouping by several fields.

For a request and response example, see [public API](10-public-api.md#grouping-by-multiple-fields).

### Limiting and ordering aggregation results

Functional aggregations support top-k results with the `limit` and `order` fields:

- `limit` is the maximum number of buckets to return. The default value `0` means unlimited.
- `order` is the aggregation-value order used for top-k: `ORDER_DESC` by default or `ORDER_ASC`.
- `order` is used when `limit` is positive; unlimited aggregations retain their function-specific ordering.
- Equal aggregation values are ordered by group key in ascending order.
- For timeseries aggregations, the limit is applied independently to every time interval. It is not applied globally to all `(time, group)` buckets.
- For quantile aggregations, the first requested quantile is used as the ranking value.
- For `AGG_FUNC_UNIQUE`, the aggregation value is not defined. All buckets have equal ranking, so a positive limit selects buckets by group-key tie-breaking.
- NaN values, including groups without values for the aggregated field, rank below numeric values. They can be returned only when the limit exceeds the number of numeric buckets.
- The limit applies to the final result. seq-db still calculates the full aggregation on stores, and existing aggregation resource limits remain in effect.

The equivalent SQL query is:

```sql
SELECT service, AVG(response_time)
FROM db
WHERE response_time:*
GROUP BY service
ORDER BY AVG(response_time) DESC
LIMIT 10
```

Using the API:

```sh
grpcurl -plaintext -d '
{
  "query": {
    "from": "2000-01-01T00:00:00Z",
    "to": "2077-01-01T00:00:00Z",
    "query": "response_time:*"
  },
  "aggs": [
    {
      "field": "response_time",
      "func": "AGG_FUNC_AVG",
      "group_by": "service",
      "limit": 10,
      "order": "ORDER_DESC"
    }
  ]
}' localhost:9004 seqproxyapi.v1.SeqProxyApi/GetAggregation
```

The same fields are supported by `GetAggregation`, `ComplexSearch`, and async searches.

Considering real-world example, we may want to calculate average response time for services having `response_time`
field, then we will write the following query:

```sql
SELECT service, AVG(response_time)
FROM db
WHERE response_time:* -- meaning that `response_time` field exists in logs
GROUP BY service
```

Using our API:

```sh
grpcurl -plaintext -d '
{
  "query": {
    "from": "2000-01-01T00:00:00Z",
    "to": "2077-01-01T00:00:00Z",
    "query": "response_time:*"
  },
  "aggs": [
    {
      "field": "response_time",
      "func": "AGG_FUNC_AVG",
      "group_by": "service"
    }
  ]
}' localhost:9004 seqproxyapi.v1.SeqProxyApi/GetAggregation
```

### Count, unique

Count and unique aggregations are very similar to the above examples, except for those aggregation there is no need to
have an additional `group_by_field`, since we are already grouping by `aggregate_by_field`.

SQL query for the `AGG_FUNC_COUNT` aggregation:

```sql
SELECT <aggregate_by_field>, COUNT (*)
FROM db
WHERE <filtering_query>
GROUP BY <aggregate_by_field>
```

Translating to our API:

```sh
grpcurl -plaintext -d '
{
  "query": {
    "from": "2000-01-01T00:00:00Z",
    "to": "2077-01-01T00:00:00Z",
    "query": "<filtering_query>"
  },
  "aggs": [
    {
      "field": "<aggregate_by_field>",
      "func": "AGG_FUNC_COUNT",
    }
  ]
}' localhost:9004 seqproxyapi.v1.SeqProxyApi/GetAggregation
```

Considering real-world example, we may want to calculate number of logs for each logging level (`debug`, `info`, etc.)
for
the particular service, e.g. `seq-db`, then we can write the following query:

```sql
SELECT level, COUNT(*)
FROM db
WHERE service:seq-db
GROUP BY level
```

Using our API:

```sh
grpcurl -plaintext -d '
{
  "query": {
    "from": "2000-01-01T00:00:00Z",
    "to": "2077-01-01T00:00:00Z",
    "query": "service:seq-db"
  },
  "aggs": [
    {
      "field": "level",
      "func": "AGG_FUNC_COUNT",
    }
  ]
}' localhost:9004 seqproxyapi.v1.SeqProxyApi/GetAggregation
```

## Histograms

Histograms allow users to visually interpret the distribution of logs satisfying given query. E.g. number of logs of the
particular service for the given interval of time.

Histograms can be queried separately, using [GetHistogram](10-public-api.md#gethistogram) or with documents and
functional aggregations using [ComplexSearch](10-public-api.md#complexsearch).

For the more detailed API and examples, please refer to [public API](10-public-api.md#gethistogram)

## Timeseries

Timeseries allow to calculate aggregations for intervals and visualize them. They are something in between histograms
and functional aggregations: they allow to simultaneously calculate multiple histograms for the given aggregate
functions.

Consider the previous example of histograms, where we visualized number of logs over time only for one service at a
time. Using the power of timeseries, we can calculate number of logs for each service simultaneously, using the
`AGG_FUNC_COUNT` over `service` field.

Another example of using timeseries is visualizing number of logs for each log-level over time. It may be exceptionally
useful, when there is a need to debug real-time problems. We can simply visualize number of logs for each level and find
unusual spikes and logs associated with them.

Because timeseries are basically aggregations, they have the same API as aggregations, except a new `interval` field is
present to calculate number of buckets to calculate aggregation on. For the details, please refer
to [public API](10-public-api.md#aggregation-examples)
