//go:build !oteldb_metric_series_ids_64

package signal

// MetricSeriesIDBits is the build-selected series ID width for durable metric catalogs.
const MetricSeriesIDBits = 128
