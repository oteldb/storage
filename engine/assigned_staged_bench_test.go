//go:build oteldb_metric_series_ids_64

package engine

import "testing"

func BenchmarkAssignedStagedIdentityMatch(b *testing.B) {
	fixture := makeAssignedBenchSeries(b, false)
	e := New(Config{})
	const series = 4096
	for i := range series {
		item := &fixture[i]
		e.walB.start(item.id, walSeriesAcc{register: true, series: item.series})
	}

	b.ReportAllocs()
	at := 0
	for b.Loop() {
		item := &fixture[at]
		if _, equal, present := e.matchAssignedIdentity(item.id, item.raw); !equal || !present {
			b.Fatal("staged descriptor did not match")
		}
		at = (at + assignedBenchStride) % series
	}
}
