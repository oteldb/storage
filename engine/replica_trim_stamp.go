package engine

import (
	"slices"

	"github.com/oteldb/storage/backend"
)

const maxReplicaTrimStampParts = 256

// replicaTrimStamp describes the survivors of a complete exact trim. The catalog
// gate orders passes, so a dirty bit detects writes while a pass admits writers.
type replicaTrimStamp struct {
	parts   []*part
	version backend.Version
	term    uint64
	dirty   bool
}

func (s *replicaTrimStamp) clear() {
	clear(s.parts)
	s.parts = s.parts[:0]
}

func (s *replicaTrimStamp) matches(version backend.Version, term uint64, parts []*part) bool {
	return !s.dirty && len(s.parts) != 0 && s.version == version && s.term == term && slices.Equal(s.parts, parts)
}

func (s *replicaTrimStamp) remember(version backend.Version, term uint64, parts []*part) {
	s.version, s.term = version, term
	s.parts = append(s.parts[:0], parts...)
}

func (e *Engine) canStampReplicaTrim(parts []*part) bool {
	if e.term() != 0 || len(parts) == 0 || len(parts) > maxReplicaTrimStampParts ||
		len(e.foreignParts) != 0 || len(e.holes) != 0 || e.head.hasUnprovedEmptyIdentities() {
		return false
	}
	for _, p := range parts {
		if p.pending != nil {
			return false
		}
	}
	return true
}
