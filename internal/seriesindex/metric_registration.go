package seriesindex

import (
	"bytes"
	"cmp"
	"math"
	"slices"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/signal"
)

// MetricRegistration stages IDs against a pinned set of immutable dictionaries.
// The shard owner serializes registration and publishes the bindings and collision mark
// together. A failed publication discards this stage.
type MetricRegistration struct {
	readers            []*MetricDictionaryReader
	byID               map[signal.MetricSeriesID][]byte
	aliases            map[signal.MetricSeriesID][]signal.MetricSeriesID
	collisionHighWater signal.MetricSeriesID
}

// NewMetricRegistration starts with the owner's collision high-water mark.
// Zero denotes a dictionary that has never allocated a collision ID.
func NewMetricRegistration(mark signal.MetricSeriesID, readers []*MetricDictionaryReader) (*MetricRegistration, error) {
	if mark != 0 && mark < signal.MetricCollisionBit {
		return nil, errors.New("seriesindex: invalid collision high-water mark")
	}
	return &MetricRegistration{readers: readers, collisionHighWater: mark}, nil
}

// Resolve finds an existing series or stages a fresh ID for the canonical descriptor.
func (r *MetricRegistration) Resolve(descriptor []byte) (signal.MetricSeriesID, bool, error) {
	return r.resolve(signal.MetricFingerprint(descriptor), descriptor)
}

// CollisionHighWater returns the mark the owner must persist with the bindings.
func (r *MetricRegistration) CollisionHighWater() signal.MetricSeriesID { return r.collisionHighWater }

// AppendIdentities appends the staged bindings in ID order. Descriptors are read-only.
func (r *MetricRegistration) AppendIdentities(dst []MetricIdentity) []MetricIdentity {
	start := len(dst)
	for id, descriptor := range r.byID {
		dst = append(dst, MetricIdentity{ID: id, Descriptor: descriptor})
	}
	slices.SortFunc(dst[start:], func(a, b MetricIdentity) int { return cmp.Compare(a.ID, b.ID) })
	return dst
}

func (r *MetricRegistration) resolve(fingerprint signal.MetricSeriesID, descriptor []byte) (signal.MetricSeriesID, bool, error) {
	if len(descriptor) == 0 {
		return 0, false, errors.New("seriesindex: empty metric descriptor")
	}
	id, occupied, err := r.find(fingerprint, descriptor)
	if err != nil || id != 0 {
		return id, false, err
	}
	id = fingerprint
	if occupied {
		if r.collisionHighWater == math.MaxUint64 {
			return 0, false, errors.New("seriesindex: metric collision IDs exhausted")
		}
		id = max(signal.MetricCollisionBit, r.collisionHighWater+1)
		for _, reader := range r.readers {
			_, found, err := reader.Descriptor(id)
			if err != nil {
				return 0, false, err
			}
			if found {
				return 0, false, errors.Wrap(ErrCorrupt, "metric collision high-water mark is stale")
			}
		}
		r.collisionHighWater = id
		if r.aliases == nil {
			r.aliases = make(map[signal.MetricSeriesID][]signal.MetricSeriesID)
		}
		r.aliases[fingerprint] = append(r.aliases[fingerprint], id)
	}
	if r.byID == nil {
		r.byID = make(map[signal.MetricSeriesID][]byte)
	}
	r.byID[id] = bytes.Clone(descriptor)
	return id, true, nil
}

func (r *MetricRegistration) find(fingerprint signal.MetricSeriesID, descriptor []byte) (signal.MetricSeriesID, bool, error) {
	raw, occupied := r.byID[fingerprint]
	if occupied && bytes.Equal(raw, descriptor) {
		return fingerprint, true, nil
	}
	for _, alias := range r.aliases[fingerprint] {
		if bytes.Equal(r.byID[alias], descriptor) {
			return alias, true, nil
		}
	}
	var id signal.MetricSeriesID
	for _, reader := range r.readers {
		candidate, used, err := reader.lookup(fingerprint, descriptor)
		if err != nil {
			return 0, false, err
		}
		occupied = occupied || used
		if candidate != 0 {
			if id != 0 && id != candidate {
				return 0, false, errors.Wrap(ErrCorrupt, "conflicting metric ID assignments")
			}
			id = candidate
		}
	}
	return id, occupied, nil
}
