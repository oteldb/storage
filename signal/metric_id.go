package signal

import (
	"math"

	"github.com/zeebo/xxh3"
)

// MetricSeriesID is a registered metric identity within one shard.
// The high bit distinguishes IDs allocated for fingerprint collisions.
type MetricSeriesID uint64

// MetricCollisionBit starts the namespace reserved for collision IDs.
const MetricCollisionBit MetricSeriesID = 1 << 63

// MetricFingerprint returns the first candidate ID for a canonical metric descriptor.
// Registration must resolve hash matches by comparing the descriptor bytes.
func MetricFingerprint(descriptor []byte) MetricSeriesID {
	return MetricSeriesID(max(xxh3.Hash(descriptor)&math.MaxInt64, 1))
}
