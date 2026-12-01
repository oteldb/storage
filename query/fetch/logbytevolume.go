package fetch

import "github.com/go-faster/errors"

// ErrLogByteVolumeUnsupported asks the querier to retain its record-fetch path.
var ErrLogByteVolumeUnsupported = errors.New("log byte volume unsupported")
