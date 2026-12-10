package mergeplan

// ScanResult describes a bounded search through consecutive input runs.
type ScanResult uint8

// A search turn can run out of work, probes, or stop on a usable candidate.
const (
	Exhausted ScanResult = iota
	Paused
	Selected
)

// Cursor remembers rejected runs in a stable, ordered candidate group. Its zero value starts
// at the newest anchor. Callers discard it when the group's eligibility inputs change.
type Cursor struct {
	offset int
	width  int
}

// Scan visits newest anchors first and tries wider runs before narrower runs at each anchor.
// A selected run stays at the cursor so a temporary admission failure can retry it.
func (c *Cursor) Scan(n, minInputs, maxInputs int, remaining *int, accept func(lo, hi int) bool) ScanResult {
	for c.offset <= n-minInputs {
		end := n - c.offset
		if c.width == 0 {
			c.width = min(maxInputs, end)
		}
		for c.width >= minInputs {
			if *remaining == 0 {
				return Paused
			}
			*remaining--
			if accept(end-c.width, end) {
				return Selected
			}
			c.width--
		}
		c.offset++
		c.width = 0
	}
	return Exhausted
}
