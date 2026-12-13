package engine

import (
	"container/list"
	"context"
)

const maxReplicaTrimReaderBytes = 32 << 20
const maxReplicaTrimReaders = 16
const replicaTrimIndexPageBytes = 32 << 10

// Replica coverage walks immutable parts under one refresh. Decoder scratch and
// the last decoded block stay with their part until eviction or the pass ends.
type replicaTrimReaders struct {
	parts map[*part]*list.Element
	lru   list.List
	bytes int64
}

type replicaTrimReaderEntry struct {
	part   *part
	reader *replicaTrimReader
}

func (c *replicaTrimReaders) get(p *part) *replicaTrimReader {
	item := c.parts[p]
	if item == nil {
		return nil
	}
	c.lru.MoveToFront(item)
	return item.Value.(replicaTrimReaderEntry).reader
}

func (c *replicaTrimReaders) open(ctx context.Context, p *part, cursor sidxPositionCursor) (*replicaTrimReader, error) {
	reader, err := planReplicaTrimReader(ctx, p)
	if err != nil {
		return nil, err
	}
	charge := reader.bytes + replicaTrimIndexPageBytes
	for c.bytes+charge > maxReplicaTrimReaderBytes || c.lru.Len() >= maxReplicaTrimReaders {
		c.removeLast()
	}
	if err := reader.open(ctx, p); err != nil {
		return nil, err
	}
	reader.cursor = cursor
	if c.parts == nil {
		c.parts = make(map[*part]*list.Element)
	}
	c.parts[p] = c.lru.PushFront(replicaTrimReaderEntry{part: p, reader: reader})
	c.bytes += charge
	return reader, nil
}

func (c *replicaTrimReaders) removeLast() {
	item := c.lru.Back()
	entry := item.Value.(replicaTrimReaderEntry)
	entry.reader.close()
	c.bytes -= entry.reader.bytes + replicaTrimIndexPageBytes
	delete(c.parts, entry.part)
	c.lru.Remove(item)
}

func (c *replicaTrimReaders) close() {
	for c.lru.Len() > 0 {
		c.removeLast()
	}
}
