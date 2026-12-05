package cluster

import (
	"encoding/binary"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/query/fetch"
)

// TextCondition is a row predicate applied by the storage owner when it understands the trailer.
type TextCondition struct {
	Column string
	Text   fetch.TextPredicate
}

const (
	textAttribute byte = 1 << iota
	textNegate
)

func appendTextConditions(dst []byte, conds []TextCondition) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(conds)))
	for _, c := range conds {
		dst = appendString(dst, c.Column)
		var flags byte
		if c.Text.Attribute {
			flags |= textAttribute
		}
		if c.Text.Negate {
			flags |= textNegate
		}
		dst = append(dst, byte(c.Text.Op), flags)
		dst = appendString(dst, c.Text.Value)
	}
	return dst
}

func takeTextConditions(data []byte) ([]TextCondition, error) {
	if len(data) == 0 {
		return nil, nil
	}
	count, n := binary.Uvarint(data)
	const minConditionBytes = 5 // nonempty column, operation, flags, empty value
	if n <= 0 || count > uint64((len(data)-n)/minConditionBytes) {
		return nil, errors.New("cluster: malformed text condition count")
	}
	data = data[n:]
	var out []TextCondition
	for range count {
		name, rest, err := takeString(data)
		if err != nil || name == "" || len(rest) < 2 {
			return nil, errors.New("cluster: malformed text condition")
		}
		op, flags := fetch.TextOp(rest[0]), rest[1]
		if op < fetch.TextEqual || op > fetch.TextRegexp || flags & ^(textAttribute|textNegate) != 0 {
			return nil, errors.New("cluster: invalid text condition operation or flags")
		}
		value, rest, err := takeString(rest[2:])
		if err != nil {
			return nil, errors.Wrap(err, "cluster: text condition value")
		}
		out = append(out, TextCondition{Column: name, Text: fetch.TextPredicate{
			Op: op, Value: value, Attribute: flags&textAttribute != 0, Negate: flags&textNegate != 0,
		}})
		data = rest
	}
	if len(data) != 0 {
		return nil, errors.New("cluster: trailing text condition data")
	}
	return out, nil
}
