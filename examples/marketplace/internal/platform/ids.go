package platform

import (
	"fmt"
	"strconv"
	"strings"
)

// IDArray is the text of a bigint[] of the ids, as the statements that take a set of rows take it
// (CAST(:ids AS bigint[])).
func IDArray(ids []int64) string {
	b := []byte{'{'}
	for i, id := range ids {
		if i > 0 {
			b = append(b, ',')
		}
		b = strconv.AppendInt(b, id, 10)
	}
	return string(append(b, '}'))
}

// ParseIDArray reads the text of a bigint[] (of one dimension, with no NULL), as the statements
// that say a set of rows say it (CAST(ARRAY(...) AS text)).
func ParseIDArray(text string) ([]int64, error) {
	inner, opened := strings.CutPrefix(text, "{")
	inner, closed := strings.CutSuffix(inner, "}")
	if !opened || !closed {
		return nil, fmt.Errorf("platform: %q is not the text of a bigint[]", text)
	}
	if inner == "" {
		return []int64{}, nil
	}
	elements := strings.Split(inner, ",")
	ids := make([]int64, len(elements))
	for i, e := range elements {
		id, err := strconv.ParseInt(e, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("platform: %q is not the text of a bigint[]: %w", text, err)
		}
		ids[i] = id
	}
	return ids, nil
}
