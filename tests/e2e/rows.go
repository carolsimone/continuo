package e2e

import (
	"fmt"
	"slices"
	"strings"
)

// rowDifferences says how the rows found in a table differ from the expected ones,
// one sentence for each row, and nothing when both hold the same rows, in any order.
// The first column is the key, which a sentence names its row by. Several rows may
// have the same key, such as the history of one id in a snapshot. They are compared
// together.
//
//	id 4 is missing: amount 40.00
//	id 1 is there 2 times, expected 1: amount 10.00
//	id 1: amount is 10.00, expected 99.00
//	id 9 is not expected: amount 90.00
func rowDifferences(columns []string, expected, found [][]string) []string {
	byKey := func(rows [][]string) map[string][][]string {
		groups := map[string][][]string{}
		for _, row := range rows {
			groups[row[0]] = append(groups[row[0]], row)
		}
		return groups
	}
	wanted, got := byKey(expected), byKey(found)
	var keys, differences []string
	for _, row := range slices.Concat(expected, found) {
		if !slices.Contains(keys, row[0]) {
			keys = append(keys, row[0])
		}
	}
	for _, key := range keys {
		name := columns[0] + " " + key
		missing := without(wanted[key], got[key])
		extra := without(got[key], wanted[key])
		for i := range max(len(missing), len(extra)) {
			switch {
			case i < len(missing) && i < len(extra):
				differences = append(differences, name+": "+wrongValues(columns, missing[i], extra[i]))
			case i < len(missing):
				differences = append(differences, name+" is missing: "+valuesOf(columns, missing[i]))
			case len(wanted[key]) > 0:
				differences = append(differences, fmt.Sprintf("%s is there %d times, expected %d: %s",
					name, len(got[key]), len(wanted[key]), valuesOf(columns, extra[i])))
			default:
				differences = append(differences, name+" is not expected: "+valuesOf(columns, extra[i]))
			}
		}
	}
	return differences
}

// without returns rows less one equal row for each of others.
func without(rows, others [][]string) [][]string {
	left := slices.Clone(rows)
	for _, other := range others {
		if i := slices.IndexFunc(left, func(row []string) bool { return slices.Equal(row, other) }); i >= 0 {
			left = slices.Delete(left, i, i+1)
		}
	}
	return left
}

// wrongValues names each column in which found differs from expected.
func wrongValues(columns, expected, found []string) string {
	var wrong []string
	for i, column := range columns {
		if found[i] != expected[i] {
			wrong = append(wrong, fmt.Sprintf("%s is %s, expected %s", column, valueOf(found[i]), valueOf(expected[i])))
		}
	}
	return strings.Join(wrong, "; ")
}

// valuesOf writes a row without its key.
func valuesOf(columns, row []string) string {
	values := make([]string, 0, len(columns))
	for i, column := range columns[1:] {
		values = append(values, column+" "+valueOf(row[i+1]))
	}
	return strings.Join(values, ", ")
}

// valueOf writes a value. An empty one is a NULL.
func valueOf(value string) string {
	if value == "" {
		return "nothing"
	}
	return value
}
