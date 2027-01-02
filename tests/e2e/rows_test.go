package e2e

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRowDifferences_NamesEachRowThatIsNotAsExpected(t *testing.T) {
	columns := []string{"id", "amount", "fee"}
	expected := [][]string{{"1", "10.00", "1.00"}, {"2", "20.00", "2.00"}, {"3", "", "3.00"}}
	for name, c := range map[string]struct {
		found [][]string
		want  []string
	}{
		"the same rows in another order": {
			found: [][]string{{"3", "", "3.00"}, {"1", "10.00", "1.00"}, {"2", "20.00", "2.00"}},
		},
		"a missing row": {
			found: [][]string{{"1", "10.00", "1.00"}, {"3", "", "3.00"}},
			want:  []string{"id 2 is missing: amount 20.00, fee 2.00"},
		},
		"a row that is there twice": {
			found: [][]string{{"1", "10.00", "1.00"}, {"1", "10.00", "1.00"}, {"2", "20.00", "2.00"}, {"3", "", "3.00"}},
			want:  []string{"id 1 is there 2 times, expected 1: amount 10.00, fee 1.00"},
		},
		"a key that is there twice, the second time with another value": {
			found: [][]string{{"1", "99.00", "1.00"}, {"1", "10.00", "1.00"}, {"2", "20.00", "2.00"}, {"3", "", "3.00"}},
			want:  []string{"id 1 is there 2 times, expected 1: amount 99.00, fee 1.00"},
		},
		"wrong values": {
			found: [][]string{{"1", "99.00", "9.90"}, {"2", "20.00", "2.00"}, {"3", "30.00", "3.00"}},
			want: []string{
				"id 1: amount is 99.00, expected 10.00; fee is 9.90, expected 1.00",
				"id 3: amount is 30.00, expected nothing",
			},
		},
		"a row nobody expects": {
			found: [][]string{{"1", "10.00", "1.00"}, {"2", "20.00", "2.00"}, {"3", "", "3.00"}, {"4", "40.00", ""}},
			want:  []string{"id 4 is not expected: amount 40.00, fee nothing"},
		},
		"an empty table": {
			want: []string{
				"id 1 is missing: amount 10.00, fee 1.00",
				"id 2 is missing: amount 20.00, fee 2.00",
				"id 3 is missing: amount nothing, fee 3.00",
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, c.want, rowDifferences(columns, expected, c.found))
		})
	}
}

// A table such as a snapshot's holds several rows with the same key.
func TestRowDifferences_ComparesTheRowsOfOneKeyTogether(t *testing.T) {
	columns := []string{"id", "amount"}
	expected := [][]string{{"2", "20.00"}, {"2", "25.00"}}
	require.Empty(t, rowDifferences(columns, expected, [][]string{{"2", "25.00"}, {"2", "20.00"}}))
	require.Equal(t, []string{"id 2: amount is 26.00, expected 25.00"},
		rowDifferences(columns, expected, [][]string{{"2", "26.00"}, {"2", "20.00"}}))
	require.Equal(t, []string{"id 2 is missing: amount 20.00"}, rowDifferences(columns, expected, [][]string{{"2", "25.00"}}))
	require.Equal(t, []string{"id 2 is there 3 times, expected 2: amount 25.00"},
		rowDifferences(columns, expected, [][]string{{"2", "25.00"}, {"2", "20.00"}, {"2", "25.00"}}))
}
