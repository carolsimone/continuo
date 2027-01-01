package main

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

// largestDigits is the most digits a number has on DuckDB, which gives this
// size to a number whose size it does not know, such as a sum().
const largestDigits = 38

// maxSentences is the most lines sizeAdvice gives. A node's message is cut when
// it is long, and this leaves room in it for dbt's own.
const maxSentences = 20

// decimal is the size of a number type: its digits, and how many of them come
// after the point.
type decimal struct{ digits, decimals int }

func (d decimal) String() string { return fmt.Sprintf("decimal(%d,%d)", d.digits, d.decimals) }

// holds reports whether every value of other fits in d unchanged.
func (d decimal) holds(other decimal) bool {
	return other.decimals <= d.decimals && other.digits-other.decimals <= d.digits-d.decimals
}

// sizeMismatch is a row of the table dbt prints of a model that breaks its
// enforced dbt contract, for a number of one size in the model's SQL and of
// another in the contract: the column, then the digits and the decimals of both.
var sizeMismatch = regexp.MustCompile(
	`(?im)^ *\| (\S.*?) *\| (?:decimal|numeric)\((\d+), ?(\d+)\) *\| (?:decimal|numeric)\((\d+), ?(\d+)\) *\| data type mismatch *\|$`)

// sizeAdvice says what to change for each number of table that has one size in
// the model's SQL and another in its enforced dbt contract: one sentence a line,
// from message, dbt's own of the node, and "" when it names no such number. Of
// more than maxSentences numbers the last line counts the ones it leaves out,
// which dbt's message in the log names.
//
// Only dbt-duckdb compares these sizes. It stops the model before any table is
// built, so before continuo compares them, and also when the contract's size is
// the larger one. Its message gives both types and not which one to change.
func sizeAdvice(table, message string) string {
	var sentences []string
	for _, row := range sizeMismatch.FindAllStringSubmatch(message, -1) {
		var n [4]int
		for i, digits := range row[2:] {
			n[i], _ = strconv.Atoi(digits) // the pattern lets only digits through
		}
		gives, allows := decimal{n[0], n[1]}, decimal{n[2], n[3]}
		given, change := gives.String(), fmt.Sprintf("Make the contract %s.", gives)
		switch {
		case gives.digits >= largestDigits && allows.digits < largestDigits:
			given, change = "a number with no size", fmt.Sprintf("Write %s in the contract.", gives)
		case allows.holds(gives):
			change = fmt.Sprintf("dbt takes only the same size on DuckDB. Cast the column in the SQL to %s.", allows)
		}
		sentences = append(sentences, fmt.Sprintf("%s.%s: the SQL gives %s, the contract allows %s. %s", table, row[1], given, allows, change))
	}
	if others := len(sentences) - maxSentences + 1; others > 1 {
		sentences = append(sentences[:maxSentences-1], fmt.Sprintf("%s: %d more columns, which the log names", table, others))
	}
	return strings.Join(sentences, "\n")
}
