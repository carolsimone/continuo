package main

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/pkg/validationresult"
)

// contractError is the message dbt-duckdb 1.12 gives of a model that breaks its
// enforced dbt contract, with rows as its table of the columns that differ.
func contractError(rows string) string {
	return "Compilation Error in model by_country (models/by_country.sql)\n" +
		"  This model has an enforced contract that failed.\n" +
		"  Please ensure the name, data_type, and number of columns in your contract match the columns in your model's definition.\n" +
		"  \n" +
		"  | column_name | definition_type | contract_type | mismatch_reason    |\n" +
		"  | ----------- | --------------- | ------------- | ------------------ |\n" +
		rows +
		"  \n  \n" +
		"  > in macro assert_columns_equivalent (macros/relations/column/columns_spec_ddl.sql)\n" +
		"  > called by model by_country (models/by_country.sql)"
}

// dbt's message says that the two types differ, and not which one to change. A
// team reads that first, and dbt's own message, whole, below it.
func TestRun_AFailedEmptyRunSaysWhatToDoAboutANumberOfAnotherSize(t *testing.T) {
	const node = "model.finance.by_country"
	message := contractError(
		"  | larger      | DECIMAL(14,2)   | DECIMAL(12,2) | data type mismatch |\n" +
			"  | total       | DECIMAL(38,2)   | DECIMAL(7,2)  | data type mismatch |\n")
	for name, tc := range map[string]struct {
		relationName, manifest, table string
	}{
		"dbt names the table in its run results": {relationName: `"lake"."_candidate_abc"."country_totals"`, table: "country_totals"},
		"dbt names the table in its manifest only": {
			manifest: `{"nodes": {"` + node + `": {"schema": "_candidate_abc", "alias": "country_totals", "name": "by_country"}}}`, table: "country_totals"},
		"dbt names the table nowhere": {table: "by_country"},
	} {
		t.Run(name, func(t *testing.T) {
			b := newBox(t)
			writeFiles(t, b.project, map[string]string{"models/by_country.sql": "select 1 as id"})
			options := b.emptyRunOptions(t, node, "models/by_country.sql")
			results, err := json.Marshal(map[string]any{"results": []map[string]string{
				{"unique_id": node, "status": "error", "message": message, "relation_name": tc.relationName}}})
			require.NoError(t, err)
			writeFiles(t, b.out, map[string]string{"results": string(results), "manifest": tc.manifest})

			code, _, out := b.run(t, options, runModel, "DBT_TARGET_SCHEMA=_candidate_abc", "FAKE_EXIT=1",
				`FAKE_SCRIPT=cp "$FAKE_OUT/manifest" target/manifest.json`)

			require.Equal(t, 1, code, out)
			_, block := validationresult.Split(out)
			got, err := validationresult.Parse([]byte(block))
			require.NoError(t, err, out)
			assert.Equal(t, tc.table+".larger: the SQL gives decimal(14,2), the contract allows decimal(12,2). Make the contract decimal(14,2).\n"+
				tc.table+".total: the SQL gives a number with no size, the contract allows decimal(7,2). Write decimal(38,2) in the contract.\n"+
				"\n"+message, got.Message)
		})
	}
}

func TestSizeAdvice_SaysWhichOfTheTwoSizesToChange(t *testing.T) {
	for name, tc := range map[string]struct{ row, want string }{
		"a number with no known size": {
			"  | total       | DECIMAL(38,2)   | DECIMAL(7,2)  | data type mismatch |\n",
			"by_country.total: the SQL gives a number with no size, the contract allows decimal(7,2). Write decimal(38,2) in the contract."},
		"a number with no known size keeps the decimals of the SQL": {
			"  | total       | DECIMAL(38,4)   | DECIMAL(7,2)  | data type mismatch |\n",
			"by_country.total: the SQL gives a number with no size, the contract allows decimal(7,2). Write decimal(38,4) in the contract."},
		"a larger number": {
			"  | amount      | DECIMAL(14,2)   | DECIMAL(12,2) | data type mismatch |\n",
			"by_country.amount: the SQL gives decimal(14,2), the contract allows decimal(12,2). Make the contract decimal(14,2)."},
		"more decimals": {
			"  | rate        | DECIMAL(12,4)   | DECIMAL(12,2) | data type mismatch |\n",
			"by_country.rate: the SQL gives decimal(12,4), the contract allows decimal(12,2). Make the contract decimal(12,4)."},
		"two of the largest size with other decimals": {
			"  | total       | DECIMAL(38,2)   | DECIMAL(38,4) | data type mismatch |\n",
			"by_country.total: the SQL gives decimal(38,2), the contract allows decimal(38,4). Make the contract decimal(38,2)."},
		"a contract that is large enough": {
			"  | amount      | DECIMAL(5,2)    | DECIMAL(12,2) | data type mismatch |\n",
			"by_country.amount: the SQL gives decimal(5,2), the contract allows decimal(12,2)." +
				" dbt takes only the same size on DuckDB. Cast the column in the SQL to decimal(12,2)."},
		"a contract of the largest size": {
			"  | amount      | DECIMAL(12,2)   | DECIMAL(38,2) | data type mismatch |\n",
			"by_country.amount: the SQL gives decimal(12,2), the contract allows decimal(38,2)." +
				" dbt takes only the same size on DuckDB. Cast the column in the SQL to decimal(38,2)."},
		"a column name with a space and a bar": {
			"  | a | b         | DECIMAL(14,2)   | DECIMAL(12,2) | data type mismatch |\n",
			"by_country.a | b: the SQL gives decimal(14,2), the contract allows decimal(12,2). Make the contract decimal(14,2)."},
		"another type":                   {"  | id          | BIGINT          | INTEGER       | data type mismatch |\n", ""},
		"a number in place of a float":   {"  | rate        | DOUBLE          | DECIMAL(9,2)  | data type mismatch |\n", ""},
		"a column only the SQL has":      {"  | amount      | DECIMAL(14,2)   |               | missing in contract |\n", ""},
		"a column only the contract has": {"  | amount      |                 | DECIMAL(14,2) | missing in definition |\n", ""},
	} {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.want, sizeAdvice("by_country", contractError(tc.row)))
		})
	}
}

// The release page shows the start of a node's message, so the sentences of a
// wide table leave room for dbt's own.
func TestSizeAdvice_OfVeryManyColumnsNamesTheFirstAndCountsTheOthers(t *testing.T) {
	advice := func(columns int) []string {
		var rows strings.Builder
		for i := range columns {
			fmt.Fprintf(&rows, "  | amount_%d | DECIMAL(14,2) | DECIMAL(12,2) | data type mismatch |\n", i+1)
		}
		return strings.Split(sizeAdvice("by_country", contractError(rows.String())), "\n")
	}
	sentence := func(column int) string {
		return fmt.Sprintf("by_country.amount_%d: the SQL gives decimal(14,2), the contract allows decimal(12,2). Make the contract decimal(14,2).", column)
	}

	all := advice(20)
	require.Len(t, all, 20)
	assert.Equal(t, sentence(20), all[19])

	first := advice(21)
	require.Len(t, first, 20)
	assert.Equal(t, sentence(19), first[18])
	assert.Equal(t, "by_country: 2 more columns, which the log names", first[19])
}

func TestSizeAdvice_SaysNothingOfAnotherFailure(t *testing.T) {
	assert.Empty(t, sizeAdvice("by_country", "Runtime Error in model by_country\n  Conversion Error: DECIMAL(38,2) to DECIMAL(7,2)"))
}
