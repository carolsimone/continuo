package stage

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"

	"github.com/carolsimone/continuo/worker/domain/checks"
)

// candidateSchema is what a schema the check-sql step names must be: a
// candidate schema, the only kind the validation runtime builds in.
var candidateSchema = regexp.MustCompile(`^_candidate_[A-Za-z0-9_]+$`)

// CheckSQL is the check-sql step of the warehouse check's Jobs
// (checks.WarehousePlan): it writes the SQL of the check's builds in the
// worker's candidate schema, checks.CheckSQL of schema, into folder, as
// checks.CreateSQLFile and checks.ReadSQLFile, which the validation runtime
// reads there. It takes no input but its arguments, so what the builds run
// comes from the worker alone.
func CheckSQL(args []string) error {
	if len(args) != 2 {
		return fmt.Errorf("check-sql takes a folder and a candidate schema, got %d arguments", len(args))
	}
	folder, schema := args[0], args[1]
	if !candidateSchema.MatchString(schema) {
		return fmt.Errorf("check-sql writes SQL only for a candidate schema (_candidate_…), not %q", schema)
	}
	create, read := checks.CheckSQL(schema)
	for name, sql := range map[string]string{checks.CreateSQLFile: create, checks.ReadSQLFile: read} {
		if err := os.WriteFile(filepath.Join(folder, name), []byte(sql+"\n"), 0o644); err != nil { //nolint:gosec // G306: the validation runtime, another user of the pod, reads it
			return fmt.Errorf("write %s: %w", name, err)
		}
	}
	return nil
}
