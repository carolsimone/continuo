package model

import (
	"fmt"
	"strings"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/seedreload"
	"github.com/carolsimone/continuo/pkg/validationresult"
)

// DependentsCheckContainer is the name of the init container that runs a seed's
// dependents check against the warehouse, after every other init container and
// before dbt loads the seed.
const DependentsCheckContainer = "dependents-check"

// SeedRelation splits a seed's relation on its first dot into its schema and
// table; ok is false unless both are non-empty.
func SeedRelation(relation string) (schema, table string, ok bool) {
	schema, table, found := strings.Cut(relation, ".")
	return schema, table, found && schema != "" && table != ""
}

// DependentsCheckResult is what a seed's dependents check printed: what it
// found in the warehouse and, when it stopped the load, why.
type DependentsCheckResult struct {
	Findings *seedreload.Findings
	// Reason is why the dependents check stopped the load, decided only for a
	// check-mode block of a production attempt that did not succeed and names
	// a reason; Message is that block's message.
	Reason  pkgmodel.FailureReason
	Message string
}

// ReadDependentsCheck reads block, the result block the dependents-check
// container of a pod that runs check printed (the text between the
// markers). It returns nil when check is nil, or block is empty or holds no
// dependents check block, which leaves the attempt to the usual
// classification of its exit code. The mode is check's, not the block's: a
// report-mode block never decides a reason, and only a production attempt's
// block (production) does, since a seed-build leg's pod always runs in report
// mode.
func ReadDependentsCheck(block string, check *seedreload.DependentsCheck, production bool) *DependentsCheckResult {
	if check == nil || block == "" {
		return nil
	}
	p, err := validationresult.ParseWarehouseRead([]byte(block))
	if err != nil || p.Op != validationresult.OpDependentsCheck {
		return nil
	}
	f := &seedreload.Findings{DropSemantics: p.DropSemantics, Completeness: p.Completeness, Checked: p.Checked}
	for _, d := range p.Dependents {
		f.Dependents = append(f.Dependents, seedreload.Dependent(d))
	}
	res := &DependentsCheckResult{Findings: f}
	if production && check.Mode == seedreload.CheckMode && p.Status != "success" {
		res.Reason, res.Message = ReasonFromResultBlock(p.Reason), p.Message
	}
	return res
}

// dependentsCheckProblem returns what stops p from running before the load of a
// node of type nodeType, "" when nothing does: a dependents check runs only on a
// seed, in check or report mode, for a warehouse family the runner knows,
// against a relation that names a schema and a table.
func dependentsCheckProblem(nodeType pkgmodel.NodeType, p *seedreload.DependentsCheck) string {
	switch {
	case nodeType != pkgmodel.NodeTypeDbtSeed:
		return fmt.Sprintf("dependents_check on node type %q, which is not %q", nodeType, pkgmodel.NodeTypeDbtSeed)
	case p.Mode != seedreload.CheckMode && p.Mode != seedreload.ReportMode:
		return fmt.Sprintf("dependents_check mode %q is not %q or %q", p.Mode, seedreload.CheckMode, seedreload.ReportMode)
	case !p.Family.IsValid():
		return fmt.Sprintf("dependents_check engine_family %q is not a warehouse family", p.Family)
	}
	if _, _, ok := SeedRelation(p.Relation); !ok {
		return fmt.Sprintf("dependents_check relation %q is not <schema>.<table>", p.Relation)
	}
	return ""
}

// FullRefreshUndefined is the reason and message of a full refresh of a node
// of type nodeType whose project is governed by the dbt-commands block block
// ("default" or "projects.<name>"), which defines no command for it: a seed
// lacks seed_full_refresh, a model full_refresh.
func FullRefreshUndefined(nodeType pkgmodel.NodeType, block string) (pkgmodel.FailureReason, string) {
	if nodeType == pkgmodel.NodeTypeDbtSeed {
		return pkgmodel.FailureReasonSeedFullRefreshUndefined,
			fmt.Sprintf("dbt-commands %s defines no seed_full_refresh command", block)
	}
	return pkgmodel.FailureReasonFullRefreshUndefined,
		fmt.Sprintf("dbt-commands %s defines no full_refresh command", block)
}
