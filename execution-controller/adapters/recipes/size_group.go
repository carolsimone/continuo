package recipes

import (
	"fmt"

	"github.com/carolsimone/continuo/execution-controller/domain/deploy"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
)

// sizeGroupOf is the size group a Job of mode names, nodeType being the type
// of a task's node: a dbt task and a release check's seed build name dbt, a
// Python task its own node type, a compile compile, and every Job of the
// validation image validation (LegRecipe gives a validation that runs the
// project's own dbt, an empty run, the dbt group instead). The worker's settings say how much CPU and
// memory each group gets, so no recipe holds a number. A node type continuo
// builds with no command (deploy.ErrInvalidNodeType) and an unknown mode have
// none, permanently.
func sizeGroupOf(mode model.Mode, nodeType pkgmodel.NodeType) (pkgmodel.SizeGroup, error) {
	switch mode {
	case model.ModeProduction:
		switch nodeType {
		case pkgmodel.NodeTypeDbtModel, pkgmodel.NodeTypeDbtSeed, pkgmodel.NodeTypeDbtSnapshot:
			return pkgmodel.SizeGroupDbt, nil
		case pkgmodel.NodeTypePythonNode:
			return pkgmodel.SizeGroupPythonNode, nil
		case pkgmodel.NodeTypePythonCsv:
			return pkgmodel.SizeGroupPythonCsv, nil
		case pkgmodel.NodeTypePythonApi:
			return pkgmodel.SizeGroupPythonApi, nil
		}
		return "", fmt.Errorf("%w: %w: node type %q has no size group", pkgevents.ErrPermanent, deploy.ErrInvalidNodeType, nodeType)
	case model.ModeSeedBuild:
		return pkgmodel.SizeGroupDbt, nil
	case model.ModeCompile:
		return pkgmodel.SizeGroupCompile, nil
	case model.ModeValidation, model.ModeTableCheck, model.ModeSchemaCreate, model.ModeSchemaDrop, model.ModeDependentsDrop:
		return pkgmodel.SizeGroupValidation, nil
	}
	return "", fmt.Errorf("%w: a %s deployment has no size group", pkgevents.ErrPermanent, mode)
}
