package run

import (
	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/seedreload"
)

// DispatchSpec is what every dispatch of one task carries besides its node and
// attempt: the dbt verb the task applies, why the plan chose it, the check a
// seed's pod runs before a load that creates its table again, and whether the load
// overrides the seed's full refresh setting. The task stores it
// when its run is planned, and its first dispatch, each retry, each question
// about an attempt and the grant of its node's lease all read it from there,
// so no dispatch of a seed's load goes out without its dependents check or the
// override of its full refresh setting.
type DispatchSpec struct {
	Operation model.Operation
	// Reason is empty when the plan states none.
	Reason string
	// DependentsCheck is nil on every task but a seed whose load creates its table again.
	DependentsCheck *seedreload.DependentsCheck
	// OverridesFullRefreshSetting is true on the task of a seed whose load an
	// operator's full refresh makes create its table again although the seed's
	// +full_refresh: false keeps it on every other load; false on every other
	// task.
	OverridesFullRefreshSetting bool
}
