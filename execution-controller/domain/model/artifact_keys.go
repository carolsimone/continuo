package model

import (
	"fmt"

	"github.com/carolsimone/continuo/pkg/tenantfiles"
)

// LogKey is the object-storage key of d's log: in its tenant's folder, under
// the node its Job ran, named after the deployment.
func LogKey(d *Deployment) string {
	return tenantfiles.Key(d.TenantID(), fmt.Sprintf("logs/task-executions/%s/%s.log", artifactPath(d), d.ID()))
}

// RunResultsKey is the object-storage key of the result block d's Job
// printed, in its tenant's folder.
func RunResultsKey(d *Deployment) string {
	return tenantfiles.Key(d.TenantID(), fmt.Sprintf("run-results/task-executions/%s/%s.json", artifactPath(d), d.ID()))
}

// artifactPath files a Job's log and run results under the node it ran,
// <project>/<schema>/<table>, or under <project>/compile for a release's
// compile leg, which runs no node: an object key may hold no empty segment.
func artifactPath(d *Deployment) string {
	if d.Mode() == ModeProduction {
		c := d.Command()
		return fmt.Sprintf("%s/%s/%s", c.ProjectName, c.SchemaName, c.TableName)
	}
	vc := d.ValidationCommand()
	if d.Mode() == ModeCompile {
		return vc.ProjectName + "/compile"
	}
	return fmt.Sprintf("%s/%s/%s", vc.ProjectName, vc.SchemaName, vc.TableName)
}
