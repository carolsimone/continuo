package model_test

import (
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// unwrittenArchive is the termination message continuo-dbt writes in the
// compile container when dbt compiled the project and the archive cannot be
// written.
const unwrittenArchive = "compiled_code_unwritten: cannot write the compiled code archive /compile-target/compiled-code.tar: no space left on device"

// compileRecord is the exit record of a compile pod whose compile container,
// an init container, exited with code 3 and message msg: the next steps
// never ran.
func compileRecord(msg string) model.ExitRecord {
	return model.ExitRecord{Ending: pkgmodel.WorkerEndingNone, Digest: "sha256:c1", Containers: []model.ContainerEnd{
		{Name: "continuo-dbt-setup", Init: true, Terminated: true},
		{Name: "extras-script", Init: true, Terminated: true},
		{Name: "compile", Init: true, Terminated: true, ExitCode: 3, Reason: "Error", Message: msg},
		{Name: "compile-extras"}}}
}

// The compile container names on its termination message that continuo-dbt
// could not write the compiled code archive: the record's facts carry that
// reason and the message, with the compile container as the one that failed.
// A compile container that names no reason leaves the reason to its exit
// code.
func TestARecordTakesTheReasonTheCompileContainerNames(t *testing.T) {
	f := compileRecord(unwrittenArchive).Facts(false)
	assert.Equal(t, pkgmodel.FailureReasonCompiledCodeUnwritten, f.Reason)
	assert.Equal(t, unwrittenArchive, f.Message)
	assert.Equal(t, "compile", f.FailedContainer)

	f = compileRecord("Compilation Error in model fct_orders").Facts(false)
	assert.Empty(t, f.Reason)
	assert.Equal(t, "compile", f.FailedContainer)
	assert.Equal(t, pkgmodel.FailureReasonExitCode, model.Classify(f).Reason)
}

// Only a compile's deployment keeps compiled_code_unwritten, the reason
// continuo-dbt names in a compile pod: an attempt of any other mode keeps the
// container's message without it.
func TestOnlyACompileKeepsTheReasonItsCompileContainerNamed(t *testing.T) {
	now := time.Now()
	compile := model.NewCompileDeployment(compileCmd(), nil, now)
	validation := model.NewValidationDeployment(validationCmd(), nil, now, false)
	for _, d := range []*model.Deployment{compile, validation} {
		require.NoError(t, d.Reserve())
		require.NoError(t, handToWorker(d, now))
		_, err := d.RecordExit(compileRecord(unwrittenArchive))
		require.NoError(t, err)
	}
	assert.Equal(t, pkgmodel.FailureReasonCompiledCodeUnwritten, compile.Facts().Reason)
	assert.Equal(t, pkgmodel.FailureReasonCompiledCodeUnwritten, model.Classify(compile.Facts()).Reason)
	assert.Empty(t, validation.Facts().Reason)
	assert.Equal(t, unwrittenArchive, validation.Facts().Message)
}

// Only the compile container names compiled_code_unwritten, where
// continuo-dbt writes the compiled code archive: a compile whose
// compile-extras or parse container wrote it keeps the container's message
// without the reason, so its failure is classified by its exit code.
func TestACompileKeepsTheReasonOnlyFromItsCompileContainer(t *testing.T) {
	for _, name := range []string{"compile-extras", "parse-prod"} {
		rec := model.ExitRecord{Ending: pkgmodel.WorkerEndingNone, Digest: "sha256:c2", Containers: []model.ContainerEnd{
			{Name: "continuo-dbt-setup", Init: true, Terminated: true},
			{Name: "compile", Init: true, Terminated: true},
			{Name: name, Init: true, Terminated: true, ExitCode: 3, Message: unwrittenArchive},
			{Name: "parse-candidate-check"}}}
		d := model.NewCompileDeployment(compileCmd(), nil, time.Now())
		require.NoError(t, d.Reserve())
		require.NoError(t, handToWorker(d, time.Now()))
		_, err := d.RecordExit(rec)
		require.NoError(t, err)
		assert.Equal(t, name, d.Facts().FailedContainer)
		assert.Empty(t, d.Facts().Reason, name)
		assert.Equal(t, unwrittenArchive, d.Facts().Message, "%s: the container's own message stays", name)
		assert.Equal(t, pkgmodel.FailureReasonExitCode, model.Classify(d.Facts()).Reason, name)
	}
}
