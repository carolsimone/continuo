package model

import (
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
)

// compiledCodeReasons are the failure reasons continuo-dbt names on the
// termination message of a compile's compile container, as
// "<reason>: <message>": dbt compiled the project, and the compiled code
// archive could not be written from its manifest.
var compiledCodeReasons = []pkgmodel.FailureReason{
	pkgmodel.FailureReasonCompiledCodeUnwritten,
}
