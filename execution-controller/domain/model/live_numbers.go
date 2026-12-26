package model

import (
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
)

// KeptNumbers are the live numbers of an attempt as execution-controller holds them.
type KeptNumbers struct {
	// At is when execution-controller took them from the worker, on its own clock.
	At time.Time
	pkgmodel.LiveNumbers
}
