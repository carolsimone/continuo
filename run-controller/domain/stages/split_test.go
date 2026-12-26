package stages_test

import (
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/run-controller/domain/stages"
)

// timeSplits is testdata/time_split.json: attempts, and the split their time adds up
// to. A test of the ui's splitTime reads the same file.
type timeSplits struct {
	Cases []struct {
		Name     string
		Attempts []struct {
			Stages []struct {
				Stage        model.AttemptStage
				Milliseconds *int64
			}
			WholeMilliseconds int64 `json:"whole_milliseconds"`
			EndRecorded       bool  `json:"end_recorded"`
		}
		Split wantSplit
	}
}

type wantTime struct {
	Milliseconds *int64
	Unknown      bool
}

type wantSplit struct {
	Whole                                    int64
	Continuo, Kubernetes, Runtime, Warehouse wantTime
	NoBreakdown                              *int64 `json:"no_breakdown"`
	Unknown                                  int64
	WholeIncomplete                          bool `json:"whole_incomplete"`
}

// told is s as the file writes a split.
func told(s stages.Split) wantSplit {
	inMilliseconds := func(d *time.Duration) *int64 {
		if d == nil {
			return nil
		}
		return new(d.Milliseconds())
	}
	system := func(t stages.SystemTime) wantTime {
		return wantTime{Milliseconds: inMilliseconds(t.Length), Unknown: t.Unknown}
	}
	return wantSplit{
		Whole: s.Whole.Milliseconds(), Continuo: system(s.Continuo), Kubernetes: system(s.Kubernetes),
		Runtime: system(s.Runtime), Warehouse: system(s.Warehouse), NoBreakdown: inMilliseconds(s.NoBreakdown),
		Unknown: s.Unknown.Milliseconds(), WholeIncomplete: s.WholeIncomplete,
	}
}

// The time of attempts adds up to the split testdata/time_split.json gives, and that
// file holds every stage an attempt can have.
func TestSplit_AddsUpWhatEachSystemSpent(t *testing.T) {
	raw, err := os.ReadFile("testdata/time_split.json")
	require.NoError(t, err)
	var file timeSplits
	require.NoError(t, json.Unmarshal(raw, &file))
	require.NotEmpty(t, file.Cases)

	seen := map[model.AttemptStage]bool{}
	for _, c := range file.Cases {
		t.Run(c.Name, func(t *testing.T) {
			var got stages.Split
			for _, a := range c.Attempts {
				list := make([]stages.Stage, 0, len(a.Stages))
				for _, s := range a.Stages {
					require.True(t, s.Stage.IsValid(), "%q is a stage", s.Stage)
					seen[s.Stage] = true
					stage := stages.Stage{Name: s.Stage, State: model.AttemptStageStateUnknown}
					if s.Milliseconds != nil {
						stage.State, stage.Length = model.AttemptStageStateEnded, time.Duration(*s.Milliseconds)*time.Millisecond
					}
					list = append(list, stage)
				}
				got.Add(list, time.Duration(a.WholeMilliseconds)*time.Millisecond, a.EndRecorded)
			}

			assert.Equal(t, c.Split, told(got))
		})
	}
	for _, stage := range model.AttemptStages() {
		assert.True(t, seen[stage], "a case has the stage %q", stage)
	}
}
