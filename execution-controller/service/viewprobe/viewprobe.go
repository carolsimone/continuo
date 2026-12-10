// Package viewprobe decides, after a late-binding seed load succeeded,
// which external views its dependents check found outside the allowed set,
// so they are probed to see whether each still answers, and reads each
// view's answer from the probe's result block. The probe itself is a try the
// worker runs (workerjobs); the seed load's report waits for its answer for
// Timeout at most.
package viewprobe

import (
	"errors"
	"strings"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/pkg/seedreload"
	"github.com/carolsimone/continuo/pkg/validationresult"
)

// Timeout is how long a seed load's report waits for its view probe's
// answer, from the moment the load's exit record is stored.
const Timeout = model.ViewProbeWait

// CheckInterval is how often execution-controller looks for view probes
// whose answer is overdue.
const CheckInterval = 5 * time.Second

// Wanted returns the "<schema>.<name>" of each view to probe for d, settling
// on facts. It returns nil, and nothing is probed, unless d is a production
// attempt whose dependents check ran in report mode (a late-binding
// warehouse), its findings list a dependant outside the allowed set and hold
// no probes yet, and the attempt succeeded.
func Wanted(d *model.Deployment, facts model.AttemptFacts) []string {
	cmd := d.Command()
	if d.Mode() != model.ModeProduction || cmd.DependentsCheck == nil || cmd.DependentsCheck.Mode != seedreload.ReportMode {
		return nil
	}
	findings := facts.DependentsCheck
	if findings == nil || len(findings.Probes) > 0 || !model.Classify(facts).Succeeded {
		return nil
	}
	outside := findings.Outside()
	if len(outside) == 0 {
		return nil
	}
	views := make([]string, len(outside))
	for i, dep := range outside {
		views[i] = dep.Schema + "." + dep.Name
	}
	return views
}

// NotProbed answers each view facts lists outside the allowed set as not
// probed, for reason.
func NotProbed(facts model.AttemptFacts, reason string) []seedreload.Probe {
	if facts.DependentsCheck == nil {
		return nil
	}
	outside := facts.DependentsCheck.Outside()
	probes := make([]seedreload.Probe, len(outside))
	for i, dep := range outside {
		probes[i] = seedreload.Probe{Schema: dep.Schema, Name: dep.Name, Error: "not probed: " + reason}
	}
	return probes
}

// Answers reads each view's answer from block, the result block the probe
// printed. An error is returned when block holds no probe result, or says
// the probe could not reach the warehouse.
func Answers(block string) ([]seedreload.Probe, error) {
	if strings.TrimSpace(block) == "" {
		return nil, errors.New("the probe printed no result")
	}
	p, err := validationresult.ParseWarehouseRead([]byte(block))
	if err != nil || p.Op != validationresult.OpProbeViews {
		return nil, errors.New("the probe printed no probe result")
	}
	if !p.Checked {
		msg := strings.TrimSpace(p.Message)
		if msg == "" {
			msg = strings.TrimSpace(p.Reason)
		}
		if msg == "" {
			msg = "the warehouse was not reached"
		}
		return nil, errors.New(msg)
	}
	probes := make([]seedreload.Probe, len(p.Views))
	for i, v := range p.Views {
		probes[i] = seedreload.Probe(v)
	}
	return probes, nil
}
