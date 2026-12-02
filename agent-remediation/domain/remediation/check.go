package remediation

import (
	"errors"
	"fmt"

	"github.com/carolsimone/continuo/agent-remediation/domain/fix"
)

// FindingUnknownPlaceholder is the code of the finding the runner makes, in
// every pre-flight pass and whatever the type lists, when a draft holds
// placeholder text its Redactor never issued or a value it may not restore. It
// is also the name the runner gives that rule's result in the pass.
const FindingUnknownPlaceholder = "unknown_placeholder"

// Finding is one problem a check found in a draft.
type Finding struct {
	Code    string
	Message string
	File    string
	Line    int
}

// CheckResult is the outcome of one check. It is waiting while the check has
// started release checks and has not yet read their answer.
type CheckResult struct {
	Check    string
	Findings []Finding
	Waiting  bool
	CheckIDs []string
}

// Passed reports whether the check is finished and found nothing.
func (r CheckResult) Passed() bool {
	return !r.Waiting && len(r.Findings) == 0
}

// firstUnpassed returns the check that did not pass, if any.
func firstUnpassed(results []CheckResult) (CheckResult, bool) {
	for _, r := range results {
		if !r.Passed() {
			return r, true
		}
	}
	return CheckResult{}, false
}

// Checked is a draft every pre-flight check passed. Only NewChecked makes a
// non-zero one, so holding a Checked is proof the draft was checked.
type Checked struct {
	draft Draft
	ok    bool
}

// NewChecked wraps a draft that every one of results passed. It errors when
// any result did not pass.
func NewChecked(d Draft, results []CheckResult) (Checked, error) {
	if r, bad := firstUnpassed(results); bad {
		return Checked{}, fmt.Errorf("check %q did not pass", r.Check)
	}
	return Checked{draft: d, ok: true}, nil
}

// Draft returns the checked draft.
func (c Checked) Draft() Draft { return c.draft }

// IsZero reports whether c is the zero value, not made by NewChecked.
func (c Checked) IsZero() bool { return !c.ok }

// Verified is a fix whose checked drafts passed the gate. Only
// NewVerified makes a non-zero one.
type Verified struct {
	fixID         string
	releaseChecks []fix.ReleaseCheck
	checked       []Checked
}

// NewVerified wraps the checked drafts of one fix with the release
// checks that judged them. It errors on an empty fix id, no checked draft, a
// zero Checked, or a gate result that did not pass.
func NewVerified(fixID string, checked []Checked, gate []CheckResult, releaseChecks []fix.ReleaseCheck) (Verified, error) {
	if fixID == "" {
		return Verified{}, errors.New("verified fix has no id")
	}
	if len(checked) == 0 {
		return Verified{}, errors.New("verified fix has no checked draft")
	}
	for _, c := range checked {
		if c.IsZero() {
			return Verified{}, errors.New("verified fix holds a draft that was not checked")
		}
	}
	if r, bad := firstUnpassed(gate); bad {
		return Verified{}, fmt.Errorf("gate %q did not pass", r.Check)
	}
	return Verified{
		fixID:         fixID,
		releaseChecks: append([]fix.ReleaseCheck(nil), releaseChecks...),
		checked:       append([]Checked(nil), checked...),
	}, nil
}

// FixID is the id of the fix the verified drafts belong to.
func (v Verified) FixID() string { return v.fixID }

// ReleaseChecks returns the release checks that judged the drafts.
func (v Verified) ReleaseChecks() []fix.ReleaseCheck {
	return append([]fix.ReleaseCheck(nil), v.releaseChecks...)
}

// IsZero reports whether v is the zero value, not made by NewVerified.
func (v Verified) IsZero() bool { return v.fixID == "" }
