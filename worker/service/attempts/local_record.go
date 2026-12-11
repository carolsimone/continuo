package attempts

import (
	"crypto/sha256"
	"encoding/hex"

	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/worker/domain/rules"
)

// The events of the worker's local record: the line of its own log the
// worker writes for every recipe it receives and every decision it takes on
// one, which a company's log collector passes to its own security tools. Each
// line carries the field "event" with one of these words; a Run's lines also
// carry its intent's number, its attempt and its Job's name.
const (
	// eventRecipeReceived names the recipe's digest (recipeDigest) and each
	// container's name, image, Secrets and command (containerLines).
	eventRecipeReceived = "recipe_received"
	// eventRecipeAccepted: the recipe of a Run of an attempt whose Job the
	// worker neither follows nor holds a sealed record of passed the worker's
	// rules; a Run sent again for one it holds is answered as before and
	// judged by no rule.
	eventRecipeAccepted = "recipe_accepted"
	// eventRecipeRefused names the worker_refusal word of the rule, "rule":
	// a Run refused before any Job, or an attempt whose required input does
	// not match its stamp (stamp_mismatch), once its Job ended.
	eventRecipeRefused = "recipe_refused"
	// eventJobCreated: the Job was created, or Kubernetes held the attempt's
	// own Job, which was adopted ("adopted"). A Run sent again for a Job the
	// worker already follows gets no such line: the worker asks Kubernetes
	// nothing for it.
	eventJobCreated = "job_created"
	// eventJobNotCreated names why the worker created no Job for a Run whose
	// recipe passed the rules, "why": the worker_ending word of its record,
	// name_taken or launch_failed.
	eventJobNotCreated = "job_not_created"
	// eventJobDeleted names why the Job was deleted, "why": the worker_ending
	// word the worker judged it by, or whyDebuggingWindowPassed.
	eventJobDeleted = "job_deleted"
	// whyDebuggingWindowPassed is why a finished Job whose exit record is
	// stored is deleted once JobTTL passed.
	whyDebuggingWindowPassed = "debugging_window_passed"
)

// recipeDigest is the SHA-256 of r's JSON form (recipe.Encode), as
// "sha256:<hex>", or empty when r cannot be encoded.
func recipeDigest(r recipe.Recipe) string {
	raw, err := recipe.Encode(r)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(raw)
	return "sha256:" + hex.EncodeToString(sum[:])
}

// containerLine is what the local record says of one container.
type containerLine struct {
	Name    string   `json:"name"`
	Image   string   `json:"image"`
	Secrets []string `json:"secrets"`
	Command []string `json:"command"`
}

// containerLines says, for each container of r in order, its name, image,
// the Secrets it reads (rules.Secrets: whole or by key, sorted, each named
// once) and its command.
func containerLines(r recipe.Recipe) []containerLine {
	out := make([]containerLine, 0, len(r.Containers))
	for _, c := range r.Containers {
		out = append(out, containerLine{Name: c.Name, Image: c.Image, Secrets: append([]string{}, rules.Secrets(c)...),
			Command: append([]string{}, c.Command...)})
	}
	return out
}
