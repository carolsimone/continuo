package erase

import (
	"context"
	"fmt"
	"io"
	"strings"

	"github.com/carolsimone/continuo/cli/internal/client"
	"github.com/carolsimone/continuo/cli/internal/config"
	"github.com/carolsimone/continuo/cli/internal/output"
	"github.com/spf13/cobra"
)

// outputSchema is the output_schema annotation of every erase command.
const outputSchema = `{"dry_run":"boolean","components":[{"component":"string","failed_log_copies":"number","failure_messages":"number","failure_lines":"number"}],"total":{"failed_log_copies":"number","failure_messages":"number","failure_lines":"number"}}`

// exitCodes is the exit_codes annotation of every erase command. A component
// skips what it does not hold, so no failed-log erasure ends in not_found.
const exitCodes = `[0,2,4,5,6]`

// countsJSON is what one component erased, or would erase.
type countsJSON struct {
	FailedLogCopies int64 `json:"failed_log_copies"`
	FailureMessages int64 `json:"failure_messages"`
	FailureLines    int64 `json:"failure_lines"`
}

func (c *countsJSON) add(o countsJSON) {
	c.FailedLogCopies += o.FailedLogCopies
	c.FailureMessages += o.FailureMessages
	c.FailureLines += o.FailureLines
}

func (c countsJSON) String() string {
	return fmt.Sprintf("%d failed-log copies, %d failure messages, %d failure lines", c.FailedLogCopies, c.FailureMessages, c.FailureLines)
}

// componentJSON is one component's counts on stdout.
type componentJSON struct {
	Component string `json:"component"`
	countsJSON
}

// resultJSON is an erase command's stdout.
type resultJSON struct {
	DryRun     bool            `json:"dry_run"`
	Components []componentJSON `json:"components"`
	Total      countsJSON      `json:"total"`
}

func newResult(dryRun bool, done []componentJSON) resultJSON {
	r := resultJSON{DryRun: dryRun, Components: done}
	if r.Components == nil {
		r.Components = []componentJSON{}
	}
	for _, c := range done {
		r.Total.add(c.countsJSON)
	}
	return r
}

// failure is a component's refusal or error that stopped a failed-log erasure.
type failure struct {
	component string
	// dryRun says the failure came in the dry run, before anything was erased.
	dryRun bool
	err    error
	// erased lists what the components called before it erased.
	erased []componentJSON
}

// connected is a dialled component.
type connected struct {
	name string
	c    client.FailedLogErasureClient
}

// run erases what req names in every component that serves req.Target. It
// first sends every component the dry run, in call order, so a refusal stops
// the failed-log erasure before any component erases anything; with dryRunOnly it stops
// there and returns the dry run's counts. Otherwise it then sends the real
// calls in the same order and stops at the first error: the components before
// it have erased their part, and since every call is idempotent the same
// failed-log erasure sent again finishes the rest. Each call has its own cfg.Timeout.
func run(ctx context.Context, cfg *config.Config, req client.FailedLogErasureRequest, dryRunOnly bool) (resultJSON, *failure) {
	var conns []connected
	defer func() {
		for _, cn := range conns {
			_ = cn.c.Close()
		}
	}()
	for _, comp := range componentsFor(req.Target) {
		c, err := comp.dial(ctx, comp.endpoint(cfg))
		if err != nil {
			return resultJSON{}, &failure{component: comp.name, dryRun: true, err: err}
		}
		conns = append(conns, connected{name: comp.name, c: c})
	}

	pass := func(dryRun bool) ([]componentJSON, *failure) {
		r := req
		r.DryRun = dryRun
		done := make([]componentJSON, 0, len(conns))
		for _, cn := range conns {
			callCtx, cancel := context.WithTimeout(ctx, cfg.Timeout)
			counts, err := cn.c.Erase(callCtx, r, cfg.Actor)
			cancel()
			if err != nil {
				return done, &failure{component: cn.name, dryRun: dryRun, err: err, erased: done}
			}
			done = append(done, componentJSON{Component: cn.name, countsJSON: countsJSON{
				FailedLogCopies: counts.FailedLogCopies, FailureMessages: counts.FailureMessages, FailureLines: counts.FailureLines,
			}})
		}
		return done, nil
	}

	dry, f := pass(true)
	if f != nil {
		f.erased = nil
		return resultJSON{}, f
	}
	if dryRunOnly {
		return newResult(true, dry), nil
	}
	done, f := pass(false)
	if f != nil {
		return resultJSON{}, f
	}
	return newResult(false, done), nil
}

// report writes a stopped failed-log erasure: the error envelope names the component,
// and stderr lists what the components called before it erased.
func (f *failure) report(stdout, stderr io.Writer, human bool) error {
	e := output.FromGRPC(f.err)
	if f.dryRun {
		e.Message = fmt.Sprintf("%s refused the dry run, so nothing was erased: %s", f.component, e.Message)
		return emit(stdout, stderr, human, e)
	}
	e.Message = fmt.Sprintf("%s failed: %s; the components before it erased their part, and the same command run again finishes the failed-log erasure", f.component, e.Message)
	if len(f.erased) > 0 {
		_, _ = fmt.Fprintf(stderr, "erased before %s failed:\n", f.component)
		for _, c := range f.erased {
			_, _ = fmt.Fprintf(stderr, "  %s: %s\n", c.Component, c.countsJSON)
		}
	}
	return emit(stdout, stderr, human, e)
}

// spec is what sets one erase command apart from the others.
type spec struct {
	use, short, long, example string
	target                    client.FailedLogErasureTarget
	// parse builds the request from the positional arguments, or returns the
	// usage error's message.
	parse func(args []string) (client.FailedLogErasureRequest, string)
}

// newEraseCommand builds one erase command from s.
func newEraseCommand(s spec, cfg *config.Config, stdout, stderr io.Writer) *cobra.Command {
	var (
		reason string
		dryRun bool
		req    client.FailedLogErasureRequest
	)
	cmd := &cobra.Command{
		Use:     s.use,
		Short:   s.short,
		Long:    s.long,
		Example: s.example,
		Annotations: map[string]string{
			"output_schema": outputSchema,
			"exit_codes":    exitCodes,
			"mutating":      "true",
			"not_for_chat":  "true",
		},
		Args: func(cmd *cobra.Command, args []string) error {
			parsed, msg := s.parse(args)
			if msg != "" {
				return emit(stdout, stderr, humanOutput(cmd), output.NewUsageError(msg))
			}
			if strings.TrimSpace(reason) == "" {
				return emit(stdout, stderr, humanOutput(cmd), output.NewUsageError("erase "+string(s.target)+" requires a non-empty --reason"))
			}
			req = parsed
			return nil
		},
		RunE: func(cmd *cobra.Command, _ []string) error {
			req.Target = s.target
			req.Reason = reason
			res, f := run(cmd.Context(), cfg, req, dryRun)
			if f != nil {
				return f.report(stdout, stderr, cfg.Human)
			}
			if cfg.Human {
				verb := "erased"
				if res.DryRun {
					verb = "would erase"
				}
				for _, c := range res.Components {
					if err := output.HumanSuccess(stderr, fmt.Sprintf("%s %s %s", c.Component, verb, c.countsJSON)); err != nil {
						return err
					}
				}
				return output.HumanSuccess(stderr, fmt.Sprintf("total %s %s", verb, res.Total))
			}
			return output.EmitSuccess(stdout, res)
		},
	}
	cmd.Flags().StringVar(&reason, "reason", "", "why the failed-log erasure is done, such as the ticket of the deletion request; required, and each component logs it")
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "only print what each component would erase, and erase nothing")
	cmd.SilenceErrors = true
	cmd.SilenceUsage = true
	return cmd
}
