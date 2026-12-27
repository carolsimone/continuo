package cliexec

import (
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"regexp"
	"strings"

	"github.com/carolsimone/continuo/agent-chat/service/ports"
)

type describePayload struct {
	Commands []describeCmd `json:"commands"`
}

type describeCmd struct {
	Path       string         `json:"path"`
	Short      string         `json:"short"`
	Long       string         `json:"long"`
	Args       []string       `json:"args"`
	Flags      []describeFlag `json:"flags"`
	Mutating   bool           `json:"mutating"`
	NotForChat bool           `json:"not_for_chat"`
}

type describeFlag struct {
	Name     string `json:"name"`
	Usage    string `json:"usage"`
	Chat     bool   `json:"chat"`
	Repeated bool   `json:"repeated"`
}

// parameterName is the pattern Anthropic's API holds every tool parameter name
// to. One name outside it makes that API refuse the whole request, and the
// catalog goes with every message.
var parameterName = regexp.MustCompile(`^[a-zA-Z0-9_.-]{1,64}$`)

// Catalog implements ports.ToolCatalog from the CLI's self-description.
type Catalog struct {
	tools  []ports.ToolDef
	byName map[string]ports.ToolDef
}

var _ ports.ToolCatalog = (*Catalog)(nil)

// LoadCatalog runs `continuo describe` and builds the catalog from its output.
func LoadCatalog(ctx context.Context, cliPath string) (*Catalog, error) {
	out, err := exec.CommandContext(ctx, cliPath, "describe").Output()
	if err != nil {
		return nil, fmt.Errorf("run %s describe: %w", cliPath, err)
	}
	return NewCatalogFromDescribe(out)
}

// NewCatalogFromDescribe parses a describe JSON document into a tool catalog.
// A tool's parameters are its command's positionals, then the flags describe
// marks "chat" (optional, a list of strings when the flag repeats); no other
// flag reaches the chat. A command describe marks "not_for_chat" is left out,
// and so is `describe` itself: the catalog IS the menu, the model never needs
// to re-read it. A parameter whose name does not match parameterName is an
// error, whatever the provider, so a chat that could answer no message with
// Anthropic does not start.
func NewCatalogFromDescribe(raw []byte) (*Catalog, error) {
	var p describePayload
	if err := json.Unmarshal(raw, &p); err != nil {
		return nil, fmt.Errorf("parse describe output: %w", err)
	}
	c := &Catalog{byName: map[string]ports.ToolDef{}}
	for _, cmd := range p.Commands {
		if cmd.Path == "describe" || cmd.NotForChat {
			continue
		}
		def := ports.ToolDef{
			Name:        strings.ReplaceAll(cmd.Path, " ", "_"),
			Description: cmd.Long,
			Mutating:    cmd.Mutating,
			CLIPath:     strings.Fields(cmd.Path),
		}
		for _, a := range cmd.Args {
			name := strings.Trim(a, "<>[]")
			if !parameterName.MatchString(name) {
				return nil, badParameterName(cmd.Path, a)
			}
			required := strings.HasPrefix(a, "<")
			def.Params = append(def.Params, ports.ToolParam{
				Name:        name,
				Description: name,
				Required:    required,
			})
			def.ParamOrder = append(def.ParamOrder, name)
		}
		for _, f := range cmd.Flags {
			if !f.Chat {
				continue
			}
			if !parameterName.MatchString(f.Name) {
				return nil, badParameterName(cmd.Path, "--"+f.Name)
			}
			def.Params = append(def.Params, ports.ToolParam{
				Name:        f.Name,
				Description: f.Usage,
				Flag:        true,
				Repeated:    f.Repeated,
			})
		}
		c.tools = append(c.tools, def)
		c.byName[def.Name] = def
	}
	return c, nil
}

// badParameterName is the error of an argument or a chat flag of a command
// that gives no valid tool parameter name.
func badParameterName(command, arg string) error {
	return fmt.Errorf("command %q: argument %q gives a tool parameter whose name does not match %s", command, arg, parameterName)
}

func (c *Catalog) Tools() []ports.ToolDef { return c.tools }

func (c *Catalog) Lookup(name string) (ports.ToolDef, bool) {
	d, ok := c.byName[name]
	return d, ok
}
