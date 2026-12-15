// Package policy holds the customer's policy file: the second set of rules
// the worker checks every recipe against, which the customer keeps in its own
// cluster and continuo's side cannot change. For each secret role, the file
// lists the image repositories that may receive the role and the commands
// each of them may run. It is an allow list: a role the file does not name
// goes to no container, an image passes only where an entry of the role lists
// its repository, and a command only where its first words are the words of
// a command that entry lists. The file speaks only of roles, images and
// commands, so the worker still knows nothing of dbt or node kinds.
package policy

import (
	"errors"
	"fmt"
	"slices"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/worker/domain/imageref"
)

// Entry is one entry of a role in the file: an image repository, written as
// WORKER_ALLOWED_IMAGES writes one (a registry host, a host and a path, or a
// Docker Hub namespace), and the commands an image in it or below it may run
// with the role, each a list of words.
type Entry struct {
	Image    string
	Commands [][]string
}

// File is a policy file that reads: every role a secret role the worker
// knows, every entry an image repository and at least one command, and every
// command at least one word, none of them empty.
type File struct {
	roles map[pkgmodel.SecretRole][]entry
}

// entry is an Entry with its repository read.
type entry struct {
	repo     imageref.Ref
	commands [][]string
}

// New reads the roles of a policy file, refusing a role outside the
// secret_role vocabulary, an entry with no image, an image that is not a
// repository, an entry with no commands, an empty command (which would allow
// every command) and an empty word. The error names the role and the entry,
// counted from 1, of the first fault in the order of the role names. A role
// with no entry, like a role the file does not name, goes to no container.
func New(roles map[string][]Entry) (File, error) {
	names := make([]string, 0, len(roles))
	for name := range roles {
		names = append(names, name)
	}
	slices.Sort(names)
	f := File{roles: make(map[pkgmodel.SecretRole][]entry, len(roles))}
	for _, name := range names {
		role := pkgmodel.SecretRole(name)
		if !role.IsValid() {
			return File{}, fmt.Errorf("role %s is no secret role the worker knows (one of %v)", name, pkgmodel.SecretRoles())
		}
		for i, e := range roles[name] {
			read, err := readEntry(e)
			if err != nil {
				return File{}, fmt.Errorf("role %s, entry %d%s", name, i+1, err)
			}
			f.roles[role] = append(f.roles[role], read)
		}
	}
	return f, nil
}

// readEntry reads e; its error starts where New's message goes on after the
// entry's number.
func readEntry(e Entry) (entry, error) {
	if e.Image == "" {
		return entry{}, errors.New(": no image")
	}
	repo, ok := imageref.ParseRepository(e.Image)
	if !ok {
		return entry{}, fmt.Errorf(": the image %q is not a repository: expected a registry host, a host and a path, or a Docker Hub namespace, with no tag or digest", e.Image)
	}
	if len(e.Commands) == 0 {
		return entry{}, fmt.Errorf(" (%s): no commands", e.Image)
	}
	for i, words := range e.Commands {
		if len(words) == 0 {
			return entry{}, fmt.Errorf(" (%s): command %d is empty, which would allow every command", e.Image, i+1)
		}
		if slices.Contains(words, "") {
			return entry{}, fmt.Errorf(" (%s): command %d has an empty word", e.Image, i+1)
		}
	}
	return entry{repo: repo, commands: slices.Clone(e.Commands)}, nil
}

// Verdict is what the file says of a role, an image and a command.
type Verdict int

const (
	// Allowed: an entry of the role lists the image's repository and the
	// command.
	Allowed Verdict = iota
	// ImageNotListed: the file names no such role, or no entry of the role
	// lists the image's repository.
	ImageNotListed
	// CommandNotListed: entries of the role list the image's repository, but
	// none of them lists the command.
	CommandNotListed
)

// Allows says whether the role may go to the image to run command, the
// command the image runs once its wrappers are read (Command). An image that
// is not a reference passes no entry.
func (f File) Allows(role pkgmodel.SecretRole, image string, command []string) Verdict {
	ref, ok := imageref.Parse(image)
	if !ok {
		return ImageNotListed
	}
	verdict := ImageNotListed
	for _, e := range f.roles[role] {
		if !ref.Under(e.repo) {
			continue
		}
		verdict = CommandNotListed
		if slices.ContainsFunc(e.commands, func(words []string) bool { return startsWith(command, words) }) {
			return Allowed
		}
	}
	return verdict
}

// startsWith reports whether the first words of command are words.
func startsWith(command, words []string) bool {
	return len(command) >= len(words) && slices.Equal(command[:len(words)], words)
}

// Command returns the command argv runs once its wrappers are read: while its
// first word is one of the wrappers' paths, the words after that wrapper's
// first separator (recipe.WrappedCommand, the split continuo-dbt makes
// itself). It reports false when there is no command to check: argv is
// empty, or a wrapper has no separator or nothing after it.
func Command(argv, wrappers []string) ([]string, bool) {
	for len(argv) > 0 && slices.Contains(wrappers, argv[0]) {
		_, command, ok := recipe.WrappedCommand(argv[1:])
		if !ok {
			return nil, false
		}
		argv = command
	}
	if len(argv) == 0 {
		return nil, false
	}
	return argv, true
}
