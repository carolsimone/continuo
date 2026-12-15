// Package k8spolicy reads the customer's policy file from its ConfigMap,
// which the worker watches by name through the Kubernetes API (a list and a
// watch with a metadata.name field selector), so a change applies within
// seconds with no restart: the kubelet refreshes a mounted ConfigMap only
// after a minute or more. The worker's Role lets it get, list and watch that
// one ConfigMap and no other.
package k8spolicy

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/carolsimone/continuo/worker/domain/policy"
	"github.com/carolsimone/continuo/worker/service/ports"
	"gopkg.in/yaml.v3"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
)

// Key is the key of the ConfigMap that holds the policy file.
const Key = "policy.yaml"

// listWait is how long Watch waits for the first list of the ConfigMap: the
// API server answers it in a moment, so a list still missing then is one it
// refuses, most likely for a Role that does not allow it.
const listWait = time.Minute

// noFileMessage is what the worker logs while it has no policy file.
const noFileMessage = "The worker has no policy file; it refuses every Run as not ready until it has one"

// fileYAML is the policy file as YAML writes it.
type fileYAML struct {
	Roles *map[string][]*entryYAML `yaml:"roles"`
}

// entryYAML is one entry of a role. Its commands are read node by node
// (words), since decoding them into strings would drop a null word and turn
// a number into a word.
type entryYAML struct {
	Image    string      `yaml:"image"`
	Commands []yaml.Node `yaml:"commands"`
}

// words reads the commands of an entry: each a list of words, each word a
// string. A null, a number or any other value where a word or a command
// belongs makes the file unreadable, as an empty word does, so no word the
// operator wrote is silently left out of a command.
func (e entryYAML) words() ([][]string, error) {
	out := make([][]string, 0, len(e.Commands))
	for i, command := range e.Commands {
		if command.Kind != yaml.SequenceNode {
			return nil, fmt.Errorf("image %s: command %d is a command that is no list of words", e.Image, i+1)
		}
		words := make([]string, 0, len(command.Content))
		for _, word := range command.Content {
			if word.Kind != yaml.ScalarNode || word.ShortTag() != "!!str" {
				return nil, fmt.Errorf("image %s: command %d has a word that is no string (line %d)", e.Image, i+1, word.Line)
			}
			words = append(words, word.Value)
		}
		out = append(out, words)
	}
	return out, nil
}

// Parse reads a policy file: one YAML document whose only key, roles, maps
// each secret role to its entries, each an image and its commands
// (policy.New). It reads strictly: an empty file, a file with no roles, an
// unknown key, a key given twice, a value of another shape and a second
// document make it unreadable, and so does every fault policy.New refuses.
func Parse(data []byte) (policy.File, error) {
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	var f fileYAML
	if err := dec.Decode(&f); err != nil {
		if errors.Is(err, io.EOF) {
			return policy.File{}, errors.New("the file is empty")
		}
		return policy.File{}, err
	}
	if err := dec.Decode(new(any)); !errors.Is(err, io.EOF) {
		return policy.File{}, errors.New("the file holds more than one document")
	}
	if f.Roles == nil {
		return policy.File{}, errors.New("the file has no roles")
	}
	names := make([]string, 0, len(*f.Roles))
	for role := range *f.Roles {
		names = append(names, role)
	}
	slices.Sort(names)
	roles := make(map[string][]policy.Entry, len(*f.Roles))
	for _, role := range names {
		roles[role] = []policy.Entry{}
		for i, e := range (*f.Roles)[role] {
			if e == nil {
				return policy.File{}, fmt.Errorf("role %s, entry %d: an entry that is no mapping", role, i+1)
			}
			commands, err := e.words()
			if err != nil {
				return policy.File{}, fmt.Errorf("role %s, %w", role, err)
			}
			roles[role] = append(roles[role], policy.Entry{Image: e.Image, Commands: commands})
		}
	}
	return policy.New(roles)
}

// Watcher is the policy file as the worker last read it from its ConfigMap.
type Watcher struct {
	client    kubernetes.Interface
	namespace string
	name      string
	logger    *slog.Logger

	// listWait is how long Watch waits for the first list of the ConfigMap.
	listWait time.Duration

	mu      sync.Mutex
	file    policy.File
	err     error
	changed chan struct{}
}

var _ ports.Policy = (*Watcher)(nil)

// New returns the watcher of the ConfigMap of the name in the namespace,
// which holds no file until Watch has read it.
func New(client kubernetes.Interface, namespace, name string, logger *slog.Logger) *Watcher {
	return &Watcher{client: client, namespace: namespace, name: name, logger: logger, listWait: listWait, changed: make(chan struct{}, 1),
		err: &ports.PolicyError{Source: source(name)}}
}

// Watch lists and watches the ConfigMap until ctx ends, and returns once its
// handler has read the first list, so Current answers with its file from
// then on. It fails when
// ctx ends first, or when the first list is not read within listWait,
// naming the grants the worker's Role must give.
func (w *Watcher) Watch(ctx context.Context) error {
	factory := informers.NewSharedInformerFactoryWithOptions(w.client, 0, informers.WithNamespace(w.namespace),
		informers.WithTweakListOptions(func(o *metav1.ListOptions) {
			o.FieldSelector = fields.OneTermEqualSelector("metadata.name", w.name).String()
		}))
	informer := factory.Core().V1().ConfigMaps().Informer()
	handled, err := informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    func(obj any) { w.read(obj) },
		UpdateFunc: func(_, obj any) { w.read(obj) },
		DeleteFunc: func(any) { w.read(nil) },
	})
	if err != nil {
		return fmt.Errorf("watch the policy ConfigMap %s: %w", w.name, err)
	}
	factory.Start(ctx.Done())
	listed, cancel := context.WithTimeout(ctx, w.listWait)
	defer cancel()
	// The handler's own HasSynced, not the informer's: it is true once the
	// handler has read the first list, so Current answers with its file.
	if !cache.WaitForCacheSync(listed.Done(), handled.HasSynced) {
		if ctx.Err() != nil {
			return fmt.Errorf("the policy ConfigMap %s was never listed: %w", w.name, ctx.Err())
		}
		return fmt.Errorf("the policy ConfigMap %s in %s was not listed within %s: the worker's Role must allow get, list and watch on it",
			w.name, w.namespace, w.listWait)
	}
	if _, err := w.Current(); err != nil {
		w.logger.Warn(noFileMessage, "problem", err.Error())
	}
	return nil
}

// read takes the file obj, the ConfigMap as the watch delivers it, holds; nil
// is a deleted ConfigMap. It logs each change of whether the worker has a
// file, and signals Changed.
func (w *Watcher) read(obj any) {
	cm, _ := obj.(*corev1.ConfigMap)
	file, err := w.fileOf(cm)
	w.mu.Lock()
	had := w.err == nil
	w.file, w.err = file, err
	w.mu.Unlock()
	switch {
	case err != nil:
		w.logger.Warn(noFileMessage, "problem", err.Error())
	case !had:
		w.logger.Info("The worker read its policy file; it takes Runs again", "config_map", w.name)
	default:
		w.logger.Info("The worker read a change of its policy file", "config_map", w.name)
	}
	select {
	case w.changed <- struct{}{}:
	default:
	}
}

// fileOf reads the policy file cm holds, or says why there is none: cm is
// nil (the ConfigMap is missing), lacks the key Key, or holds a file Parse
// cannot read.
func (w *Watcher) fileOf(cm *corev1.ConfigMap) (policy.File, error) {
	if cm == nil {
		return policy.File{}, &ports.PolicyError{Source: source(w.name)}
	}
	data, ok := cm.Data[Key]
	if !ok {
		return policy.File{}, &ports.PolicyError{Source: source(w.name), Err: fmt.Errorf("the ConfigMap has no key %s", Key)}
	}
	file, err := Parse([]byte(data))
	if err != nil {
		return policy.File{}, &ports.PolicyError{Source: source(w.name), Err: err}
	}
	return file, nil
}

// source is where the file of the ConfigMap of the name is read from, as a
// PolicyError names it.
func source(name string) string { return "ConfigMap " + name + ", key " + Key }

// Current returns the file as last read, or a *ports.PolicyError that says
// why the worker has none.
func (w *Watcher) Current() (policy.File, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.file, w.err
}

// Changed receives a value after Current changes, at most one waiting.
func (w *Watcher) Changed() <-chan struct{} { return w.changed }
