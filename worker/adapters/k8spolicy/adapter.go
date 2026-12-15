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

// noFile is what the worker logs while it has no policy file.
const noFile = "The worker has no policy file; it refuses every Run as not ready until it has one"

// fileYAML is the policy file as YAML writes it.
type fileYAML struct {
	Roles *map[string][]entryYAML `yaml:"roles"`
}

// entryYAML is one entry of a role.
type entryYAML struct {
	Image    string     `yaml:"image"`
	Commands [][]string `yaml:"commands"`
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
	roles := make(map[string][]policy.Entry, len(*f.Roles))
	for role, entries := range *f.Roles {
		roles[role] = []policy.Entry{}
		for _, e := range entries {
			roles[role] = append(roles[role], policy.Entry{Image: e.Image, Commands: e.Commands})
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

// Watch lists and watches the ConfigMap until ctx ends, and returns once the
// first list has been read, so Current answers from then on. It fails when
// ctx ends first, or when the first list is not read within listWait,
// naming the grants the worker's Role must give.
func (w *Watcher) Watch(ctx context.Context) error {
	factory := informers.NewSharedInformerFactoryWithOptions(w.client, 0, informers.WithNamespace(w.namespace),
		informers.WithTweakListOptions(func(o *metav1.ListOptions) {
			o.FieldSelector = fields.OneTermEqualSelector("metadata.name", w.name).String()
		}))
	informer := factory.Core().V1().ConfigMaps().Informer()
	if _, err := informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    func(obj any) { w.read(obj) },
		UpdateFunc: func(_, obj any) { w.read(obj) },
		DeleteFunc: func(any) { w.read(nil) },
	}); err != nil {
		return fmt.Errorf("watch the policy ConfigMap %s: %w", w.name, err)
	}
	factory.Start(ctx.Done())
	listed, cancel := context.WithTimeout(ctx, w.listWait)
	defer cancel()
	if !cache.WaitForCacheSync(listed.Done(), informer.HasSynced) {
		if ctx.Err() != nil {
			return fmt.Errorf("the policy ConfigMap %s was never listed: %w", w.name, ctx.Err())
		}
		return fmt.Errorf("the policy ConfigMap %s in %s was not listed within %s: the worker's Role must allow get, list and watch on it",
			w.name, w.namespace, w.listWait)
	}
	if _, err := w.Current(); err != nil {
		w.logger.Warn(noFile, "problem", err.Error())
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
		w.logger.Warn(noFile, "problem", err.Error())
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
		return policy.File{}, &ports.PolicyError{Source: w.source()}
	}
	data, ok := cm.Data[Key]
	if !ok {
		return policy.File{}, &ports.PolicyError{Source: w.source(), Err: fmt.Errorf("the ConfigMap has no key %s", Key)}
	}
	file, err := Parse([]byte(data))
	if err != nil {
		return policy.File{}, &ports.PolicyError{Source: w.source(), Err: err}
	}
	return file, nil
}

// source says where the watcher reads the file from, as a PolicyError names
// it.
func (w *Watcher) source() string { return source(w.name) }

// source is where the file of the ConfigMap of the name is read from.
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
