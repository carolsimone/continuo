package main

import (
	"archive/tar"
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
)

// compiledCodeUnwritten is the failure_reason the archive step names on the
// termination message when it cannot write the archive.
const compiledCodeUnwritten = pkgmodel.FailureReasonCompiledCodeUnwritten

// compiledFile is one node's compiled code: the member name it is stored
// under and its text.
type compiledFile struct {
	name string
	body []byte
}

// removeEarlierArchive removes the archive at archivePath that an earlier run
// wrote, before any step, so the file at archivePath is only ever the archive
// of the manifest the last command wrote: a run that fails at any step leaves
// none. A place that holds anything but a regular file is refused, and so is
// a file it cannot remove.
func removeEarlierArchive(archivePath string) error {
	info, err := os.Lstat(archivePath)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return nil
	case err != nil:
		return refusal{compiledCodeUnwritten, fmt.Sprintf("cannot read the place of the compiled code archive %s: %v", archivePath, err)}
	case !info.Mode().IsRegular():
		return refusal{compiledCodeUnwritten, fmt.Sprintf("the place of the compiled code archive %s is no file", archivePath)}
	}
	if err := os.Remove(archivePath); err != nil {
		return refusal{compiledCodeUnwritten, fmt.Sprintf("cannot remove the earlier compiled code archive %s: %v", archivePath, err)}
	}
	return nil
}

// writeCompiledCode writes the compiled code of every node of the manifest at
// manifestPath into the archive at archivePath (compiledFiles,
// writeArchive), refused as compiled_code_unwritten when either step fails.
func writeCompiledCode(manifestPath, archivePath string) error {
	raw, err := os.ReadFile(manifestPath) //nolint:gosec // G304: the manifest dbt wrote, as execution-controller names it
	if err != nil {
		return refusal{compiledCodeUnwritten, fmt.Sprintf("cannot read the manifest %s: %v", manifestPath, err)}
	}
	files, err := compiledFiles(raw)
	if err != nil {
		return refusal{compiledCodeUnwritten, err.Error()}
	}
	if err := writeArchive(archivePath, files); err != nil {
		return refusal{compiledCodeUnwritten, fmt.Sprintf("cannot write the compiled code archive %s: %v", archivePath, err)}
	}
	logger.Info("wrote the compiled code archive", "archive", archivePath, "nodes", len(files))
	return nil
}

// compiledFiles is the compiled code of each node of the manifest manifest
// holds that has any, sorted by name: <unique_id>.sql, or <unique_id>.py for a
// node whose language is python, holding the node's compiled_code, the text
// dbt writes to the node's file under its target path's compiled/ folder. A
// node without compiled code (a seed), or that is no object, has none. It
// fails on a manifest that is no JSON object (null included), whose nodes are
// no object, or that names a node whose unique_id cannot name a file
// (usableUniqueID).
func compiledFiles(manifest []byte) ([]compiledFile, error) {
	var doc map[string]json.RawMessage
	if err := json.Unmarshal(manifest, &doc); err != nil {
		return nil, fmt.Errorf("cannot read the compiled code of the manifest's nodes: %w", err)
	}
	if doc == nil {
		return nil, errors.New("cannot read the compiled code of the manifest's nodes: the manifest is null")
	}
	var nodes map[string]json.RawMessage
	if raw, ok := doc["nodes"]; ok {
		if err := json.Unmarshal(raw, &nodes); err != nil {
			return nil, fmt.Errorf("cannot read the compiled code of the manifest's nodes: its nodes are no object: %w", err)
		}
	}
	files := make([]compiledFile, 0, len(nodes))
	for uniqueID, raw := range nodes {
		var node struct {
			CompiledCode json.RawMessage `json:"compiled_code"`
			Language     json.RawMessage `json:"language"`
		}
		if json.Unmarshal(raw, &node) != nil {
			continue
		}
		var code, language string
		if json.Unmarshal(node.CompiledCode, &code) != nil || code == "" {
			continue
		}
		if !usableUniqueID(uniqueID) {
			return nil, fmt.Errorf("the manifest names a node %q whose unique_id cannot name a file", uniqueID)
		}
		extension := ".sql"
		if json.Unmarshal(node.Language, &language) == nil && language == "python" {
			extension = ".py"
		}
		files = append(files, compiledFile{name: uniqueID + extension, body: []byte(code)})
	}
	slices.SortFunc(files, func(a, b compiledFile) int { return strings.Compare(a.name, b.name) })
	return files, nil
}

// usableUniqueID reports whether uniqueID can name a file: it is not empty
// and holds no "/" and no control character below the space.
func usableUniqueID(uniqueID string) bool {
	return uniqueID != "" && !strings.ContainsFunc(uniqueID, func(r rune) bool { return r == '/' || r < ' ' })
}

// writeArchive writes files, in their order, as the tar archive at path,
// readable by every user, since the worker's stage-out step reads it as
// another user: each a regular file of mode 0644, owned by no user, with no
// time, so the same files give the same bytes. The archive is written beside
// path and moved there once whole, so a failure leaves no archive.
func writeArchive(path string, files []compiledFile) (err error) {
	tmp, err := os.CreateTemp(filepath.Dir(path), ".compiled-code-*")
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			_ = tmp.Close()
			_ = os.Remove(tmp.Name())
		}
	}()
	buffered := bufio.NewWriter(tmp)
	tw := tar.NewWriter(buffered)
	for _, f := range files {
		h := &tar.Header{Name: f.name, Typeflag: tar.TypeReg, Mode: 0o644, Size: int64(len(f.body)), ModTime: time.Unix(0, 0)}
		if err := tw.WriteHeader(h); err != nil {
			return err
		}
		if _, err := tw.Write(f.body); err != nil {
			return err
		}
	}
	if err := tw.Close(); err != nil {
		return err
	}
	if err := buffered.Flush(); err != nil {
		return err
	}
	// The umask may have taken bits away: the stage-out step reads it as another user.
	if err := tmp.Chmod(0o644); err != nil { //nolint:gosec // G302: the worker's stage-out step reads the archive as another user
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), path) //nolint:gosec // G703: path is the archive execution-controller's recipe names
}
