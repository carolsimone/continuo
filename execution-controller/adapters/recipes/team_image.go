package recipes

import (
	"fmt"
	"os"
	"strings"

	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/events"
)

// dbtTeamImage names the image a dbt project's team containers run: the
// project's repository under the registry prefix DOCKERHUB_USERNAME names when
// set (the chart's global.teamImagePrefix), by digest (<project>@sha256:…)
// when the release named the image's digest, by tag (<project>:<tag>)
// otherwise. A digest names the image's content, which no moved tag changes.
// A digest that is not one is refused for good.
func dbtTeamImage(project, tag, digest string) (string, error) {
	repository := project
	if user := os.Getenv("DOCKERHUB_USERNAME"); user != "" {
		repository = user + "/" + repository
	}
	if err := pkg_model.ValidateImageDigest(digest); err != nil {
		return "", fmt.Errorf("%w: %v (project %s)", events.ErrPermanent, err, project)
	}
	if digest == "" {
		return repository + ":" + tag, nil
	}
	return repository + "@" + digest, nil
}

// pythonTeamImage names the image a Python node's container runs. The
// release's image_tag of a Python project is the image's whole reference
// (registry/repository:tag); with a digest the container runs the repository
// that reference names by digest (registry/repository@sha256:…), whatever tag
// or digest the reference carries. A digest that is not one is refused for
// good.
func pythonTeamImage(ref, digest string) (string, error) {
	if err := pkg_model.ValidateImageDigest(digest); err != nil {
		return "", fmt.Errorf("%w: %v (image %s)", events.ErrPermanent, err, ref)
	}
	if digest == "" {
		return ref, nil
	}
	return imageRepository(ref) + "@" + digest, nil
}

// imageRepository returns ref without its tag or digest. The tag separator is
// searched only in the last path segment, so the port of a registry host
// ("registry.local:5000/name") is not mistaken for one.
func imageRepository(ref string) string {
	if i := strings.Index(ref, "@"); i >= 0 {
		ref = ref[:i]
	}
	lastSlash := strings.LastIndex(ref, "/")
	if i := strings.LastIndex(ref, ":"); i > lastSlash {
		ref = ref[:i]
	}
	return ref
}
