package handlers_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/streams"
	"github.com/carolsimone/continuo/release-controller/domain/release"
	"github.com/carolsimone/continuo/release-controller/domain/releasecheck"
	"github.com/carolsimone/continuo/release-controller/service/handlers"
)

// tableCheckNode is a dbt model of project, in a schema named after it, whose
// compiled SQL its project's release relFor(project) keeps.
func tableCheckNode(id, project, table, hash string, ups ...string) release.Node {
	return release.Node{
		UniqueID: id, ProjectName: project, NodeType: "dbt-model", SchemaName: project, TableName: table,
		ContentHash: hash, UpstreamUniqueIDs: ups,
		ManifestUniqueID: "model." + id, ManifestReleaseID: "rel-" + project,
	}
}

// threeProjectChain is a chain across three projects, with core's table_c
// changed against production:
//
//	OTHER          FINANCE                 CORE
//	table_xx ──> table_b ──┐
//	             table_a ──┴──> table_c (changed)
func threeProjectChain(tableCHash string) release.Topology {
	return release.Topology{
		tableCheckNode("other.table_xx", "other", "table_xx", "h-xx"),
		tableCheckNode("finance.table_a", "finance", "table_a", "h-a"),
		tableCheckNode("finance.table_b", "finance", "table_b", "h-b", "other.table_xx"),
		tableCheckNode("core.table_c", "core", "table_c", tableCHash, "finance.table_a", "finance.table_b"),
	}
}

// parsedThreeProjectChain drives core's release rTC through its parse, with
// production holding the picture before table_c changed.
func parsedThreeProjectChain(t *testing.T) (*handlers.Deps, *fakeStore) {
	t.Helper()
	deps, store := seedToParsing(t, "rTC", map[string]string{"core": "sha-core"})
	seedProd(t, deps, store, "prev", threeProjectChain("h-c-old"), time.Unix(50, 0).UTC())
	require.NoError(t, handlers.HandleParsedManifest(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID: "rTC", Status: "ok", TopologyRef: putTopology(t, deps, "rTC", threeProjectChain("h-c-new")),
	}))
	return deps, store
}

// answer is the table check result for rTC in which production lacks the
// tables of missing and holds every other table it was asked about.
func answer(missing ...string) handlers.HandleTableCheckResultInput {
	lacks := map[string]bool{}
	for _, m := range missing {
		lacks[m] = true
	}
	table := func(schema, name string) handlers.TableAnswer {
		return handlers.TableAnswer{Schema: schema, Name: name, Present: !lacks[schema+"."+name]}
	}
	return handlers.HandleTableCheckResultInput{
		ReleaseID: "rTC",
		Status:    "ok",
		Projects: []handlers.ProjectTableCheck{
			{Project: "finance", Status: "ok", AttemptID: "8b0e6f7c-2f3a-4d6e-9b1a-0c5d7e3f4a21", Tables: []handlers.TableAnswer{table("finance", "table_a"), table("finance", "table_b")}},
			{Project: "other", Status: "ok", Tables: []handlers.TableAnswer{table("other", "table_xx")}},
		},
	}
}

// A parsed release that may build tables from their production shape asks
// each owning project's login first: the check waits in checking_tables, and
// table.check.requested:v1 names every table above the rebuilt node, grouped
// by project. Nothing is planned yet.
func TestHandleParsedManifest_AsksProductionWhichTablesItHoldsBeforeItPlans(t *testing.T) {
	_, store := parsedThreeProjectChain(t)

	r, err := store.GetRelease("rTC")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusCheckingTables, r.Status())
	assert.False(t, r.CandidateTopologyRef().IsZero(), "the check keeps its topology for the table check's result")
	assert.Nil(t, lastEntryOn(store, streams.ValidationRequestedV1), "the plan waits for the answer")

	entry := lastEntryOn(store, streams.TableCheckRequestedV1)
	require.NotNil(t, entry)
	assert.JSONEq(t, `{
		"release_id": "rTC",
		"project": "core",
		"fix": false,
		"projects": [
			{"project_name": "finance", "tables": [
				{"unique_id": "finance.table_a", "schema_name": "finance", "table_name": "table_a"},
				{"unique_id": "finance.table_b", "schema_name": "finance", "table_name": "table_b"}]},
			{"project_name": "other", "tables": [
				{"unique_id": "other.table_xx", "schema_name": "other", "table_name": "table_xx"}]}
		]
	}`, string(entry.Payload))
}

// Production holds every table: the check plans as if nothing was asked,
// copying only what the rebuilt node reads, and keeps the empty answer.
func TestHandleTableCheckResult_NothingMissingCopiesWhatTheRebuiltNodeReads(t *testing.T) {
	deps, store := parsedThreeProjectChain(t)

	require.NoError(t, handlers.HandleTableCheckResult(context.Background(), deps, answer()))

	r, err := store.GetRelease("rTC")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusValidating, r.Status())
	attempts := map[string]string{}
	for _, n := range r.PerNodeResults() {
		if n.Stage == "table_check" {
			attempts[n.NodeID] = n.AttemptID
		}
	}
	assert.Equal(t, map[string]string{"finance": "8b0e6f7c-2f3a-4d6e-9b1a-0c5d7e3f4a21", "other": ""}, attempts, "the project's result names the attempt whose log the customer's bucket holds")
	assert.Equal(t, []string{}, r.MissingProductionTables())
	byID := indexNodesByUniqueID(t, decodeValidationRequestedNodes(t, store))
	assert.Len(t, byID, 3)
	assert.Equal(t, string(pkg_model.ValidationOpBuildFromProd), byID["finance.table_a"]["validation_op"])
	assert.Equal(t, string(pkg_model.ValidationOpBuildFromProd), byID["finance.table_b"]["validation_op"])
	assert.Equal(t, string(pkg_model.ValidationOpBuildFromSQL), byID["core.table_c"]["validation_op"])
}

// Production has no table_b. The check builds table_b from its own
// code with finance's login, after copying table_xx with other's, and copies
// table_a; core's table_c waits for both.
func TestHandleTableCheckResult_BuildsFromItsCodeATableProductionLacks(t *testing.T) {
	deps, store := parsedThreeProjectChain(t)

	require.NoError(t, handlers.HandleTableCheckResult(context.Background(), deps, answer("finance.table_b")))

	r, err := store.GetRelease("rTC")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusValidating, r.Status())
	assert.Equal(t, []string{"finance.table_b"}, r.MissingProductionTables())
	assert.Equal(t, []string{"core.table_c", "finance.table_a", "finance.table_b", "other.table_xx"}, r.ValidationNodeIDs())

	byID := indexNodesByUniqueID(t, decodeValidationRequestedNodes(t, store))
	b := byID["finance.table_b"]
	assert.Equal(t, string(pkg_model.ValidationOpBuildFromSQL), b["validation_op"])
	assert.Equal(t, "finance", b["project_name"], "finance's login builds its own table")
	assert.Equal(t, "s3://continuo/tenants/default/projects/finance/rel-finance/compiled/model.finance.table_b.sql", b["candidate_artifact_uri"],
		"its code is its live release's compiled SQL")
	assert.Equal(t, []any{"other.table_xx"}, b["upstream_node_ids"])
	assert.Equal(t, []any{[]any{"other", "table_xx"}}, b["candidate_tables"])
	assert.Nil(t, b["changed_by_fix"])
	assert.Equal(t, string(pkg_model.ValidationOpBuildFromProd), byID["other.table_xx"]["validation_op"])
	assert.Equal(t, string(pkg_model.ValidationOpBuildFromProd), byID["finance.table_a"]["validation_op"])
	assert.Equal(t, []any{"finance.table_a", "finance.table_b"}, byID["core.table_c"]["upstream_node_ids"])
}

// A table check Job that could not answer leaves the check unplanned: the
// release is rejected production_tables_not_checked, which no change to its
// code fixes, with the Job's message.
func TestHandleTableCheckResult_AFailedTableCheckRejectsTheRelease(t *testing.T) {
	deps, store := parsedThreeProjectChain(t)
	in := answer()
	in.Status = "failed"
	in.Projects[1] = handlers.ProjectTableCheck{Project: "other", Status: "failed", ErrorDetail: "warehouse_unreachable: connection refused"}

	require.NoError(t, handlers.HandleTableCheckResult(context.Background(), deps, in))

	r, err := store.GetRelease("rTC")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusRejected, r.Status())
	assert.Equal(t, string(pkg_model.RejectReasonProductionTablesNotChecked), r.FailReason())
	assert.Equal(t, "Could not learn which tables production holds: the table check of other (warehouse_unreachable: connection refused) failed.", r.FailDetail())
	assert.Nil(t, r.MissingProductionTables())
	assert.Nil(t, lastEntryOn(store, streams.ValidationRequestedV1))
	assert.NotNil(t, lastEntryOn(store, streams.ReleaseRejectedV1))
	assert.False(t, pkg_model.RejectReasonProductionTablesNotChecked.Healable())
}

// The worker refused the recipe of a table check Job by a rule of its own
// settings: the release is rejected recipe_refused with the worker's sentence.
func TestHandleTableCheckResult_ARefusedRecipeRejectsRecipeRefused(t *testing.T) {
	deps, store := parsedThreeProjectChain(t)
	in := answer()
	in.Status = "failed"
	in.RecipeRefused = true
	in.ErrorDetail = "project other maps no warehouse role"
	in.Projects[1] = handlers.ProjectTableCheck{Project: "other", Status: "failed"}

	require.NoError(t, handlers.HandleTableCheckResult(context.Background(), deps, in))

	r, err := store.GetRelease("rTC")
	require.NoError(t, err)
	assert.Equal(t, string(pkg_model.RejectReasonRecipeRefused), r.FailReason())
	assert.Equal(t, "project other maps no warehouse role", r.FailDetail())
}

// A result for a check that is no longer waiting for one (a redelivery after
// the check went on) changes nothing.
func TestHandleTableCheckResult_IgnoresAResultForACheckNotWaitingForOne(t *testing.T) {
	deps, store := parsedThreeProjectChain(t)
	require.NoError(t, handlers.HandleTableCheckResult(context.Background(), deps, answer()))
	before := len(outboxEntries(store))

	require.NoError(t, handlers.HandleTableCheckResult(context.Background(), deps, answer("finance.table_b")))

	r, err := store.GetRelease("rTC")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusValidating, r.Status())
	assert.Equal(t, []string{}, r.MissingProductionTables())
	assert.Len(t, outboxEntries(store), before)
	require.NoError(t, handlers.HandleTableCheckResult(context.Background(), deps, handlers.HandleTableCheckResultInput{ReleaseID: "unknown", Status: "ok"}))
}

// A seed production lacks is built from its code like any table: the check
// goes to the seed-build leg, and the validation request that follows plans
// from the stored answer, building the model that reads the seed from its code.
func TestHandleTableCheckResult_AMissingSeedIsBuiltByTheSeedBuildLeg(t *testing.T) {
	deps, store := seedToParsing(t, "rTC", map[string]string{"core": "sha-core"})
	topo := func(hash string) release.Topology {
		seed := tableCheckNode("finance.seed_fx", "finance", "seed_fx", "h-s")
		seed.NodeType = "dbt-seed"
		return release.Topology{
			seed,
			tableCheckNode("finance.fx_rates_latest", "finance", "fx_rates_latest", "h-l", "finance.seed_fx"),
			tableCheckNode("core.daily", "core", "daily", hash, "finance.fx_rates_latest"),
		}
	}
	seedProd(t, deps, store, "prev", topo("h-old"), time.Unix(50, 0).UTC())
	require.NoError(t, handlers.HandleParsedManifest(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID: "rTC", Status: "ok", TopologyRef: putTopology(t, deps, "rTC", topo("h-new")),
	}))

	require.NoError(t, handlers.HandleTableCheckResult(context.Background(), deps, handlers.HandleTableCheckResultInput{
		ReleaseID: "rTC", Status: "ok",
		Projects: []handlers.ProjectTableCheck{{Project: "finance", Status: "ok", Tables: []handlers.TableAnswer{
			{Schema: "finance", Name: "fx_rates_latest", Present: false},
			{Schema: "finance", Name: "seed_fx", Present: false},
		}}},
	}))

	r, err := store.GetRelease("rTC")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusSeedBuilding, r.Status())
	seedEntry := lastEntryOn(store, streams.SeedBuildRequestedV1)
	require.NotNil(t, seedEntry)
	var seedBuild struct {
		Seeds []string `json:"seed_ids_in_order"`
	}
	require.NoError(t, json.Unmarshal(seedEntry.Payload, &seedBuild))
	assert.Equal(t, []string{"finance.seed_fx"}, seedBuild.Seeds)

	require.NoError(t, handlers.HandleSeedBuildResult(context.Background(), deps, handlers.HandleSeedBuildResultInput{
		ReleaseID: "rTC", Status: "ok", PerNode: []handlers.NodeResult{{NodeID: "finance.seed_fx", Status: "ok"}},
	}))
	byID := indexNodesByUniqueID(t, decodeValidationRequestedNodes(t, store))
	assert.Len(t, byID, 3, "the built seed is checked in the validation leg")
	assert.Equal(t, string(pkg_model.ValidationOpCheckSeed), byID["finance.seed_fx"]["validation_op"])
	assert.Equal(t, "", byID["finance.seed_fx"]["candidate_artifact_uri"],
		"a seed of a project this check did not compile has no seed check file: its check confirms only that its table is empty")
	assert.Equal(t, string(pkg_model.ValidationOpBuildFromSQL), byID["finance.fx_rates_latest"]["validation_op"])
	assert.Equal(t, string(pkg_model.ValidationOpBuildFromSQL), byID["core.daily"]["validation_op"])
}

// parseHoldingEveryTable runs HandleParsedManifest and, when the check then
// asks production which tables it holds, answers that production holds every
// one of them, the production the tests of the other legs assume.
func parseHoldingEveryTable(ctx context.Context, d *handlers.Deps, in handlers.HandleParsedManifestInput) error {
	if err := handlers.HandleParsedManifest(ctx, d, in); err != nil {
		return err
	}
	return answerTableCheck(ctx, d, in.ReleaseID)
}

// answerTableCheck answers the release's table check request, when it sent
// one, with every table asked about present except those of missing
// ("<schema>.<table>").
func answerTableCheck(ctx context.Context, d *handlers.Deps, releaseID string, missing ...string) error {
	lacks := map[string]bool{}
	for _, m := range missing {
		lacks[m] = true
	}
	store := d.NewUoW().(*fakeUoW).outbox.store
	entry := lastEntryOn(store, streams.TableCheckRequestedV1)
	if entry == nil {
		return nil
	}
	var req struct {
		ReleaseID string `json:"release_id"`
		Projects  []struct {
			ProjectName string `json:"project_name"`
			Tables      []struct {
				SchemaName string `json:"schema_name"`
				TableName  string `json:"table_name"`
			} `json:"tables"`
		} `json:"projects"`
	}
	if err := json.Unmarshal(entry.Payload, &req); err != nil || req.ReleaseID != releaseID {
		return err
	}
	in := handlers.HandleTableCheckResultInput{ReleaseID: releaseID, Status: "ok"}
	for _, p := range req.Projects {
		check := handlers.ProjectTableCheck{Project: p.ProjectName, Status: "ok"}
		for _, tb := range p.Tables {
			check.Tables = append(check.Tables, handlers.TableAnswer{
				Schema: tb.SchemaName, Name: tb.TableName, Present: !lacks[tb.SchemaName+"."+tb.TableName],
			})
		}
		in.Projects = append(in.Projects, check)
	}
	return handlers.HandleTableCheckResult(ctx, d, in)
}

// A table production lacks, built from its own unchanged code, that fails
// does not fail on the release's code: the release is rejected
// upstream_build_from_prod_failed, which remediation does not try to fix, and
// the detail says production has no table for it.
func TestHandleValidationResult_AMissingUpstreamThatFailsIsNotTheReleasesCode(t *testing.T) {
	deps, store := parsedThreeProjectChain(t)
	require.NoError(t, handlers.HandleTableCheckResult(context.Background(), deps, answer("finance.table_b")))
	seedValidationNodes(t, deps, "rTC", []handlers.NodeResult{
		{NodeID: "other.table_xx", Status: "ok"},
		{NodeID: "finance.table_a", Status: "ok"},
		{NodeID: "finance.table_b", Status: "failed"},
		{NodeID: "core.table_c", Status: "skipped"},
	})

	require.NoError(t, handlers.HandleValidationResult(context.Background(), deps, handlers.HandleValidationResultInput{
		ReleaseID: "rTC", AggregateStatus: "failed",
	}))

	r, err := store.GetRelease("rTC")
	require.NoError(t, err)
	assert.Equal(t, string(pkg_model.RejectReasonUpstreamBuildFromProdFailed), r.FailReason())
	assert.Equal(t, "Could not build finance.table_b from its code, and production has no table for it. Run it, then release again.", r.FailDetail())
	assert.Equal(t, []string{"finance.table_b"}, r.FailingNodes())
}

// A table production lacks whose own upstream is absent from the candidate
// topology cannot be built from its code: the release is rejected
// unbuildable_cross_project_upstream, and the leg that ended is reported as
// the table check, once, not as a second parse.
func TestHandleTableCheckResult_AMissingUpstreamWithAnUnbuildableUpstreamRejects(t *testing.T) {
	deps, store := seedToParsing(t, "rTC", map[string]string{"core": "sha-core"})
	spy := &stageSpy{}
	deps.Telemetry = spy
	topo := func(hash string) release.Topology {
		return release.Topology{
			tableCheckNode("finance.table_b", "finance", "table_b", "h-b", "ghost.table_x"),
			tableCheckNode("core.table_c", "core", "table_c", hash, "finance.table_b"),
		}
	}
	seedProd(t, deps, store, "prev", topo("h-old"), time.Unix(50, 0).UTC())
	require.NoError(t, handlers.HandleParsedManifest(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID: "rTC", Status: "ok", TopologyRef: putTopology(t, deps, "rTC", topo("h-new")),
	}))

	require.NoError(t, answerTableCheck(context.Background(), deps, "rTC", "finance.table_b"))

	r, err := store.GetRelease("rTC")
	require.NoError(t, err)
	assert.Equal(t, string(pkg_model.RejectReasonUnbuildableCrossProjectUpstream), r.FailReason())
	var stages []string
	for _, c := range spy.calls {
		stages = append(stages, c.stage)
	}
	assert.Equal(t, []string{"parsing", "checking_tables"}, stages)
}

// A project's table check Job that ended ok but gave no answer for a table it
// was asked about (it printed no answer it could read) leaves the plan
// unknown: the release is rejected production_tables_not_checked, never
// planned as if production held the table.
func TestHandleTableCheckResult_AnUnansweredTableRejectsTheRelease(t *testing.T) {
	deps, store := parsedThreeProjectChain(t)
	in := answer()
	in.Projects[0].Tables = in.Projects[0].Tables[:1] // finance answers for table_a alone

	require.NoError(t, handlers.HandleTableCheckResult(context.Background(), deps, in))

	r, err := store.GetRelease("rTC")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusRejected, r.Status())
	assert.Equal(t, string(pkg_model.RejectReasonProductionTablesNotChecked), r.FailReason())
	assert.Equal(t, "Could not learn which tables production holds: the table check of finance (no answer for finance.table_b) failed.", r.FailDetail())
	assert.Nil(t, lastEntryOn(store, streams.ValidationRequestedV1))
}

// A check whose plan builds nothing from its production shape asks production
// nothing: it goes from parsing straight to validating.
func TestHandleParsedManifest_ACheckThatCopiesNothingAsksNothing(t *testing.T) {
	deps, store := seedToParsing(t, "rTC", map[string]string{"core": "sha-core"})
	topo := func(hash string) release.Topology {
		return release.Topology{
			tableCheckNode("core.root", "core", "root", hash),
			tableCheckNode("core.below", "core", "below", "h-below", "core.root"),
		}
	}
	seedProd(t, deps, store, "prev", topo("h-old"), time.Unix(50, 0).UTC())

	require.NoError(t, handlers.HandleParsedManifest(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID: "rTC", Status: "ok", TopologyRef: putTopology(t, deps, "rTC", topo("h-new")),
	}))

	r, err := store.GetRelease("rTC")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusValidating, r.Status())
	assert.Nil(t, lastEntryOn(store, streams.TableCheckRequestedV1))
	assert.Nil(t, r.MissingProductionTables(), "no table check answered")
	assert.NotNil(t, lastEntryOn(store, streams.ValidationRequestedV1))
}

// In a fix's release check, only a seed the fix changed runs the fix's code:
// its seed-build entry carries changed_by_fix, so its Job lays the fix's
// overlay and signs in with the releasing project's verify login. A seed of
// another project that production lacks is built with its own project's
// login, from its own code.
func TestHandleTableCheckResult_AFixsSeedBuildMarksOnlyTheSeedsTheFixChanged(t *testing.T) {
	const overlay = "s3://continuo/core/verify-rel-seed-2/source-overlay.tar.gz"
	deps, store := seedToParsingFixWithOverlay(t, "verify-rel-seed-2", map[string]string{"core": "sha-core"}, overlay)
	seed := func(id, project, table, hash string) release.Node {
		n := tableCheckNode(id, project, table, hash)
		n.NodeType = "dbt-seed"
		return n
	}
	topo := func(fxHash string) release.Topology {
		return release.Topology{
			seed("core.seed_fx", "core", "seed_fx", fxHash),
			seed("finance.seed_rates", "finance", "seed_rates", "h-rates"),
			tableCheckNode("core.report", "core", "report", "h-report", "core.seed_fx", "finance.seed_rates"),
		}
	}
	seedProd(t, deps, store, "prev", topo("h-fx-old"), time.Unix(50, 0).UTC())
	require.NoError(t, handlers.HandleParsedManifest(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID: "verify-rel-seed-2", Status: "ok", TopologyRef: putTopology(t, deps, "verify-rel-seed-2", topo("h-fx-new")),
	}))

	require.NoError(t, answerTableCheck(context.Background(), deps, "verify-rel-seed-2", "finance.seed_rates"))

	entry := lastEntryOn(store, streams.SeedBuildRequestedV1)
	require.NotNil(t, entry)
	var payload struct {
		SourceOverlayURI string           `json:"source_overlay_uri"`
		Seeds            []map[string]any `json:"seeds"`
	}
	require.NoError(t, json.Unmarshal(entry.Payload, &payload))
	assert.Equal(t, overlay, payload.SourceOverlayURI)
	bySeed := indexNodesByUniqueID(t, payload.Seeds)
	assert.Equal(t, true, bySeed["core.seed_fx"]["changed_by_fix"])
	assert.Nil(t, bySeed["finance.seed_rates"]["changed_by_fix"], "the fix did not change finance's seed")
	assert.Equal(t, "finance", bySeed["finance.seed_rates"]["project_name"])
}
