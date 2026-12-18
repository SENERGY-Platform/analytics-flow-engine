/*
 * Copyright 2026 InfAI (CC SES)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package service

import (
	"context"
	"errors"
	"net/http"
	"reflect"
	"testing"

	"github.com/SENERGY-Platform/analytics-flow-engine/lib"
	"github.com/SENERGY-Platform/analytics-flow-engine/lib/access"
	"github.com/SENERGY-Platform/analytics-flow-engine/pkg/config"
	"github.com/SENERGY-Platform/analytics-flow-engine/pkg/util"
	pipe "github.com/SENERGY-Platform/analytics-pipeline/lib"
	permV2 "github.com/SENERGY-Platform/permissions-v2/pkg/client"
)

// The deployed pipeline an operator input reads from: pipeline "pipe-9" with the
// operator "src-op". Correct is "src-op:pipe-9", swapped "pipe-9:src-op".
const (
	sourcePipeline = "pipe-9"
	sourceOperator = "src-op"
	correctRef     = sourceOperator + ":" + sourcePipeline
	swappedRef     = sourcePipeline + ":" + sourceOperator
)

// pipelinePermissions allows every resource but analytics-pipelines, where it allows
// only the listed ids, and records each pipeline question.
type pipelinePermissions struct {
	allowed map[string]bool
	// failOn makes a pipeline question that names this id fail.
	failOn       string
	pipelineAsks [][]string
}

func (p *pipelinePermissions) UserHasExecuteAccess(_ context.Context, resource string, ids []string, _ string) (bool, error) {
	if resource != access.ResourcePipelines {
		return true, nil
	}
	p.pipelineAsks = append(p.pipelineAsks, ids)
	for _, id := range ids {
		if id == p.failOn {
			return false, errors.New("permissions-v2 unreachable")
		}
		if !p.allowed[id] {
			return false, nil
		}
	}
	return true, nil
}

func (p *pipelinePermissions) UserHasPipelinePermission(context.Context, string, permV2.Permission, string) (bool, error) {
	return true, nil
}

// registry answers GetPipeline from byId and records which ids were looked up.
type registry struct {
	*recordingPipelines
	byId   map[string]pipe.Pipeline
	errFor map[string]error
	looked []string
}

func (r *registry) GetPipeline(ctx context.Context, id string, userId string, token string) (pipe.Pipeline, error) {
	r.looked = append(r.looked, id)
	if err := r.errFor[id]; err != nil {
		return pipe.Pipeline{}, err
	}
	if p, ok := r.byId[id]; ok {
		return p, nil
	}
	return r.recordingPipelines.GetPipeline(ctx, id, userId, token)
}

type swapFixture struct {
	engine    *FlowEngine
	driver    *recordingDriver
	stored    *recordingPipelines
	registry  *registry
	perms     *pipelinePermissions
	operators []pipe.Operator
}

func newSwapFixture(handling config.SwappedFilterIdHandling) *swapFixture {
	driver := &recordingDriver{}
	stored := runningPipeline()
	reg := &registry{
		recordingPipelines: stored,
		byId: map[string]pipe.Pipeline{sourcePipeline: {
			Id:        sourcePipeline,
			Operators: []pipe.Operator{{Id: sourceOperator}},
		}},
	}
	perms := &pipelinePermissions{allowed: map[string]bool{sourcePipeline: true, stored.existing.Id: true}}
	engine := engineWith(driver, stored)
	engine.pipelineService = reg
	engine.permissionService = perms
	engine.swappedFilterIdHandling = handling
	return &swapFixture{engine: engine, driver: driver, stored: stored, registry: reg, perms: perms}
}

// readingFrom is a request whose single operator reads the operator inputs filterIds
// names.
func readingFrom(filterIds string) lib.PipelineRequest {
	return lib.PipelineRequest{
		Id:     "3c1f9b42",
		FlowId: "flow-1",
		Nodes: []lib.PipelineNode{{
			NodeId: "op-1",
			Inputs: []lib.NodeInput{{
				FilterType: "operatorId",
				FilterIds:  filterIds,
				TopicName:  "analytics-source",
				Values:     []lib.NodeValue{{Name: "value", Path: "analytics.value"}},
			}},
		}},
	}
}

func filterValuesOf(operators []pipe.Operator) []string {
	var values []string
	for _, operator := range operators {
		for _, topic := range operator.InputTopics {
			values = append(values, topic.FilterValue)
		}
	}
	return values
}

func badRequest(err error) bool {
	return errors.As(err, new(*lib.InputError)) && util.GetStatusCode(err) == http.StatusBadRequest
}

func TestACorrectOperatorInputAsksNothingMoreThanTheAccessCheck(t *testing.T) {
	f := newSwapFixture(config.SwappedFilterIdReject)

	if _, err := f.engine.StartPipeline(context.Background(), readingFrom(correctRef), "user", "token"); err != nil {
		t.Fatalf("StartPipeline: %v", err)
	}
	if want := [][]string{{sourcePipeline}}; !reflect.DeepEqual(f.perms.pipelineAsks, want) {
		t.Errorf("pipeline questions = %v, want only the access check %v", f.perms.pipelineAsks, want)
	}
	if len(f.registry.looked) != 0 {
		t.Errorf("registry asked for %v, want nothing", f.registry.looked)
	}
}

func TestASwappedOperatorInputIsRejectedAsABadRequest(t *testing.T) {
	f := newSwapFixture(config.SwappedFilterIdReject)

	_, err := f.engine.StartPipeline(context.Background(), readingFrom(swappedRef), "user", "token")
	if !badRequest(err) {
		t.Fatalf("err = %v, want a 400", err)
	}
	want := `operator input "pipe-9:src-op" looks like "<pipeline id>:<operator id>"; filterIds expects "<operator id>:<pipeline id>"`
	if err.Error() != want {
		t.Errorf("message = %q, want %q", err.Error(), want)
	}
	if !errors.As(err, new(*SwappedOperatorRefsError)) {
		t.Errorf("err = %#v, want a *SwappedOperatorRefsError, the one 400 whose text the API passes on", err)
	}
	if errors.Is(err, access.ErrDenied) {
		t.Error("a swapped reference must not read as a missing right")
	}
	if len(f.driver.created) != 0 || f.stored.stored != nil {
		t.Errorf("created %v, stored %v; want nothing deployed or stored", f.driver.created, f.stored.stored)
	}
}

func TestSeveralSwappedOperatorInputsAreNamedInOneMessage(t *testing.T) {
	f := newSwapFixture(config.SwappedFilterIdReject)
	f.registry.byId["pipe-7"] = pipe.Pipeline{Id: "pipe-7", Operators: []pipe.Operator{{Id: "other-op"}}}
	f.perms.allowed["pipe-7"] = true

	_, err := f.engine.StartPipeline(context.Background(), readingFrom(swappedRef+", pipe-7:other-op"), "user", "token")
	want := `operator inputs "pipe-9:src-op", "pipe-7:other-op" look like "<pipeline id>:<operator id>"; filterIds expects "<operator id>:<pipeline id>"`
	if !badRequest(err) || err.Error() != want {
		t.Fatalf("err = %v, want a 400 with %q", err, want)
	}
}

func TestASwappedOperatorInputIsCorrectedBeforeItIsStoredAndDeployed(t *testing.T) {
	f := newSwapFixture(config.SwappedFilterIdCorrect)
	request := readingFrom(swappedRef)

	pipeline, err := f.engine.StartPipeline(context.Background(), request, "user", "token")
	if err != nil {
		t.Fatalf("StartPipeline: %v", err)
	}
	want := []string{correctRef}
	if got := filterValuesOf(pipeline.Operators); !reflect.DeepEqual(got, want) {
		t.Errorf("returned filter values = %v, want %v", got, want)
	}
	if f.stored.stored == nil {
		t.Fatal("nothing stored")
	}
	if got := filterValuesOf(f.stored.stored.Operators); !reflect.DeepEqual(got, want) {
		t.Errorf("stored filter values = %v, want %v", got, want)
	}
	if len(f.driver.created) != 1 {
		t.Fatalf("deployments = %d, want 1", len(f.driver.created))
	}
	if got := filterValuesOf(f.driver.created[0]); !reflect.DeepEqual(got, want) {
		t.Errorf("deployed filter values = %v, want %v", got, want)
	}
	if got := request.Nodes[0].Inputs[0].FilterIds; got != swappedRef {
		t.Errorf("caller's request changed to %q, want it as sent", got)
	}
}

// The corrected value passes the ordinary check, not a pass the probe granted.
func TestACorrectedOperatorInputIsAuthorizedAsAnyOther(t *testing.T) {
	f := newSwapFixture(config.SwappedFilterIdCorrect)

	if _, err := f.engine.StartPipeline(context.Background(), readingFrom(swappedRef), "user", "token"); err != nil {
		t.Fatalf("StartPipeline: %v", err)
	}
	// The refused check, the probe, and the check of the corrected value.
	want := [][]string{{sourceOperator}, {sourcePipeline}, {sourcePipeline}}
	if !reflect.DeepEqual(f.perms.pipelineAsks, want) {
		t.Errorf("pipeline questions = %v, want %v", f.perms.pipelineAsks, want)
	}
}

func TestAnUpdateWithASwappedOperatorInputIsCorrected(t *testing.T) {
	f := newSwapFixture(config.SwappedFilterIdCorrect)

	if _, err := f.engine.UpdatePipeline(context.Background(), readingFrom(swappedRef), "owner", "token"); err != nil {
		t.Fatalf("UpdatePipeline: %v", err)
	}
	if f.stored.stored == nil {
		t.Fatal("nothing stored")
	}
	if got, want := filterValuesOf(f.stored.stored.Operators), []string{correctRef}; !reflect.DeepEqual(got, want) {
		t.Errorf("stored filter values = %v, want %v", got, want)
	}
}

// The refusal comes before the running version is stopped.
func TestARejectedUpdateLeavesTheRunningPipelineAlone(t *testing.T) {
	f := newSwapFixture(config.SwappedFilterIdReject)

	_, err := f.engine.UpdatePipeline(context.Background(), readingFrom(swappedRef), "owner", "token")
	if !badRequest(err) {
		t.Fatalf("err = %v, want a 400", err)
	}
	if f.driver.deleteCalls != 0 || len(f.driver.created) != 0 || f.stored.stored != nil {
		t.Errorf("deletes %d, creates %d, stored %v; want nothing", f.driver.deleteCalls, len(f.driver.created), f.stored.stored)
	}
}

// Neither reading names a pipeline the caller may run: the refusal stays what it was.
func TestAReferenceThatIsWrongEitherWayKeepsTheDenial(t *testing.T) {
	for _, handling := range []config.SwappedFilterIdHandling{config.SwappedFilterIdReject, config.SwappedFilterIdCorrect} {
		f := newSwapFixture(handling)

		_, err := f.engine.StartPipeline(context.Background(), readingFrom("x-op:y-pipe"), "user", "token")
		if !forbidden(err) || !errors.Is(err, access.ErrDenied) {
			t.Fatalf("%s: err = %v, want the 403 denial", handling, err)
		}
		want := "checkAccess failed: operator op-1: access denied: no execute access on analytics-pipelines: y-pipe"
		if err.Error() != want {
			t.Errorf("%s: message = %q, want %q", handling, err.Error(), want)
		}
		if len(f.registry.looked) != 0 {
			t.Errorf("%s: registry asked for %v, want nothing for a pipeline the caller may not run", handling, f.registry.looked)
		}
	}
}

// A caller may run pipe-9, but it has no operator by that id: not a swap.
func TestAPipelineWithoutThatOperatorIsNotASwap(t *testing.T) {
	f := newSwapFixture(config.SwappedFilterIdCorrect)

	_, err := f.engine.StartPipeline(context.Background(), readingFrom(sourcePipeline+":missing-op"), "user", "token")
	if !forbidden(err) || !errors.Is(err, access.ErrDenied) {
		t.Fatalf("err = %v, want the 403 denial", err)
	}
	if f.stored.stored != nil {
		t.Errorf("stored %v, want nothing", f.stored.stored)
	}
}

// A pipeline the registry does not show the caller is no evidence of a swap.
func TestAPipelineTheRegistryWithholdsIsNotASwap(t *testing.T) {
	f := newSwapFixture(config.SwappedFilterIdReject)
	f.registry.errFor = map[string]error{sourcePipeline: lib.NewForbiddenError(lib.NewNotFoundError(errors.New("could not access pipeline pipe-9")))}

	_, err := f.engine.StartPipeline(context.Background(), readingFrom(swappedRef), "user", "token")
	if !forbidden(err) || !errors.Is(err, access.ErrDenied) {
		t.Fatalf("err = %v, want the 403 denial", err)
	}
}

// The probe only explains a refusal. When it cannot be made, the caller gets the
// refusal the request got before the probe existed, not a different failure.
const originalDenial = "checkAccess failed: operator op-1: access denied: no execute access on analytics-pipelines: src-op"

func TestAFailedPermissionProbeKeepsTheOriginalDenial(t *testing.T) {
	f := newSwapFixture(config.SwappedFilterIdCorrect)
	f.perms.failOn = sourcePipeline

	_, err := f.engine.StartPipeline(context.Background(), readingFrom(swappedRef), "user", "token")
	if !forbidden(err) || !errors.Is(err, access.ErrDenied) || err.Error() != originalDenial {
		t.Fatalf("err = %v, want the 403 %q", err, originalDenial)
	}
	if f.stored.stored != nil {
		t.Errorf("stored %v, want nothing", f.stored.stored)
	}
}

func TestAFailedRegistryProbeKeepsTheOriginalDenial(t *testing.T) {
	f := newSwapFixture(config.SwappedFilterIdReject)
	f.registry.errFor = map[string]error{sourcePipeline: errors.New("pipeline API - could not get pipeline from pipeline registry: 500")}

	_, err := f.engine.StartPipeline(context.Background(), readingFrom(swappedRef), "user", "token")
	if !forbidden(err) || !errors.Is(err, access.ErrDenied) || err.Error() != originalDenial {
		t.Fatalf("err = %v, want the 403 %q", err, originalDenial)
	}
}

// A device refusal is not about operator references, so nothing is probed.
func TestADeviceDenialIsNotProbedForSwaps(t *testing.T) {
	f := newSwapFixture(config.SwappedFilterIdReject)
	f.engine.permissionService = newRecordingPermissions(access.ResourceDevices)
	request := readingFrom(swappedRef)
	request.Nodes[0].Inputs = append(request.Nodes[0].Inputs, lib.NodeInput{
		FilterType: "deviceId", FilterIds: "dev-a", TopicName: "urn_infai_ses_service_a",
	})

	_, err := f.engine.StartPipeline(context.Background(), request, "user", "token")
	if !forbidden(err) || !errors.Is(err, access.ErrDenied) {
		t.Fatalf("err = %v, want the device denial", err)
	}
	if len(f.registry.looked) != 0 {
		t.Errorf("registry asked for %v, want nothing", f.registry.looked)
	}
}

// Bare operator ids are the pipeline's own wiring and never a reference to turn round.
func TestBareOperatorIdsAreNeverProbed(t *testing.T) {
	perms := &pipelinePermissions{}
	f := &FlowEngine{permissionService: perms, pipelineService: &registry{recordingPipelines: &recordingPipelines{}}}
	request := lib.PipelineRequest{Nodes: []lib.PipelineNode{{NodeId: "op-2", Inputs: []lib.NodeInput{
		{FilterType: "operatorId", FilterIds: "op-1"},
		{FilterType: "operatorId", FilterIds: "op-x:"},
		{FilterType: "deviceId", FilterIds: "dev:a"},
	}}}}

	swapped, err := f.swappedOperatorRefs(context.Background(), request, []string{"op-1", "op-2"}, "user", "token")
	if err != nil || len(swapped) != 0 {
		t.Fatalf("swapped = %v, err = %v; want none", swapped, err)
	}
	if len(perms.pipelineAsks) != 0 {
		t.Errorf("pipeline questions = %v, want none", perms.pipelineAsks)
	}
}

// Detection applies to requests only: a stored pipeline with a swapped value is
// recreated at startup as it is, without any permission question.
func TestTheStartupSyncRecreatesAStoredSwappedReferenceUnchanged(t *testing.T) {
	const id = "6b0f3c2e-8d51-4f7a-9c3b-1e2d4a5b6c7d"
	driver := &recordingDriver{}
	stored := pipe.Operator{Id: "op-1", DeploymentType: "cloud", InputTopics: []pipe.InputTopic{
		{Name: "analytics-source", FilterType: access.FilterTypeOperator, FilterValue: swappedRef},
	}}
	pipelines := &recordingPipelines{admin: []pipe.Pipeline{{Id: id, UserId: "owner", Operators: []pipe.Operator{stored}}}}
	perms := &pipelinePermissions{}
	engine := engineWith(driver, pipelines)
	engine.permissionService = perms
	engine.swappedFilterIdHandling = config.SwappedFilterIdReject

	if err := engine.syncPipelines(); err != nil {
		t.Fatalf("syncPipelines: %v", err)
	}
	if len(driver.created) != 1 {
		t.Fatalf("deployments = %d, want 1", len(driver.created))
	}
	if got, want := filterValuesOf(driver.created[0]), []string{swappedRef}; !reflect.DeepEqual(got, want) {
		t.Errorf("recreated filter values = %v, want %v", got, want)
	}
	if len(perms.pipelineAsks) != 0 {
		t.Errorf("pipeline questions = %v, want none", perms.pipelineAsks)
	}
}
