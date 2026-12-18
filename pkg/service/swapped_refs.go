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
	"fmt"
	"slices"
	"strings"

	"github.com/SENERGY-Platform/analytics-flow-engine/lib"
	"github.com/SENERGY-Platform/analytics-flow-engine/lib/access"
	"github.com/SENERGY-Platform/analytics-flow-engine/pkg/config"
	"github.com/SENERGY-Platform/analytics-flow-engine/pkg/util"
	pipe "github.com/SENERGY-Platform/analytics-pipeline/lib"
)

// requestFilterTypeOperator is the request spelling of an operator input, which
// addOperatorConfigs turns into access.FilterTypeOperator.
const requestFilterTypeOperator = "operatorId"

// Swapped operator references.
//
// filterIds of an operator input is "operatorId:pipelineId". analytics-serving,
// kafka2mqtt-manager and process deployments join the same two ids as
// "pipelineId:operatorId", so a caller that copies a reference from one of them sends
// it swapped. The access check then asks for execute access on a pipeline whose id is
// really an operator id and refuses with "no execute access on analytics-pipelines",
// which sends the caller looking for a missing right.
//
// The references are only examined once that check has refused: a correct request
// costs no call more than before.

// configureOperators builds the operators' configs and input topics from the request
// and authorizes what they read. When the pipeline check refuses, it looks for swapped
// operator references and handles them as swappedFilterIdHandling says; a refusal with
// none swapped is returned unchanged.
func (f *FlowEngine) configureOperators(ctx context.Context, request lib.PipelineRequest, tmpPipeline pipe.Pipeline, userId, token string) ([]pipe.Operator, error) {
	operators, err := addOperatorConfigs(ctx, request, tmpPipeline, f.deviceRepositoryService, userId, token)
	if err != nil {
		return nil, err
	}
	// Only here are the input topics final. checkAccess authorized the flow and the
	// operators, which the request names directly; what a topic reads is decided by
	// the parser and by addOperatorConfigs together, so checking the request would
	// leave whatever those two add unchecked.
	accessErr := f.checkTopicAccess(ctx, operators, token)
	if accessErr == nil {
		return operators, nil
	}
	if !deniedOn(accessErr, access.ResourcePipelines) {
		return nil, lib.NewForbiddenError(fmt.Errorf("checkAccess failed: %w", accessErr))
	}

	internal := make([]string, 0, len(tmpPipeline.Operators))
	for _, operator := range tmpPipeline.Operators {
		internal = append(internal, operator.Id)
	}
	swapped, err := f.swappedOperatorRefs(ctx, request, internal, userId, token)
	if err != nil {
		// The probe only explains a refusal that stands either way, so a failed probe
		// leaves the refusal as it was rather than failing the request differently.
		util.Logger.WarnContext(ctx, "could not check the operator inputs for swapped references", "error", err)
		return nil, lib.NewForbiddenError(fmt.Errorf("checkAccess failed: %w", accessErr))
	}
	if len(swapped) == 0 {
		return nil, lib.NewForbiddenError(fmt.Errorf("checkAccess failed: %w", accessErr))
	}

	if f.swappedFilterIdHandling != config.SwappedFilterIdCorrect {
		for _, ref := range swapped {
			util.Logger.WarnContext(ctx, "operator input looks swapped", "received", ref,
				"handling", string(config.SwappedFilterIdReject))
		}
		return nil, lib.NewInputError(&SwappedOperatorRefsError{Refs: swapped})
	}
	for _, ref := range swapped {
		util.Logger.WarnContext(ctx, "operator input looks swapped", "received", ref,
			"handling", string(config.SwappedFilterIdCorrect), "corrected", swapRef(ref))
	}
	// From the request on, so the corrected value is what the topics, the stored
	// pipeline and the operator config carry, and it passes the same check as any
	// other.
	request = withSwappedRefsCorrected(request, swapped)
	operators, err = addOperatorConfigs(ctx, request, tmpPipeline, f.deviceRepositoryService, userId, token)
	if err != nil {
		return nil, err
	}
	if err = f.checkTopicAccess(ctx, operators, token); err != nil {
		return nil, lib.NewForbiddenError(fmt.Errorf("checkAccess failed: %w", err))
	}
	return operators, nil
}

func deniedOn(err error, resource string) bool {
	var denied *access.DeniedError
	return errors.As(err, &denied) && denied.Resource == resource
}

// swappedOperatorRefs returns the operator references of the request that read as
// "pipelineId:operatorId", in request order and each once.
//
// A reference counts as swapped when its first part is a pipeline the caller may
// execute and that pipeline, as the registry holds it, has an operator whose id is the
// second part. Execute is asked first: it is what the corrected reference needs
// anyway, it answers no for an id that is not a pipeline without the registry being
// asked about it, and a caller is never told about a pipeline they may not run. A
// pipeline the registry does not show the caller counts as not swapped, any other
// failure is returned: a reference that could not be examined is not a swapped one.
// The caller keeps the original refusal then.
func (f *FlowEngine) swappedOperatorRefs(ctx context.Context, request lib.PipelineRequest, internal []string, userId, token string) ([]string, error) {
	var swapped []string
	seen := map[string]bool{}
	for _, node := range request.Nodes {
		for _, input := range node.Inputs {
			if input.FilterType != requestFilterTypeOperator {
				continue
			}
			for _, raw := range strings.Split(input.FilterIds, ",") {
				ref := strings.TrimSpace(raw)
				first, second, found := strings.Cut(ref, ":")
				if !found || first == "" || second == "" || seen[ref] || slices.Contains(internal, ref) {
					continue
				}
				seen[ref] = true
				ok, err := f.pipelineHasOperator(ctx, first, second, userId, token)
				if err != nil {
					return nil, fmt.Errorf("could not check whether operator input %q is swapped: %w", ref, err)
				}
				if ok {
					swapped = append(swapped, ref)
				}
			}
		}
	}
	return swapped, nil
}

func (f *FlowEngine) pipelineHasOperator(ctx context.Context, pipelineId, operatorId, userId, token string) (bool, error) {
	ok, err := f.permissionService.UserHasExecuteAccess(ctx, access.ResourcePipelines, []string{pipelineId}, token)
	if err != nil || !ok {
		return false, err
	}
	pipeline, err := f.pipelineService.GetPipeline(ctx, pipelineId, userId, token)
	if errors.As(err, new(*lib.NotFoundError)) {
		// Also a 403: the pipeline API wraps it as a NotFoundError too.
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return slices.ContainsFunc(pipeline.Operators, func(operator pipe.Operator) bool {
		return operator.Id == operatorId
	}), nil
}

func swapRef(ref string) string {
	first, second, _ := strings.Cut(ref, ":")
	return second + ":" + first
}

// SwappedOperatorRefsError rejects a request whose operator references are swapped.
// Unlike other bad requests, its text is meant for the caller, since it says how to
// fix the request, and the API answers with it.
type SwappedOperatorRefsError struct {
	Refs []string
}

func (e *SwappedOperatorRefsError) Error() string {
	quoted := make([]string, 0, len(e.Refs))
	for _, ref := range e.Refs {
		quoted = append(quoted, fmt.Sprintf("%q", ref))
	}
	subject := "operator input " + strings.Join(quoted, ", ") + " looks"
	if len(quoted) > 1 {
		subject = "operator inputs " + strings.Join(quoted, ", ") + " look"
	}
	return subject + ` like "<pipeline id>:<operator id>"; filterIds expects "<operator id>:<pipeline id>"`
}

// withSwappedRefsCorrected returns a copy of the request with every swapped reference
// turned around. The nodes and inputs are copied, so the caller's request is left as
// it was sent.
func withSwappedRefsCorrected(request lib.PipelineRequest, swapped []string) lib.PipelineRequest {
	request.Nodes = slices.Clone(request.Nodes)
	for i := range request.Nodes {
		request.Nodes[i].Inputs = slices.Clone(request.Nodes[i].Inputs)
		for j := range request.Nodes[i].Inputs {
			input := &request.Nodes[i].Inputs[j]
			if input.FilterType != requestFilterTypeOperator {
				continue
			}
			parts := strings.Split(input.FilterIds, ",")
			for k, raw := range parts {
				if ref := strings.TrimSpace(raw); slices.Contains(swapped, ref) {
					parts[k] = swapRef(ref)
				}
			}
			input.FilterIds = strings.Join(parts, ",")
		}
	}
	return request
}
