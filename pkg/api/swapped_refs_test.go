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

package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/SENERGY-Platform/analytics-flow-engine/lib"
	"github.com/SENERGY-Platform/analytics-flow-engine/lib/access"
	"github.com/SENERGY-Platform/analytics-flow-engine/pkg/config"
	"github.com/SENERGY-Platform/analytics-flow-engine/pkg/service"
	"github.com/SENERGY-Platform/analytics-flow-engine/pkg/util"
	parser "github.com/SENERGY-Platform/analytics-parser/lib"
	pipe "github.com/SENERGY-Platform/analytics-pipeline/lib"
	gin_mw "github.com/SENERGY-Platform/gin-middleware"
	permV2 "github.com/SENERGY-Platform/permissions-v2/pkg/client"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
)

// oneOperatorFlow is a flow of the single cloud operator op-1.
type oneOperatorFlow struct{}

func (oneOperatorFlow) GetPipeline(context.Context, string, string, string) (parser.Pipeline, error) {
	return parser.Pipeline{FlowId: "flow-1", Operators: map[string]parser.Operator{
		"op-1": {Id: "op-1", Name: "adder", OperatorId: "base-op-1", ImageId: "adder:latest", DeploymentType: "cloud"},
	}}, nil
}

// onlyPipeNine allows everything but pipelines, of which the caller may only run pipe-9.
type onlyPipeNine struct{}

func (onlyPipeNine) UserHasExecuteAccess(_ context.Context, resource string, ids []string, _ string) (bool, error) {
	if resource != access.ResourcePipelines {
		return true, nil
	}
	for _, id := range ids {
		if id != "pipe-9" {
			return false, nil
		}
	}
	return true, nil
}

func (onlyPipeNine) UserHasPipelinePermission(context.Context, string, permV2.Permission, string) (bool, error) {
	return true, nil
}

// pipelineRegistry holds pipe-9 with its operator src-op, and the pipeline being
// updated.
type pipelineRegistry struct{}

func (pipelineRegistry) GetPipeline(_ context.Context, id string, _ string, _ string) (pipe.Pipeline, error) {
	if id == "pipe-9" {
		return pipe.Pipeline{Id: id, Operators: []pipe.Operator{{Id: "src-op"}}}, nil
	}
	return pipe.Pipeline{Id: id, UserId: "owner", Operators: []pipe.Operator{{Id: "op-1", DeploymentType: "cloud"}}}, nil
}
func (pipelineRegistry) RegisterPipeline(context.Context, *pipe.Pipeline, string, string) (uuid.UUID, error) {
	return uuid.New(), nil
}
func (pipelineRegistry) UpdatePipeline(context.Context, *pipe.Pipeline, string, string) error {
	return nil
}
func (pipelineRegistry) GetPipelines(context.Context, string, string) ([]pipe.Pipeline, error) {
	return nil, nil
}
func (pipelineRegistry) GetPipelinesAdmin(context.Context) ([]pipe.Pipeline, error) {
	return nil, nil
}
func (pipelineRegistry) DeletePipeline(context.Context, string, string, string) error {
	return nil
}

// pipelineRouter mounts POST and PUT /pipeline as CreateServer does, behind the error
// handler and AuthMiddleware. A request that reaches the driver or the forwarding
// fails the test with a nil dereference: none of these cases may deploy anything.
func pipelineRouter(t *testing.T) *gin.Engine {
	t.Helper()
	engine := service.NewFlowEngine(nil, oneOperatorFlow{}, onlyPipeNine{}, nil, nil, pipelineRegistry{}, nil, nil,
		config.SwappedFilterIdReject)
	r := gin.New()
	r.Use(gin_mw.ErrorHandler(util.GetStatusCode, ", "))
	r.Use(AuthMiddleware())
	for _, route := range []func(service.FlowEngine) (string, string, gin.HandlerFunc){postPipeline, putPipeline} {
		method, path, handler := route(*engine)
		r.Handle(method, path, handler)
	}
	return r
}

func sendPipelineRequest(t *testing.T, method, filterIds string) *httptest.ResponseRecorder {
	t.Helper()
	body, err := json.Marshal(lib.PipelineRequest{Id: "3c1f9b42", FlowId: "flow-1", Nodes: []lib.PipelineNode{{
		NodeId: "op-1",
		Inputs: []lib.NodeInput{{FilterType: "operatorId", FilterIds: filterIds, TopicName: "analytics-source"}},
	}}})
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(method, PipelinePath, strings.NewReader(string(body)))
	request.Header.Set("Authorization", tokenWithRoles(t, "user"))
	recorder := httptest.NewRecorder()
	pipelineRouter(t).ServeHTTP(recorder, request)
	return recorder
}

// The caller sees why the request failed and how to fix it, on create and on update.
func TestASwappedOperatorInputIsAnsweredWithTheHint(t *testing.T) {
	want := `operator input "pipe-9:src-op" looks like "<pipeline id>:<operator id>"; filterIds expects "<operator id>:<pipeline id>"`
	for _, method := range []string{http.MethodPost, http.MethodPut} {
		response := sendPipelineRequest(t, method, "pipe-9:src-op")
		if response.Code != http.StatusBadRequest || response.Body.String() != want {
			t.Errorf("%s: %d %q, want 400 %q", method, response.Code, response.Body.String(), want)
		}
	}
}

// A reference that is wrong either way is answered as before.
func TestAnUnknownOperatorInputIsStillAnsweredForbidden(t *testing.T) {
	response := sendPipelineRequest(t, http.MethodPost, "x-op:y-pipe")
	if response.Code != http.StatusForbidden || response.Body.String() != MessageForbidden {
		t.Errorf("%d %q, want 403 %q", response.Code, response.Body.String(), MessageForbidden)
	}
}
