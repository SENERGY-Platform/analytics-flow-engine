/*
 * Copyright 2020 InfAI (CC SES)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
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
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/SENERGY-Platform/analytics-flow-engine/lib"
	parser "github.com/SENERGY-Platform/analytics-parser/lib"
	pipe "github.com/SENERGY-Platform/analytics-pipeline/lib"
	"github.com/SENERGY-Platform/models/go/models"
	"github.com/google/uuid"
)

func TestParser_createPipeline(t *testing.T) {
	var parsedPipeline parser.Pipeline
	err := json.Unmarshal(parseJsonFile("testdata/pipeline1.json", parsedPipeline), &parsedPipeline)
	if err != nil {
		fmt.Println(err)
	}
	id := ""
	uid, _ := uuid.Parse("00000000-0000-0000-0000-000000000000")
	var expected = pipe.Pipeline{
		Id:      id,
		Metrics: false,
		Operators: []pipe.Operator{
			{
				Id:             "6fc47542-dfee-4d6e-b352-dab9c91e5aed",
				Name:           "adder",
				ApplicationId:  uid,
				ImageId:        "repo/analytics-operator-adder:dev",
				DeploymentType: "cloud",
				OperatorId:     "5d2da1c0de2c3100015801f3",
				OutputTopic:    "analytics-adder",
				InputTopics: []pipe.InputTopic{
					{
						Name:        "analytics-adder",
						FilterType:  "OperatorId",
						FilterValue: "738dc0c6-91f9-47c0-96d8-3b09c0278837",
						Mappings: []pipe.Mapping{
							{
								Dest:   "value",
								Source: "sum",
							},
						},
					},
				},
			},
			{
				Id:             "47ef81cb-fa88-45c2-99fe-ac82d57774ba",
				Name:           "adder",
				ApplicationId:  uid,
				ImageId:        "repo/analytics-operator-adder:dev",
				DeploymentType: "cloud",
				OperatorId:     "5d2da1c0de2c3100015801f3",
				OutputTopic:    "analytics-adder",
				InputTopics: []pipe.InputTopic{
					{
						Name:        "analytics-adder",
						FilterType:  "OperatorId",
						FilterValue: "738dc0c6-91f9-47c0-96d8-3b09c0278837",
						Mappings: []pipe.Mapping{
							{
								Dest:   "timestamp",
								Source: "lastTimestamp",
							},
						},
					},
				},
			},
			{
				Id:             "738dc0c6-91f9-47c0-96d8-3b09c0278837",
				Name:           "adder",
				ApplicationId:  uid,
				ImageId:        "repo/analytics-operator-adder:dev",
				DeploymentType: "cloud",
				OperatorId:     "5d2da1c0de2c3100015801f3",
				OutputTopic:    "analytics-adder",
				InputTopics:    nil,
			},
		},
	}
	pipeline := createOperatorConfig(parsedPipeline)
	for key := range pipeline.Operators {
		pipeline.Operators[key].ApplicationId = uid
	}
	slices.SortFunc(expected.Operators, func(a, b pipe.Operator) int {
		return strings.Compare(a.Id, b.Id)
	})
	slices.SortFunc(pipeline.Operators, func(a, b pipe.Operator) int {
		return strings.Compare(a.Id, b.Id)
	})
	if !reflect.DeepEqual(expected, pipeline) {
		fmt.Println(expected)
		fmt.Println(pipeline)
		file, _ := json.MarshalIndent(pipeline, "", " ")
		_ = os.WriteFile("./testdata/test.json", file, 0644)
		t.Error("structs do not match")
	}
}

type MockDeviceRepositoryService struct {
}

func (m MockDeviceRepositoryService) GetDevice(_ context.Context, _, _, _ string) (models.Device, error) {
	return models.Device{}, nil
}

func (m MockDeviceRepositoryService) GetDeviceType(_ context.Context, _, _, _ string) (models.DeviceType, error) {
	return models.DeviceType{}, nil
}

func TestParser_addStartingOperatorConfigs(t *testing.T) {
	sid := ""
	id, _ := uuid.Parse("00000000-0000-0000-0000-000000000000")
	var expected = pipe.Pipeline{
		Id:      sid,
		Metrics: false,
		Operators: []pipe.Operator{
			{
				Id:             "6fc47542-dfee-4d6e-b352-dab9c91e5aed",
				Name:           "adder",
				ImageId:        "repo/analytics-operator-adder:dev",
				DeploymentType: "cloud",
				OperatorId:     "5d2da1c0de2c3100015801f3",
				OutputTopic:    "analytics-adder",
				InputTopics: []pipe.InputTopic{
					{
						Name:        "analytics-adder",
						FilterType:  "OperatorId",
						FilterValue: "738dc0c6-91f9-47c0-96d8-3b09c0278837",
						Mappings: []pipe.Mapping{
							{
								Dest:   "value",
								Source: "sum",
							},
						},
					},
					{
						Name:        "device3",
						FilterType:  "DeviceId",
						FilterValue: "3",
						Mappings: []pipe.Mapping{
							{
								Dest:   "timestamp",
								Source: "value.root.time",
							},
						},
					},
				},
			},
			{
				Id:             "47ef81cb-fa88-45c2-99fe-ac82d57774ba",
				Name:           "adder",
				ImageId:        "repo/analytics-operator-adder:dev",
				DeploymentType: "cloud",
				OperatorId:     "5d2da1c0de2c3100015801f3",
				OutputTopic:    "analytics-adder",
				InputTopics: []pipe.InputTopic{
					{
						Name:        "analytics-adder",
						FilterType:  "OperatorId",
						FilterValue: "738dc0c6-91f9-47c0-96d8-3b09c0278837",
						Mappings: []pipe.Mapping{
							{
								Dest:   "timestamp",
								Source: "lastTimestamp",
							},
						},
					},
					{
						Name:        "device4",
						FilterType:  "DeviceId",
						FilterValue: "4",
						Mappings: []pipe.Mapping{
							{
								Dest:   "value",
								Source: "value.root.OBIS_16_7.value",
							},
						},
					},
				},
			},
			{
				Id:             "738dc0c6-91f9-47c0-96d8-3b09c0278837",
				Name:           "adder",
				ImageId:        "repo/analytics-operator-adder:dev",
				DeploymentType: "cloud",
				OperatorId:     "5d2da1c0de2c3100015801f3",
				OutputTopic:    "analytics-adder",
				InputTopics: []pipe.InputTopic{
					{
						Name:        "device1",
						FilterType:  "DeviceId",
						FilterValue: "1",
						Mappings: []pipe.Mapping{
							{
								Dest:   "timestamp",
								Source: "value.root.time",
							},
						},
					},
					{
						Name:        "device2",
						FilterType:  "DeviceId",
						FilterValue: "2",
						Mappings: []pipe.Mapping{
							{
								Dest:   "value",
								Source: "value.root.OBIS_16_7.value",
							},
						},
					},
				},
			},
		},
	}
	var pipelineRequest lib.PipelineRequest
	err := json.Unmarshal(parseJsonFile("testdata/request1.json", pipelineRequest), &pipelineRequest)
	if err != nil {
		fmt.Println(err)
	}
	var parsedPipeline parser.Pipeline
	err = json.Unmarshal(parseJsonFile("testdata/pipeline1.json", parsedPipeline), &parsedPipeline)
	if err != nil {
		fmt.Println(err)
	}
	pipeline := createOperatorConfig(parsedPipeline)
	deviceRepositoryService := MockDeviceRepositoryService{}
	configuredOperators, err := addOperatorConfigs(context.Background(), pipelineRequest, pipeline, deviceRepositoryService, "", "")
	if err != nil {
		fmt.Println(err)
	}
	pipeline.Operators = configuredOperators
	for key := range pipeline.Operators {
		pipeline.Operators[key].ApplicationId = id
	}
	slices.SortFunc(expected.Operators, func(a, b pipe.Operator) int {
		return strings.Compare(a.Id, b.Id)
	})
	slices.SortFunc(pipeline.Operators, func(a, b pipe.Operator) int {
		return strings.Compare(a.Id, b.Id)
	})
	if !reflect.DeepEqual(expected, pipeline) {
		fmt.Println(expected)
		fmt.Println(pipeline)
		file, _ := json.MarshalIndent(pipeline, "", " ")
		_ = os.WriteFile("./testdata/test.json", file, 0644)
		t.Error("structs do not match")
	}
}

func TestParser_addOperatorConfigsKeepsInputSelectionAspectIds(t *testing.T) {
	var pipelineRequest lib.PipelineRequest
	err := json.Unmarshal(parseJsonFile("testdata/request1.json", pipelineRequest), &pipelineRequest)
	if err != nil {
		t.Fatal(err)
	}
	var parsedPipeline parser.Pipeline
	err = json.Unmarshal(parseJsonFile("testdata/pipeline1.json", parsedPipeline), &parsedPipeline)
	if err != nil {
		t.Fatal(err)
	}
	var selections []pipe.InputSelection
	err = json.Unmarshal([]byte(`[{"inputName":"value","aspectId":"urn:a","aspectIds":["urn:a","urn:b"],"functionId":"urn:f"}]`), &selections)
	if err != nil {
		t.Fatal(err)
	}
	nodeId := pipelineRequest.Nodes[0].NodeId
	pipelineRequest.Nodes[0].InputSelections = selections

	operators, err := addOperatorConfigs(context.Background(), pipelineRequest, createOperatorConfig(parsedPipeline), MockDeviceRepositoryService{}, "", "")
	if err != nil {
		t.Fatal(err)
	}
	for _, operator := range operators {
		if operator.Id != nodeId {
			continue
		}
		if len(operator.InputSelections) != 1 || !reflect.DeepEqual(operator.InputSelections[0].AspectIds, []string{"urn:a", "urn:b"}) {
			t.Errorf("aspect ids of the input selection were not kept: %#v", operator.InputSelections)
		}
		return
	}
	t.Errorf("no operator %s in the result", nodeId)
}

func TestParser_addStartingOperatorConfigsTwoTimesSimple(t *testing.T) {
	sid := ""
	id, _ := uuid.Parse("00000000-0000-0000-0000-000000000000")
	var expected = pipe.Pipeline{
		Id:      sid,
		Metrics: false,
		Operators: []pipe.Operator{
			{
				Id:             "6fc47542-dfee-4d6e-b352-dab9c91e5aed",
				Name:           "adder",
				ImageId:        "repo/analytics-operator-adder:dev",
				DeploymentType: "cloud",
				OperatorId:     "5d2da1c0de2c3100015801f3",
				OutputTopic:    "analytics-adder",
				InputTopics: []pipe.InputTopic{
					{
						Name:        "analytics-adder",
						FilterType:  "OperatorId",
						FilterValue: "738dc0c6-91f9-47c0-96d8-3b09c0278837",
						Mappings: []pipe.Mapping{
							{
								Dest:   "value",
								Source: "sum",
							},
						},
					},
				},
			},
			{
				Id:             "47ef81cb-fa88-45c2-99fe-ac82d57774ba",
				Name:           "adder",
				ImageId:        "repo/analytics-operator-adder:dev",
				DeploymentType: "cloud",
				OperatorId:     "5d2da1c0de2c3100015801f3",
				OutputTopic:    "analytics-adder",
				InputTopics: []pipe.InputTopic{
					{
						Name:        "analytics-adder",
						FilterType:  "OperatorId",
						FilterValue: "738dc0c6-91f9-47c0-96d8-3b09c0278837",
						Mappings: []pipe.Mapping{
							{
								Dest:   "timestamp",
								Source: "lastTimestamp",
							},
						},
					},
				},
			},
			{
				Id:             "738dc0c6-91f9-47c0-96d8-3b09c0278837",
				Name:           "adder",
				ImageId:        "repo/analytics-operator-adder:dev",
				DeploymentType: "cloud",
				OperatorId:     "5d2da1c0de2c3100015801f3",
				OutputTopic:    "analytics-adder",
				InputTopics: []pipe.InputTopic{
					{
						Name:        "device1",
						FilterType:  "DeviceId",
						FilterValue: "1",
						Mappings: []pipe.Mapping{
							{
								Dest:   "timestamp",
								Source: "value.root.time",
							},
						},
					},
					{
						Name:        "device2",
						FilterType:  "DeviceId",
						FilterValue: "2",
						Mappings: []pipe.Mapping{
							{
								Dest:   "value",
								Source: "CHANGED",
							},
						},
					},
				},
			},
		},
	}
	var pipelineRequest lib.PipelineRequest
	err := json.Unmarshal(parseJsonFile("testdata/request3.json", pipelineRequest), &pipelineRequest)
	if err != nil {
		fmt.Println(err)
	}
	var pipelineRequest2 lib.PipelineRequest
	err = json.Unmarshal(parseJsonFile("testdata/request3.json", pipelineRequest2), &pipelineRequest2)
	if err != nil {
		fmt.Println(err)
	}
	var parsedPipeline parser.Pipeline
	err = json.Unmarshal(parseJsonFile("testdata/pipeline1.json", parsedPipeline), &parsedPipeline)
	if err != nil {
		fmt.Println(err)
	}
	pipeline := createOperatorConfig(parsedPipeline)
	configuredOperators, err := addOperatorConfigs(context.Background(), pipelineRequest, pipeline, MockDeviceRepositoryService{}, "", "")
	if err != nil {
		fmt.Println(err)
	}
	pipeline.Operators = configuredOperators
	configuredOperators, err = addOperatorConfigs(context.Background(), pipelineRequest2, pipeline, MockDeviceRepositoryService{}, "", "")
	if err != nil {
		fmt.Println(err)
	}
	pipeline.Operators = configuredOperators
	for key := range pipeline.Operators {
		pipeline.Operators[key].ApplicationId = id
	}
	slices.SortFunc(expected.Operators, func(a, b pipe.Operator) int {
		return strings.Compare(a.Id, b.Id)
	})
	slices.SortFunc(pipeline.Operators, func(a, b pipe.Operator) int {
		return strings.Compare(a.Id, b.Id)
	})
	if !reflect.DeepEqual(expected, pipeline) {
		fmt.Println(expected)
		fmt.Println(pipeline)
		file, _ := json.MarshalIndent(pipeline, "", " ")
		_ = os.WriteFile("./testdata/test.json", file, 0644)
		t.Error("structs do not match")
	}
}

func TestParser_addStartingOperatorConfigsTwoTimes(t *testing.T) {
	sid := ""
	id, _ := uuid.Parse("00000000-0000-0000-0000-000000000000")
	var expected = pipe.Pipeline{
		Id:      sid,
		Metrics: false,
		Operators: []pipe.Operator{
			{
				Id:             "6fc47542-dfee-4d6e-b352-dab9c91e5aed",
				Name:           "adder",
				ImageId:        "repo/analytics-operator-adder:dev",
				DeploymentType: "cloud",
				OperatorId:     "5d2da1c0de2c3100015801f3",
				OutputTopic:    "analytics-adder",
				InputTopics: []pipe.InputTopic{
					{
						Name:        "analytics-adder",
						FilterType:  "OperatorId",
						FilterValue: "738dc0c6-91f9-47c0-96d8-3b09c0278837",
						Mappings: []pipe.Mapping{
							{
								Dest:   "value",
								Source: "sum",
							},
						},
					},
					{
						Name:        "device3",
						FilterType:  "DeviceId",
						FilterValue: "3",
						Mappings: []pipe.Mapping{
							{
								Dest:   "timestamp",
								Source: "value.root.time",
							},
						},
					},
				},
			},
			{
				Id:             "47ef81cb-fa88-45c2-99fe-ac82d57774ba",
				Name:           "adder",
				ImageId:        "repo/analytics-operator-adder:dev",
				DeploymentType: "cloud",
				OperatorId:     "5d2da1c0de2c3100015801f3",
				OutputTopic:    "analytics-adder",
				InputTopics: []pipe.InputTopic{
					{
						Name:        "analytics-adder",
						FilterType:  "OperatorId",
						FilterValue: "738dc0c6-91f9-47c0-96d8-3b09c0278837",
						Mappings: []pipe.Mapping{
							{
								Dest:   "timestamp",
								Source: "lastTimestamp",
							},
						},
					},
					{
						Name:        "device4",
						FilterType:  "DeviceId",
						FilterValue: "4",
						Mappings: []pipe.Mapping{
							{
								Dest:   "value",
								Source: "value.root.OBIS_16_7.value",
							},
						},
					},
				},
			},
			{
				Id:             "738dc0c6-91f9-47c0-96d8-3b09c0278837",
				Name:           "adder",
				ImageId:        "repo/analytics-operator-adder:dev",
				DeploymentType: "cloud",
				OperatorId:     "5d2da1c0de2c3100015801f3",
				OutputTopic:    "analytics-adder",
				InputTopics: []pipe.InputTopic{
					{
						Name:        "device1",
						FilterType:  "DeviceId",
						FilterValue: "1",
						Mappings: []pipe.Mapping{
							{
								Dest:   "timestamp",
								Source: "value.root.time",
							},
						},
					},
					{
						Name:        "device2",
						FilterType:  "DeviceId",
						FilterValue: "2",
						Mappings: []pipe.Mapping{
							{
								Dest:   "value",
								Source: "CHANGED",
							},
						},
					},
				},
			},
		},
	}
	var pipelineRequest lib.PipelineRequest
	err := json.Unmarshal(parseJsonFile("testdata/request1.json", pipelineRequest), &pipelineRequest)
	if err != nil {
		fmt.Println(err)
	}
	var pipelineRequest2 lib.PipelineRequest
	err = json.Unmarshal(parseJsonFile("testdata/request2.json", pipelineRequest2), &pipelineRequest2)
	if err != nil {
		fmt.Println(err)
	}
	var parsedPipeline parser.Pipeline
	err = json.Unmarshal(parseJsonFile("testdata/pipeline1.json", parsedPipeline), &parsedPipeline)
	if err != nil {
		fmt.Println(err)
	}
	pipeline := createOperatorConfig(parsedPipeline)
	configuredOperators, err := addOperatorConfigs(context.Background(), pipelineRequest, pipeline, MockDeviceRepositoryService{}, "", "")
	if err != nil {
		fmt.Println(err)
	}
	pipeline.Operators = configuredOperators
	configuredOperators, err = addOperatorConfigs(context.Background(), pipelineRequest2, pipeline, MockDeviceRepositoryService{}, "", "")
	if err != nil {
		fmt.Println(err)
	}
	pipeline.Operators = configuredOperators

	for key := range pipeline.Operators {
		pipeline.Operators[key].ApplicationId = id
	}
	slices.SortFunc(expected.Operators, func(a, b pipe.Operator) int {
		return strings.Compare(a.Id, b.Id)
	})
	slices.SortFunc(pipeline.Operators, func(a, b pipe.Operator) int {
		return strings.Compare(a.Id, b.Id)
	})
	if !reflect.DeepEqual(expected, pipeline) {
		fmt.Println(expected)
		fmt.Println(pipeline)
		file, _ := json.MarshalIndent(pipeline, "", " ")
		_ = os.WriteFile("./testdata/test.json", file, 0644)
		t.Error("structs do not match")
	}
}
