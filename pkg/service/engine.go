/*
 * Copyright 2019 InfAI (CC SES)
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
	"errors"
	"fmt"
	"github.com/SENERGY-Platform/analytics-flow-engine/pkg/deployment"
	"slices"
	"time"

	"encoding/json"

	"github.com/SENERGY-Platform/analytics-flow-engine/lib"
	"github.com/SENERGY-Platform/analytics-flow-engine/lib/access"
	"github.com/SENERGY-Platform/analytics-flow-engine/lib/exports"
	"github.com/SENERGY-Platform/analytics-flow-engine/pkg/baggage"
	kubernetes_api "github.com/SENERGY-Platform/analytics-flow-engine/pkg/kubernetes-api"
	"github.com/SENERGY-Platform/analytics-flow-engine/pkg/util"
	parser "github.com/SENERGY-Platform/analytics-parser/lib"
	pipe "github.com/SENERGY-Platform/analytics-pipeline/lib"
	permV2 "github.com/SENERGY-Platform/permissions-v2/pkg/client"
	"github.com/google/uuid"

	deploymentLocationLib "github.com/SENERGY-Platform/analytics-fog-lib/lib/location"
	upstreamLib "github.com/SENERGY-Platform/analytics-fog-lib/lib/upstream"
)

type FlowEngine struct {
	driver                  Driver
	parsingService          ParsingApiService
	permissionService       PermissionApiService
	kafak2mqttService       Kafka2MqttApiService
	deviceRepositoryService DeviceRepositoryService
	pipelineService         PipelineApiService
	// exportLister looks up the exports of imports. Nil when no analytics-serving
	// endpoint is configured; operators then read imports from Kafka.
	exportLister exports.Lister
	// mqtt carries the commands to the fog agents.
	mqtt Publisher
	// locks is shared by every copy of the engine; the router hands each handler one.
	locks *pipelineLocks
	// registryRetryInterval is the pause between tries of an update's final registry write.
	registryRetryInterval time.Duration
}

const (
	registryUpdateAttempts       = 3
	defaultRegistryRetryInterval = 500 * time.Millisecond
)

func NewFlowEngine(
	driver Driver,
	parsingService ParsingApiService,
	permissionService PermissionApiService,
	kafak2mqttService Kafka2MqttApiService,
	deviceRepositoryService DeviceRepositoryService,
	pipelineService PipelineApiService,
	exportLister exports.Lister,
	mqtt Publisher) *FlowEngine {
	f := &FlowEngine{
		driver:                  driver,
		parsingService:          parsingService,
		permissionService:       permissionService,
		kafak2mqttService:       kafak2mqttService,
		deviceRepositoryService: deviceRepositoryService,
		pipelineService:         pipelineService,
		exportLister:            exportLister,
		mqtt:                    mqtt,
		locks:                   newPipelineLocks(),
		registryRetryInterval:   defaultRegistryRetryInterval,
	}
	return f
}

// Sync runs the startup sync once the engine is built. A failure is logged and does
// not stop the service.
func (f *FlowEngine) Sync() {
	if err := f.syncPipelines(); err != nil {
		util.Logger.Error("failed to sync pipelines", "error", err)
	}
}

// deploymentContext keeps the values of ctx — the trace and the baggage — but drops
// its cancellation.
//
// Applied once, at the top of each method that changes something, and to the whole
// method rather than to individual calls inside it. Starting, updating and deleting
// a pipeline each write to two places that have to agree: the Kubernetes cluster and
// the pipeline registry. A cancellation landing between them leaves them
// disagreeing, and the disagreements are not harmless:
//
//   - Delete: the deployment is gone, the registry entry is not, and the startup
//     sync recreates the deployment. A deleted pipeline comes back.
//   - Start: the operators run, but the registry never gets the fog topics, the
//     downstream instance ids or the baggage. Nothing repairs that.
//   - The rollback of a failed start, and the teardown of a forwarding instance,
//     have to run exactly when the request is already going wrong.
//
// Doing the work nobody is waiting for any more is the cheaper failure. The read
// paths — GetPipelineStatus, GetPipelinesStatus — stay cancellable, because an
// abandoned read costs nothing and leaves nothing behind.
func deploymentContext(ctx context.Context) context.Context {
	return context.WithoutCancel(ctx)
}

// checker binds ctx to the permission service.
//
// lib/access is a separate module, shared with the Operator Development
// Environment, and its Checker interface has no context. Rather than change that
// interface and break the other consumer, the context is bound here, so the calls
// it makes still carry the trace and the baggage.
func (f *FlowEngine) checker(ctx context.Context) access.Checker {
	return boundChecker{ctx: ctx, service: f.permissionService}
}

type boundChecker struct {
	ctx     context.Context
	service PermissionApiService
}

func (b boundChecker) UserHasExecuteAccess(resource string, ids []string, authorization string) (bool, error) {
	return b.service.UserHasExecuteAccess(b.ctx, resource, ids, authorization)
}

// syncPipelines runs at startup, outside any request. It recreates deployments the
// registry knows about but the cluster does not — including their baggage labels,
// which is the reason the baggage is stored on the pipeline rather than only read
// off the request that created it.
func (f *FlowEngine) syncPipelines() (err error) {
	// No request to inherit from, and nothing to cancel this: it runs once while the
	// service starts up, and it recreates deployments, so it is a write path too.
	startupCtx := context.Background()
	util.Logger.InfoContext(startupCtx, "syncing pipelines")
	pipelines, err := f.pipelineService.GetPipelinesAdmin(startupCtx)
	if err != nil {
		return err
	}
	statusTemp, err := f.driver.GetPipelinesStatus(startupCtx)
	if err != nil {
		return err
	}

	registered := make([]string, 0, len(pipelines))
	byId := make(map[string]pipe.Pipeline, len(pipelines))
	for _, pipeline := range pipelines {
		// A pipeline of fog operators only has no deployment to be missing.
		if _, cloudOperators := seperateOperators(pipeline); len(cloudOperators) == 0 {
			continue
		}
		registered = append(registered, pipeline.Id)
		if _, seen := byId[pipeline.Id]; !seen {
			byId[pipeline.Id] = pipeline
		}
	}
	var inCluster, foreign []string
	for _, status := range statusTemp {
		if id, ok := kubernetes_api.PipelineIdFromDeploymentName(status.Name); ok {
			inCluster = append(inCluster, id)
		} else {
			foreign = append(foreign, status.Name)
		}
	}
	missing, extra := diffPipelineIds(registered, inCluster)
	// A failed rebuild is logged and the next pipeline still gets its turn; otherwise
	// one broken pipeline would keep all later ones down until the next restart.
	var failed []error
	if len(missing) > 0 {
		util.Logger.WarnContext(startupCtx, "found missing pipelines")
		for _, id := range missing {
			item := byId[id]
			item.Image = ""
			// The pipeline's own stored baggage, so these lines carry the same context
			// as the ones the original request wrote. This is the case they are read in.
			ctx := baggage.WithStored(startupCtx, item.Baggage)
			util.Logger.WarnContext(ctx, "trying to recreate pipeline", "pipeline", redactPipeline(item))
			unlock := f.locks.lock(id)
			rebuildErr := f.rebuildDeployment(ctx, item)
			unlock()
			if rebuildErr != nil {
				util.Logger.ErrorContext(ctx, "failed to recreate pipeline", "pipeline", item.Id, "error", rebuildErr)
				failed = append(failed, fmt.Errorf("pipeline %s: %w", item.Id, rebuildErr))
			}
		}
	}

	if len(extra) > 0 || len(foreign) > 0 {
		util.Logger.WarnContext(startupCtx, "found extra pipelines")
		for _, id := range extra {
			util.Logger.WarnContext(startupCtx, "extra deployment", "deployment", kubernetes_api.DeploymentName(id))
		}
		for _, name := range foreign {
			util.Logger.WarnContext(startupCtx, "extra deployment", "deployment", name)
		}
	}
	return errors.Join(failed...)
}

// rebuildDeployment recreates only the cloud deployment of a pipeline. Forwarding and
// fog operators stay as they are: the sync has no token to store new forwarding
// instance ids in the registry, so the stored ones must stay valid.
func (f *FlowEngine) rebuildDeployment(ctx context.Context, pipeline pipe.Pipeline) error {
	_, cloudOperators := seperateOperators(pipeline)
	// The volumes stay: they hold the operators' state, and CreateOperators reuses them.
	if err := f.driver.DeleteOperatorsKeepingVolumes(ctx, pipeline.Id, cloudOperators); err != nil && !errors.As(err, new(*lib.NotFoundError)) {
		return fmt.Errorf("failed to stop operators: %w", err)
	}
	pipeConfig := f.createPipelineConfig(pipeline)
	pipeConfig.UserId = pipeline.UserId
	if err := f.createCloudOperators(ctx, pipeline.Id, cloudOperators, pipeConfig); err != nil {
		return fmt.Errorf("failed to start operators: %w", err)
	}
	return nil
}

func (f *FlowEngine) StartPipeline(ctx context.Context, pipelineRequest lib.PipelineRequest, userId string, token string) (pipeline *pipe.Pipeline, err error) {
	ctx = deploymentContext(ctx)
	util.Logger.DebugContext(ctx, "engine - start pipeline: "+pipelineRequest.Id)
	pipeline, err = f.setupPipeline(ctx, pipelineRequest, userId, token)
	if err != nil {
		return
	}

	id, err := f.pipelineService.RegisterPipeline(ctx, pipeline, userId, token)
	if err != nil {
		return
	}
	pipeline.Id = id.String()
	// The registry takes the owner from the request, not from this field, but
	// startOperators and stopOperators address the fog and kafka2mqtt by it.
	pipeline.UserId = userId

	// The pipeline id only exists now, so it joins the baggage here rather than in
	// the middleware. From this point on every log line of this request names the
	// pipeline it is about, and the operators are labelled with it too.
	ctx = withPipelineIdInBaggage(ctx, pipeline.Id)
	pipeline.Baggage = baggage.FromContext(ctx)

	pipeline.Operators = addPipelineIDToFogTopic(pipeline.Operators, pipeline.Id)
	pipeConfig := f.createPipelineConfig(*pipeline)
	pipeConfig.UserId = userId
	started, err := f.startOperators(ctx, *pipeline, pipeConfig, token)
	if err != nil {
		f.rollBackStart(ctx, *pipeline, started, userId, token)
		return
	}
	pipeline.Operators = started
	err = f.pipelineService.UpdatePipeline(ctx, pipeline, userId, token) //update is needed to set correct fog output topics (with pipeline ID) and instance id for downstream config of fog operators
	if err != nil {
		// Without this update the registry holds no forwarding instance ids, so nothing
		// could ever remove those instances again.
		f.rollBackStart(ctx, *pipeline, started, userId, token)
		return
	}
	util.Logger.DebugContext(ctx, "started pipeline: "+pipeline.Id, "pipeline", redactPipeline(*pipeline))
	return
}

// rollBackStart removes what a failed start created: the operators, not only the
// registry entry, or the deployment and forwarding instances run on with nothing
// pointing at them.
func (f *FlowEngine) rollBackStart(ctx context.Context, pipeline pipe.Pipeline, started []pipe.Operator, userId, token string) {
	f.removeStarted(ctx, pipeline, started, token)
	if delErr := f.pipelineService.DeletePipeline(ctx, pipeline.Id, userId, token); delErr != nil {
		util.Logger.ErrorContext(ctx, "failed to rollback pipeline registration", "error", delErr)
	}
}

// removeStarted stops the operators a startOperators call returned, including those of
// a failed call; their forwarding instance ids are only known from that return value.
func (f *FlowEngine) removeStarted(ctx context.Context, pipeline pipe.Pipeline, started []pipe.Operator, token string) {
	if len(started) == 0 {
		return
	}
	pipeline.Operators = started
	if stopErr := f.stopOperatorsWith(ctx, pipeline, token, true); stopErr != nil {
		util.Logger.ErrorContext(ctx, "failed to roll back the started operators", "error", stopErr)
	}
}

// withPipelineIdInBaggage adds the pipeline id to the baggage of ctx.
//
// A failure here is logged rather than returned: the id is a uuid and cannot be
// rejected as a baggage value, and a pipeline that starts correctly must not be
// refused over a log annotation.
func withPipelineIdInBaggage(ctx context.Context, pipelineId string) context.Context {
	withId, err := baggage.WithValue(ctx, baggage.PipelineIdKey, pipelineId)
	if err != nil {
		util.Logger.WarnContext(ctx, "could not add the pipeline id to the baggage",
			"error", err, "pipelineId", pipelineId)
		return ctx
	}
	return withId
}

func (f *FlowEngine) UpdatePipeline(ctx context.Context, pipelineRequest lib.PipelineRequest, userId string, token string) (pipeline *pipe.Pipeline, err error) {
	ctx = withPipelineIdInBaggage(deploymentContext(ctx), pipelineRequest.Id)
	util.Logger.DebugContext(ctx, "engine - update pipeline: "+pipelineRequest.Id)
	defer f.locks.lock(pipelineRequest.Id)()
	oldPipeline, err := f.pipelineService.GetPipeline(ctx, pipelineRequest.Id, userId, token)
	if err != nil {
		return
	}
	if err = f.requirePipelinePermission(ctx, oldPipeline.Id, permV2.Write, token); err != nil {
		return
	}

	pipeline, err = f.setupPipeline(ctx, pipelineRequest, userId, token)
	if err != nil {
		return
	}

	// The stored baggage is the base and this request's is laid over it: otelx adds
	// user_id and username to every request, so an update from any other caller
	// would otherwise silently drop a smart service instance id set at creation.
	pipeline.Baggage = baggage.Merge(oldPipeline.Baggage, baggage.FromContext(ctx))

	// If consume all messages is the same, we can reuse the application IDs
	if pipeline.ConsumeAllMessages == oldPipeline.ConsumeAllMessages {
		oldAppIds := make(map[string]uuid.UUID)
		for _, op := range oldPipeline.Operators {
			oldAppIds[op.Id] = op.ApplicationId
		}
		for i := range pipeline.Operators {
			if appId, exists := oldAppIds[pipeline.Operators[i].Id]; exists {
				pipeline.Operators[i].ApplicationId = appId
			}
		}
	}

	err = f.stopOperators(ctx, oldPipeline, token)
	if err != nil {
		util.Logger.ErrorContext(ctx, "cannot stop operators", "error", err)
		return
	}

	pipeline.Id = oldPipeline.Id
	// The owner, not the caller: the registry keeps the owner, and fog commands and
	// kafka2mqtt instances must belong to whom a later stop addresses.
	pipeline.UserId = oldPipeline.UserId
	pipeline.Operators = addPipelineIDToFogTopic(pipeline.Operators, pipeline.Id)
	pipeConfig := f.createPipelineConfig(*pipeline)
	pipeConfig.UserId = userId
	started, err := f.startOperators(ctx, *pipeline, pipeConfig, token)
	if err != nil {
		util.Logger.ErrorContext(ctx, "failed to start new operators, attempting to restart old pipeline", "error", err)
		f.removeStarted(ctx, *pipeline, started, token)
		f.restartOldPipeline(ctx, oldPipeline, userId, token)
		return nil, fmt.Errorf("failed to start operators: %w", err)
	}
	pipeline.Operators = started
	// The original error is kept rather than retry's summary, so its type still decides
	// the HTTP status.
	var updateErr error
	_ = retry(ctx, registryUpdateAttempts, f.registryRetryInterval, func() error {
		updateErr = f.pipelineService.UpdatePipeline(ctx, pipeline, userId, token)
		return updateErr
	})
	if updateErr != nil {
		// The registry still names the old version, so the new one has to go and the old
		// one comes back, as after a failed start of the new version.
		util.Logger.ErrorContext(ctx, "failed to store the updated pipeline, attempting to restart old pipeline", "error", updateErr)
		f.removeStarted(ctx, *pipeline, started, token)
		f.restartOldPipeline(ctx, oldPipeline, userId, token)
		return nil, fmt.Errorf("failed to store the updated pipeline: %w", updateErr)
	}
	util.Logger.DebugContext(ctx, "updated pipeline: "+pipeline.Id, "pipeline", redactPipeline(*pipeline))
	return
}

// restartOldPipeline brings back the version a failed update stopped. Stopping it
// removed the forwarding instances the registry names, so the new ones are stored.
func (f *FlowEngine) restartOldPipeline(ctx context.Context, oldPipeline pipe.Pipeline, userId, token string) {
	oldConfig := f.createPipelineConfig(oldPipeline)
	oldConfig.UserId = oldPipeline.UserId
	started, err := f.startOperators(ctx, oldPipeline, oldConfig, token)
	if err != nil {
		util.Logger.ErrorContext(ctx, "CRITICAL: failed to restart old pipeline", "error", err)
		f.removeStarted(ctx, oldPipeline, started, token)
		return
	}
	oldPipeline.Operators = started
	if err = f.pipelineService.UpdatePipeline(ctx, &oldPipeline, userId, token); err != nil {
		util.Logger.ErrorContext(ctx, "CRITICAL: restarted old pipeline but could not store its forwarding instances", "error", err)
	}
}

func (f *FlowEngine) setupPipeline(ctx context.Context, pipelineRequest lib.PipelineRequest, userId, token string) (*pipe.Pipeline, error) {
	parsedPipeline, err := f.parsingService.GetPipeline(ctx, pipelineRequest.FlowId, userId, token)
	if err != nil {
		return nil, err
	}

	if err = f.checkAccess(ctx, pipelineRequest, parsedPipeline.Operators, token); err != nil {
		return nil, lib.NewForbiddenError(fmt.Errorf("checkAccess failed: %w", err))
	}

	pipeline := setPipelineModel(pipelineRequest, parsedPipeline)
	tmpPipeline := createOperatorConfig(parsedPipeline)

	configuredOperators, err := addOperatorConfigs(ctx, pipelineRequest, tmpPipeline, f.deviceRepositoryService, userId, token)
	if err != nil {
		return nil, err
	}
	pipeline.Operators = configuredOperators

	// Only here are the input topics final. checkAccess above authorized the flow
	// and the operators, which the request names directly; what a topic reads is
	// decided by the parser and by addOperatorConfigs together, so checking the
	// request would leave whatever those two add unchecked.
	if err = f.checkTopicAccess(ctx, pipeline.Operators, token); err != nil {
		return nil, lib.NewForbiddenError(fmt.Errorf("checkAccess failed: %w", err))
	}

	f.setPlatformOperatorConfig(pipeline.Operators)

	if err = f.setImportExports(ctx, pipeline.Operators, token); err != nil {
		return nil, err
	}

	return pipeline, nil
}

// setPlatformOperatorConfig removes from every cloud operator the config keys only
// the platform may set. A cloud operator gets its DSN as TS_CONN from a Secret (see
// the Kubernetes driver), and a ts_conn out of the user's node config would point it
// at a database this deployment never chose.
//
// Fog operators are left alone: they run on hardware the platform does not own and
// get no platform DSN either way.
func (f *FlowEngine) setPlatformOperatorConfig(operators []pipe.Operator) {
	for i := range operators {
		if operators[i].DeploymentType == deploymentLocationLib.Local {
			continue
		}
		delete(operators[i].Config, OperatorConfigTsConn)
	}
}

// checkTopicAccess authorizes what the operators are about to read.
//
// Shared with the Operator Development Environment, which builds the same input
// topics from an experiment rather than from a pipeline request. Operator Lib
// reads whatever its topics name over a shared database credential and checks
// nothing itself, so this is the only place the rule is applied for a deployment.
func (f *FlowEngine) checkTopicAccess(ctx context.Context, operators []pipe.Operator, token string) error {
	internal := make([]string, 0, len(operators))
	for _, operator := range operators {
		internal = append(internal, operator.Id)
	}
	for _, operator := range operators {
		err := access.CheckTopics(f.checker(ctx), token, operator.InputTopics,
			access.Options{InternalOperatorIDs: internal})
		if err != nil {
			return fmt.Errorf("operator %s: %w", operator.Id, err)
		}
	}
	return nil
}

// requirePipelinePermission refuses up front what the registry would refuse only after
// the operators were stopped. The registry needs write to update and administrate to
// delete; read, which GetPipeline checks, is not enough for either.
func (f *FlowEngine) requirePipelinePermission(ctx context.Context, pipelineId string, permission permV2.Permission, token string) error {
	ok, err := f.permissionService.UserHasPipelinePermission(ctx, pipelineId, permission, token)
	if err != nil {
		return fmt.Errorf("check permission %c on pipeline %s: %w", permission, pipelineId, err)
	}
	if !ok {
		return lib.NewForbiddenError(fmt.Errorf("missing permission %c on pipeline %s", permission, pipelineId))
	}
	return nil
}

// DeletePipeline removes the registry entry last: it is what a retry needs to find the
// operators again. Cluster objects already gone count as removed; a kafka2mqtt 404 does
// not, since kafka2mqtt also answers a missing right with 404.
func (f *FlowEngine) DeletePipeline(ctx context.Context, id string, userId string, token string) (err error) {
	ctx = withPipelineIdInBaggage(deploymentContext(ctx), id)
	util.Logger.DebugContext(ctx, "engine - delete pipeline: "+id)
	defer f.locks.lock(id)()
	pipeline, err := f.pipelineService.GetPipeline(ctx, id, userId, token)
	if err != nil {
		return
	}
	if err = f.requirePipelinePermission(ctx, id, permV2.Administrate, token); err != nil {
		return
	}
	err = f.stopOperators(ctx, pipeline, token)
	if err != nil {
		return
	}
	util.Logger.DebugContext(ctx, "removed all operators for pipeline: "+id)
	return f.pipelineService.DeletePipeline(ctx, id, userId, token)
}

func (f *FlowEngine) GetPipelineStatus(ctx context.Context, id, userId, token string) (status lib.PipelineStatus, err error) {
	ctx = withPipelineIdInBaggage(ctx, id)
	_, err = f.pipelineService.GetPipeline(ctx, id, userId, token)
	if err != nil {
		return
	}
	status, err = f.driver.GetPipelineStatus(ctx, id)
	return
}

func (f *FlowEngine) GetPipelinesStatus(ctx context.Context, ids []string, userId, token string) (status []lib.PipelineStatus, err error) {
	statusTemp, err := f.driver.GetPipelinesStatus(ctx)
	if err != nil {
		return
	}
	pipes, err := f.pipelineService.GetPipelines(ctx, userId, token)
	if err != nil {
		return
	}
	for _, stat := range statusTemp {
		idx := slices.IndexFunc(pipes, func(p pipe.Pipeline) bool { return kubernetes_api.DeploymentName(p.Id) == stat.Name })
		if idx != -1 {
			stat.Name = pipes[idx].Id
			status = append(status, stat)
		}
	}
	if len(ids) > 0 {
		statusTemp = status
		status = nil
		for _, id := range ids {
			idx := slices.IndexFunc(statusTemp, func(t lib.PipelineStatus) bool { return t.Name == id })
			if idx != -1 {
				status = append(status, statusTemp[idx])
			}
		}
	}
	return
}

func (f *FlowEngine) checkAccess(ctx context.Context, pipelineRequest lib.PipelineRequest, operators map[string]parser.Operator, token string) error {
	// What the request names directly. The ids its inputs name are authorized in
	// checkTopicAccess instead, against the parsed topics rather than the request,
	// because those are what the operators actually read.
	if err := access.Check(f.checker(ctx), token,
		access.ResourceFlows, []string{pipelineRequest.FlowId}); err != nil {
		return err
	}

	if len(operators) > 0 {
		operatorIds := make([]string, 0, len(operators))
		for _, op := range operators {
			operatorIds = append(operatorIds, op.OperatorId)
		}
		ok, err := f.permissionService.UserHasExecuteAccess(ctx, access.ResourceOperators, operatorIds, token)
		if err != nil {
			return err
		}
		if !ok {
			return errors.New("engine - user does not have the rights to execute one or more operators")
		}
	}

	return nil
}

func addPipelineIDToFogTopic(operators []pipe.Operator, pipelineId string) (newOperators []pipe.Operator) {
	// Input and Output Topics are set during parsing where pipeline ID is not available
	for _, operator := range operators {
		if operator.DeploymentType == deploymentLocationLib.Local {
			operator.OutputTopic = operator.OutputTopic + pipelineId

			var inputTopicsWithID []pipe.InputTopic
			for _, inputTopic := range operator.InputTopics {
				if inputTopic.FilterType == "OperatorId" {
					inputTopic.Name += pipelineId
				}
				inputTopicsWithID = append(inputTopicsWithID, inputTopic)
			}
			operator.InputTopics = inputTopicsWithID
		}
		newOperators = append(newOperators, operator)
	}
	return
}

func seperateOperators(pipeline pipe.Pipeline) (localOperators []pipe.Operator, cloudOperators []pipe.Operator) {
	for _, operator := range pipeline.Operators {
		switch operator.DeploymentType {
		case "local":
			localOperators = append(localOperators, operator)
			break
		default:
			cloudOperators = append(cloudOperators, operator)
			break
		}
	}
	return
}

func setPipelineModel(pipelineRequest lib.PipelineRequest, parsedPipeline parser.Pipeline) *pipe.Pipeline {
	pipeline := &pipe.Pipeline{}
	pipeline.Name = pipelineRequest.Name
	pipeline.Description = pipelineRequest.Description
	pipeline.FlowId = parsedPipeline.FlowId
	pipeline.Image = parsedPipeline.Image
	pipeline.WindowTime = pipelineRequest.WindowTime
	pipeline.MergeStrategy = pipelineRequest.MergeStrategy
	pipeline.ConsumeAllMessages = pipelineRequest.ConsumeAllMessages
	pipeline.Metrics = pipelineRequest.Metrics
	return pipeline
}

// stopOperators removes the cloud-to-fog forwarding before the deployment: kafka2mqtt
// refuses a caller without administrate on an instance, and that refusal must leave the
// cluster untouched.
func (f *FlowEngine) stopOperators(ctx context.Context, pipeline pipe.Pipeline, token string) error {
	return f.stopOperatorsWith(ctx, pipeline, token, false)
}

// stopOperatorsWith with rollback set also removes the deployment after a failed
// forwarding removal, since a rollback undoes what the same request has just created.
func (f *FlowEngine) stopOperatorsWith(ctx context.Context, pipeline pipe.Pipeline, token string, rollback bool) error {
	localOperators, cloudOperators := seperateOperators(pipeline)
	util.Logger.DebugContext(ctx, "engine - stop operators for pipeline: "+pipeline.Id, "localOperators", localOperators, "cloudOperators", redactOperators(cloudOperators))

	if len(cloudOperators) > 0 {
		forwardingErr := f.disableCloudToFogForwarding(ctx, cloudOperators, pipeline.Id, pipeline.UserId, token)
		if forwardingErr != nil {
			util.Logger.ErrorContext(ctx, "cannot disable cloud2fog forwarding", "error", forwardingErr)
			if !rollback {
				return forwardingErr
			}
		}
		// Operators already gone count as removed.
		if err := f.driver.DeleteOperators(ctx, pipeline.Id, cloudOperators); err != nil && !errors.As(err, new(*lib.NotFoundError)) {
			return errors.Join(forwardingErr, err)
		}
		if forwardingErr != nil {
			return forwardingErr
		}
	}

	if len(localOperators) > 0 {
		for _, operator := range localOperators {
			util.Logger.DebugContext(ctx, "engine - stop local Operator: "+operator.Name)
			err := f.stopFogOperator(ctx, pipeline.Id,
				operator, pipeline.UserId)
			if err != nil {
				return err
			}
			err = f.disableFogToCloudForwarding(ctx, operator, pipeline.Id, pipeline.UserId, token)
			if err != nil {
				return err
			}
		}
	}
	return nil
}

// startOperators returns the started operators with their forwarding instance ids. On
// failure it returns those that may be started in part, for removeStarted.
func (f *FlowEngine) startOperators(ctx context.Context, pipeline pipe.Pipeline, pipeConfig deployment.PipelineConfig, token string) (started []pipe.Operator, err error) {
	localOperators, cloudOperators := seperateOperators(pipeline)
	// An instance id read from the registry names an instance the stop already removed;
	// cleared, an operator whose forwarding was not started yet is skipped by the stop.
	for i := range cloudOperators {
		cloudOperators[i].DownstreamConfig.InstanceID = ""
	}

	if len(cloudOperators) > 0 {
		err = f.createCloudOperators(ctx, pipeline.Id, cloudOperators, pipeConfig)
		if err != nil {
			util.Logger.ErrorContext(ctx, "cannot start cloud operators", "error", err)
			return cloudOperators, err
		}
		util.Logger.DebugContext(ctx, "engine - successfully started cloud operators - "+pipeline.Id)
		cloudOperatorsWithDownstreamID, err2 := f.enableCloudToFogForwarding(ctx, cloudOperators, pipeline.Id, pipeline.UserId, token)
		started = append(started, cloudOperatorsWithDownstreamID...)
		if err2 != nil {
			util.Logger.ErrorContext(ctx, "cannot enable cloud2fog forwarding", "error", err2)
			err = err2
			return
		}
	}
	if len(localOperators) > 0 {
		for _, operator := range localOperators {
			util.Logger.DebugContext(ctx, "try to start local operator: "+operator.Name+" for pipeline: "+pipeline.Id)
			started = append(started, operator)
			err = f.startFogOperator(ctx, operator, pipeConfig, pipeline.UserId)
			if err != nil {
				util.Logger.ErrorContext(ctx, "cannot start local operator", "error", err, "operator", operator)
				return
			}
			util.Logger.DebugContext(ctx, "engine - successfully started local operator: "+operator.Name+" for pipeline: "+pipeline.Id)

			err = f.enableFogToCloudForwarding(ctx, operator, pipeline.Id, pipeline.UserId)
			if err != nil {
				return
			}
		}
	}
	return
}

// createCloudOperators creates the pipeline deployment, retrying what may pass on a
// later attempt.
func (f *FlowEngine) createCloudOperators(ctx context.Context, pipelineId string, cloudOperators []pipe.Operator, pipeConfig deployment.PipelineConfig) error {
	util.Logger.DebugContext(ctx, "try to start cloud operators")
	return retry(ctx, 6, 10*time.Second, func() error {
		err := f.driver.CreateOperators(ctx, pipelineId, cloudOperators, pipeConfig)
		// The driver already waited its full budget for the claim or the old
		// deployment; another attempt would hold this non-cancellable call for that
		// long again.
		if errors.Is(err, deployment.ErrVolumeStillTerminating) || errors.Is(err, kubernetes_api.ErrDeploymentStillTerminating) {
			return permanentError{err}
		}
		return err
	})
}

// enableCloudToFogForwarding returns every operator, also on failure, with the instance
// ids created so far.
func (f *FlowEngine) enableCloudToFogForwarding(ctx context.Context, operators []pipe.Operator, pipelineID, userID, token string) ([]pipe.Operator, error) {
	newOperators := slices.Clone(operators)
	for i := range newOperators {
		operator := &newOperators[i]
		if !operator.DownstreamConfig.Enabled {
			continue
		}
		util.Logger.DebugContext(ctx, "Try to enable Cloud2Fog Forwarding for operator: "+operator.Id)
		createdInstance, err := f.kafak2mqttService.StartOperatorInstance(ctx, operator.Name, operator.Id, pipelineID, userID, token)
		if err != nil {
			util.Logger.ErrorContext(ctx, "cannot enable cloud2fog forwarding", "error", err, "operator", redactOperator(*operator))
			return newOperators, err
		}
		operator.DownstreamConfig.InstanceID = createdInstance.Id
	}
	return newOperators, nil
}

func (f *FlowEngine) enableFogToCloudForwarding(ctx context.Context, operator pipe.Operator, _, userID string) error {
	if operator.UpstreamConfig.Enabled {
		util.Logger.DebugContext(ctx, "Try to enable Fog2Cloud Forwarding for operator: "+operator.Id)

		command := &upstreamLib.UpstreamControlMessage{
			OperatorOutputTopic: operator.OutputTopic,
		}
		message, err := json.Marshal(command)
		if err != nil {
			util.Logger.ErrorContext(ctx, "cannot unmarshal enable fog2cloud message for operator: "+operator.Name+" - "+operator.Id, "error", err)
			return err
		}
		topic := upstreamLib.GetUpstreamEnableCloudTopic(userID)
		util.Logger.DebugContext(ctx, "try to publish enable forwarding command for operator: "+operator.Name+" - "+operator.Id+" to topic: "+topic)
		err = f.mqtt.Publish(topic, string(message))
		if err != nil {
			util.Logger.ErrorContext(ctx, "cannot publish enable fog2cloud message for operator: "+operator.Name+" - "+operator.Id, "error", err)
			return err
		}
		util.Logger.DebugContext(ctx, "published enable forwarding command for operator: "+operator.Name+" - "+operator.Id+" to topic: "+topic)
	}
	return nil
}

func (f *FlowEngine) disableCloudToFogForwarding(ctx context.Context, operators []pipe.Operator, pipelineID, userID, token string) error {
	for _, operator := range operators {
		downstreamConfig := operator.DownstreamConfig
		if downstreamConfig.Enabled {
			util.Logger.DebugContext(ctx, "Try to disable Cloud2Fog Forwarding for operator: "+operator.Id)
			if downstreamConfig.InstanceID == "" {
				util.Logger.WarnContext(ctx, "No instance ID set for operator: "+operator.Id)
				continue
			}
			err := f.kafak2mqttService.RemoveInstance(ctx, downstreamConfig.InstanceID, pipelineID, userID, token)
			if err != nil {
				util.Logger.ErrorContext(ctx, "cannot disable cloud2fog forwarding", "error", err, "operator", redactOperator(operator))
				return err
			}
			util.Logger.DebugContext(ctx, "Disabled Cloud2Fog Forwarding for operator: "+operator.Id)
		} else {
			util.Logger.DebugContext(ctx, "Operator "+operator.Id+" has no downstream forwarding enabled")
		}
	}
	return nil
}

func (f *FlowEngine) disableFogToCloudForwarding(ctx context.Context, operator pipe.Operator, _, userID, _ string) error {
	if operator.UpstreamConfig.Enabled {
		command := &upstreamLib.UpstreamControlMessage{
			OperatorOutputTopic: operator.OutputTopic,
		}
		message, err := json.Marshal(command)
		if err != nil {
			util.Logger.ErrorContext(ctx, "cannot unmarshal disable fog2cloud message for operator: "+operator.Name+" - "+operator.Id, "error", err)
			return err
		}
		util.Logger.DebugContext(ctx, "try to publish disable forwarding command for operator: "+operator.Name+" - "+operator.Id)
		err = f.mqtt.Publish(upstreamLib.GetUpstreamDisableCloudTopic(userID), string(message))
		if err != nil {
			util.Logger.ErrorContext(ctx, "cannot publish disable fog2cloud message for operator: "+operator.Name+" - "+operator.Id, "error", err)
		}
	} else {
		util.Logger.DebugContext(ctx, "Operator "+operator.Id+" has no upstream forwarding enabled")
	}
	return nil
}

func (f *FlowEngine) createPipelineConfig(pipeline pipe.Pipeline) deployment.PipelineConfig {
	var pipeConfig = deployment.PipelineConfig{
		WindowTime:     pipeline.WindowTime,
		MergeStrategy:  pipeline.MergeStrategy,
		FlowId:         pipeline.FlowId,
		ConsumerOffset: "latest",
		Metrics:        true, // always enable metrics SNRGY-3068 pipeline.Metrics,
		PipelineId:     pipeline.Id,
		// Taken off the pipeline rather than off the request context, so that a
		// deployment recreated by syncPipelines gets the same labels as the one the
		// original request produced.
		Baggage: pipeline.Baggage,
	}
	if pipeline.ConsumeAllMessages {
		pipeConfig.ConsumerOffset = "earliest"
	}
	return pipeConfig
}
