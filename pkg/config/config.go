/*
 * Copyright 2025 InfAI (CC SES)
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

package config

import (
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode"

	sb_config_hdl "github.com/SENERGY-Platform/go-service-base/config-hdl"
	sb_config_types "github.com/SENERGY-Platform/go-service-base/config-hdl/types"
	"k8s.io/apimachinery/pkg/util/validation"
)

type MqttConfig struct {
	BrokerAddress  string                 `json:"broker_address" env_var:"BROKER_ADDRESS"`
	BrokerUser     string                 `json:"broker_user" env_var:"BROKER_USER"`
	BrokerPassword sb_config_types.Secret `json:"broker_password" env_var:"BROKER_PASSWORD"`
}

type LoggerConfig struct {
	Level string `json:"level" env_var:"LOGGER_LEVEL"`
}

// KubernetesConfig keeps the JSON keys and env names of the Rancher-era config, which
// the deployments still set.
type KubernetesConfig struct {
	NamespaceId    string  `json:"namespace_id" env_var:"RANCHER2_NAMESPACE_ID"`
	StorageDriver  *string `json:"storage_driver" env_var:"RANCHER2_STORAGE_DRIVER"`
	Zookeeper      string  `json:"zookeeper" env_var:"ZOOKEEPER"`
	KafkaBootstrap string  `json:"kafka_bootstrap" env_var:"KAFKA_BOOTSTRAP"`
}

type Config struct {
	Mqtt                        MqttConfig       `json:"mqtt" env_var:"MQTT_CONFIG"`
	Logger                      LoggerConfig     `json:"logger" env_var:"LOGGER_CONFIG"`
	URLPrefix                   string           `json:"url_prefix" env_var:"URL_PREFIX"`
	ServerPort                  int              `json:"server_port" env_var:"SERVER_PORT"`
	Kubernetes                  KubernetesConfig `json:"rancher2" env_var:"RANCHER2_CONFIG"`
	Debug                       bool             `json:"debug" env_var:"DEBUG"`
	ParserApiEndpoint           string           `json:"parser_api_endpoint" env_var:"PARSER_API_ENDPOINT"`
	PermissionApiEndpoint       string           `json:"permission_api_endpoint" env_var:"PERMISSION_API_ENDPOINT"`
	Kafka2MqttApiEndpoint       string           `json:"kafka2mqtt_api_endpoint" env_var:"KAFKA2MQTT_API_ENDPOINT"`
	DeviceRepositoryApiEndpoint string           `json:"device_repository_api_endpoint" env_var:"DEVICE_REPOSITORY_API_ENDPOINT"`
	PipelineApiEndpoint         string           `json:"pipeline_api_endpoint" env_var:"PIPELINE_API_ENDPOINT"`
	// AnalyticsServingApiEndpoint is where the exports of an import are looked up
	// at deployment, so an operator can read the import's history from timescale
	// instead of its short-lived Kafka topic. Empty, the default, switches the
	// lookup off: operators read imports from Kafka as before.
	AnalyticsServingApiEndpoint string `json:"analytics_serving_api_endpoint" env_var:"ANALYTICS_SERVING_API_ENDPOINT"`
	// OperatorTimescaleSecretName names the Secret in the pipelines namespace whose
	// key OperatorTimescaleSecretKey holds the DSN cloud operators read history
	// through. It reaches them as the env var TS_CONN by secretKeyRef, so the engine
	// never holds the DSN and the Deployment does not show it. No default: the
	// Secret is provisioned with the deployment, and the engine refuses to start
	// without its name.
	//
	// It stays one shared credential reaching every series (SNRGY-4637).
	OperatorTimescaleSecretName string `json:"operator_timescale_secret_name" env_var:"OPERATOR_TIMESCALE_SECRET_NAME"`
	OperatorTimescaleSecretKey  string `json:"operator_timescale_secret_key" env_var:"OPERATOR_TIMESCALE_SECRET_KEY"`
	// OperatorTimescaleTrustedImagePrefixes limits TS_CONN to operators whose image
	// reference starts with one of these prefixes, compared as written without any
	// normalisation; every other image gets no DSN. In the environment it is a JSON
	// array. Empty gives no operator the DSN.
	OperatorTimescaleTrustedImagePrefixes []string `json:"operator_timescale_trusted_image_prefixes" env_var:"OPERATOR_TIMESCALE_TRUSTED_IMAGE_PREFIXES"`
	// OtelEndpoint is the OTLP collector traces are exported to. Empty means the
	// in-cluster Jaeger the otelx default names, which is what every deployment
	// uses; the knob exists so a local run can point somewhere else instead of
	// exporting into a void.
	OtelEndpoint string `json:"otel_endpoint" env_var:"OTEL_ENDPOINT"`
	// OperatorResources overrides the resources of operator containers per image
	// repository (no tag, no digest); see OperatorResource. Images not named here
	// keep the defaults.
	OperatorResources map[string]OperatorResource `json:"operator_resources" env_var:"OPERATOR_RESOURCES"`
	// CleanupMinAge is how old the newest resource of a pipeline without registry entry
	// must be before the admin cleanup reports it, so that a pipeline still being set
	// up is never taken for an orphan.
	CleanupMinAge sb_config_types.Duration `json:"cleanup_min_age" env_var:"CLEANUP_MIN_AGE"`
	// CleanupMaxOrphanShare is the largest share of the pipeline ids in the cluster that
	// may lack a registry entry before the cleanup takes the registry for incomplete and
	// refuses; it is only applied when more than five pipeline ids are orphaned.
	CleanupMaxOrphanShare float64 `json:"cleanup_max_orphan_share" env_var:"CLEANUP_MAX_ORPHAN_SHARE"`
	// SwappedFilterIdHandling is what a pipeline request gets whose operator input
	// names "pipelineId:operatorId" where filterIds expects "operatorId:pipelineId":
	// SwappedFilterIdReject refuses it as a bad request, SwappedFilterIdCorrect swaps
	// the two ids back before anything is stored or deployed. Only requests are
	// looked at; the startup sync recreates stored pipelines as they are.
	SwappedFilterIdHandling SwappedFilterIdHandling `json:"swapped_filter_id_handling" env_var:"SWAPPED_FILTER_ID_HANDLING"`
}

// SwappedFilterIdHandling is a value of Config.SwappedFilterIdHandling.
type SwappedFilterIdHandling string

const (
	SwappedFilterIdReject  SwappedFilterIdHandling = "reject"
	SwappedFilterIdCorrect SwappedFilterIdHandling = "correct"
)

// DefaultCleanupMinAge is the default of CleanupMinAge.
const DefaultCleanupMinAge = 15 * time.Minute

// DefaultCleanupMaxOrphanShare is the default of CleanupMaxOrphanShare.
const DefaultCleanupMaxOrphanShare = 0.5

func New(path string) (*Config, error) {
	cfg := Config{
		Mqtt: MqttConfig{
			BrokerAddress:  "tcp://127.0.0.1:1883",
			BrokerUser:     "",
			BrokerPassword: "",
		},
		ServerPort: 8000,
		Debug:      false,
		Kubernetes: KubernetesConfig{
			Zookeeper:      "zookeeper.kafka:2181",
			KafkaBootstrap: "kafka.kafka:9092",
		},
		OperatorTimescaleSecretKey: DefaultOperatorTimescaleSecretKey,
		CleanupMinAge:              sb_config_types.Duration(DefaultCleanupMinAge),
		CleanupMaxOrphanShare:      DefaultCleanupMaxOrphanShare,
		SwappedFilterIdHandling:    SwappedFilterIdReject,
		// A fresh slice per call: a config file's array is decoded into this one in place.
		OperatorTimescaleTrustedImagePrefixes: []string{DefaultOperatorTimescaleTrustedImagePrefix},
	}
	err := sb_config_hdl.Load(&cfg, nil, envTypeParser, nil, path)
	if err == nil {
		err = ValidateOperatorResources(cfg.OperatorResources)
	}
	if err == nil {
		err = validateOperatorTimescaleSecret(cfg.OperatorTimescaleSecretName, cfg.OperatorTimescaleSecretKey)
	}
	if err == nil {
		err = validateTrustedImagePrefixes(cfg.OperatorTimescaleTrustedImagePrefixes)
	}
	if err == nil && cfg.CleanupMinAge < 0 {
		err = fmt.Errorf("cleanup_min_age (CLEANUP_MIN_AGE) is negative: %s", time.Duration(cfg.CleanupMinAge))
	}
	// Written as a negation, so NaN, which the environment parser accepts, is refused too.
	if err == nil && !(cfg.CleanupMaxOrphanShare > 0 && cfg.CleanupMaxOrphanShare <= 1) {
		err = fmt.Errorf("cleanup_max_orphan_share (CLEANUP_MAX_ORPHAN_SHARE) is %v, want 0 < x <= 1", cfg.CleanupMaxOrphanShare)
	}
	// The loader sets an env var that is present but empty, as a file sets "": both mean
	// the default here, not an unknown mode.
	if cfg.SwappedFilterIdHandling == "" {
		cfg.SwappedFilterIdHandling = SwappedFilterIdReject
	}
	if err == nil && cfg.SwappedFilterIdHandling != SwappedFilterIdReject && cfg.SwappedFilterIdHandling != SwappedFilterIdCorrect {
		err = fmt.Errorf("swapped_filter_id_handling (SWAPPED_FILTER_ID_HANDLING) is %q, want %q or %q",
			cfg.SwappedFilterIdHandling, SwappedFilterIdReject, SwappedFilterIdCorrect)
	}
	return &cfg, err
}

// DefaultOperatorTimescaleSecretKey is the key of the DSN in the operator timescale Secret.
const DefaultOperatorTimescaleSecretKey = "TS_CONN"

// DefaultOperatorTimescaleTrustedImagePrefix is the one image prefix whose operators
// get TS_CONN unless OperatorTimescaleTrustedImagePrefixes says otherwise.
const DefaultOperatorTimescaleTrustedImagePrefix = "ghcr.io/senergy-platform/"

// validateTrustedImagePrefixes requires every prefix to end in "/", so that it ends on
// a path boundary: "ghcr.io/senergy-platform" would also trust "ghcr.io/senergy-platform-x/".
// A leading "/" or whitespace never occurs in an image reference and is refused as a typo.
func validateTrustedImagePrefixes(prefixes []string) error {
	for _, prefix := range prefixes {
		if !strings.HasSuffix(prefix, "/") || strings.HasPrefix(prefix, "/") || strings.ContainsFunc(prefix, unicode.IsSpace) {
			return fmt.Errorf("operator_timescale_trusted_image_prefixes: %q is not an image prefix; "+
				"it must end in \"/\", not start with one and contain no whitespace", prefix)
		}
	}
	return nil
}

// validateOperatorTimescaleSecret checks the reference at startup. The API server
// accepts a Deployment naming a missing Secret and rejects an invalid name or key
// only per pipeline start, so a bad value would otherwise surface late.
func validateOperatorTimescaleSecret(name, key string) error {
	if name == "" {
		return errors.New("operator_timescale_secret_name (OPERATOR_TIMESCALE_SECRET_NAME) is empty; " +
			"cloud operators would start without a timescale DSN")
	}
	if msgs := validation.IsDNS1123Subdomain(name); len(msgs) > 0 {
		return fmt.Errorf("operator_timescale_secret_name %q is not a valid secret name: %s", name, strings.Join(msgs, "; "))
	}
	if msgs := validation.IsConfigMapKey(key); len(msgs) > 0 {
		return fmt.Errorf("operator_timescale_secret_key %q is not a valid secret key: %s", key, strings.Join(msgs, "; "))
	}
	return nil
}
