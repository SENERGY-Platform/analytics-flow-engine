# analytics-flow-engine

Generate swagger docs:

    swag init -g api.go -o docs -dir pkg/api --parseDependency --ot json

## Operator resources

Every operator container gets limits of 500m CPU and 512Mi memory and requests of 25m CPU and 128Mi memory. `OPERATOR_RESOURCES` (`operator_resources` in the config file) overrides them per image. It is a JSON object: the key is the image repository without tag or digest, the value holds any of `memory_limit`, `memory_request`, `cpu_limit` and `cpu_request` as Kubernetes quantities. A field left out keeps its default, and an image that is not listed keeps all of them.

    OPERATOR_RESOURCES='{"ghcr.io/senergy-platform/consumption-forecast-operator":{"memory_limit":"2Gi","memory_request":"1Gi"}}'

The service refuses to start if a quantity does not parse, a request is above its limit (defaults included, so `memory_request` of `1Gi` alone is rejected), or a key carries a tag or digest. A registry port in the key (`registry:5000/team/operator`) is fine.

## Operator timescale DSN

Cloud operators with a trusted image read history through a timescale DSN they get as the env var `TS_CONN`, by `secretKeyRef` to a Secret in the pipelines namespace. The engine only names the Secret and never holds the DSN, so it shows neither in the operator Deployments nor in the operator config (`CONFIG`); a `ts_conn` in a flow's node config is dropped. Fog operators get no DSN.

Any user can register an operator with an image of their own, so only images whose reference starts with a trusted prefix get `TS_CONN`; every other operator runs without it and has no database access. The prefix is matched against the image reference exactly as the operator stores it, without normalisation: a trusted image has to be written fully qualified (`ghcr.io/senergy-platform/adder:1`, not `senergy-platform/adder:1`). Each operator start logs at info level whether the operator got `TS_CONN` (`operator timescale access`, with operator id and image).

- `OPERATOR_TIMESCALE_SECRET_NAME` (`operator_timescale_secret_name`): name of the Secret. Required, the service refuses to start without it.
- `OPERATOR_TIMESCALE_SECRET_KEY` (`operator_timescale_secret_key`): key of the DSN in the Secret, default `TS_CONN`.
- `OPERATOR_TIMESCALE_TRUSTED_IMAGE_PREFIXES` (`operator_timescale_trusted_image_prefixes`): JSON array of image reference prefixes whose operators get `TS_CONN`, default `["ghcr.io/senergy-platform/"]`. Each prefix has to end in `/`, so `ghcr.io/senergy-platform/` does not also trust `ghcr.io/senergy-platform-x/`; the service refuses to start otherwise. `[]` gives no operator the DSN.

The Secret is provisioned with the deployment, not by the engine. The reference is not optional: if the Secret or key is missing, the operator pods fail to start and their events name it.

## Operator references in filterIds

An input of `filterType` `operatorId` names the operator it reads in `filterIds` as `<operator id>:<pipeline id>`, several of them separated by commas. A bare operator id refers to an operator of the same pipeline. The engine passes the value unchanged to the operator, whose Operator Lib reads it in that order.

Other services join the same two ids the other way round, `<pipeline id>:<operator id>`: the export filter of analytics-serving, the filter of kafka2mqtt-manager (this engine writes that one itself when it sets up cloud-to-fog forwarding), and `filter_ids` in process deployments. Both orders are in stored data, so neither can change, and a reference copied from one of those into a pipeline request arrives swapped.

A swapped reference fails the access check, because its operator id is checked as a pipeline id. Only after that refusal does the engine check whether the reference reads correctly turned round: the first part is a pipeline the caller may execute, and that pipeline has an operator with the second part as its id. A correct request costs no additional permission call. `SWAPPED_FILTER_ID_HANDLING` (`swapped_filter_id_handling`) decides what happens then:

- `reject` (default): the request fails with 400. The error names the reference, e.g. `operator input "pipe-9:src-op" looks like "<pipeline id>:<operator id>"; filterIds expects "<operator id>:<pipeline id>"`. That text is the response body; every other 400 of this API still answers `bad input`.
- `correct`: the engine turns the reference round before the pipeline is stored and deployed, so the registry and the operator config carry the corrected value, and checks access on it as on any other.

Both log a warning with the received value, and in `correct` mode the corrected one. A reference that reads as neither keeps the 403 of the access check. So does one that cannot be checked because permissions-v2 or the pipeline registry fails; the engine logs a warning then. An empty setting means `reject`, and the service refuses to start with any other value. Only POST and PUT `/pipeline` are checked: the startup sync recreates stored pipelines with the values they were stored with.
