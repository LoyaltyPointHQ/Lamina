{{/*
Expand the name of the chart.
*/}}
{{- define "lamina.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create a default fully qualified app name.
*/}}
{{- define "lamina.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- $name := default .Chart.Name .Values.nameOverride }}
{{- if contains $name .Release.Name }}
{{- .Release.Name | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{- define "lamina.metricsName" -}}
{{- printf "%s-metrics" (include "lamina.fullname" . | trunc 55 | trimSuffix "-") -}}
{{- end }}

{{/*
Create chart name and version as used by the chart label.
*/}}
{{- define "lamina.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels
*/}}
{{- define "lamina.labels" -}}
helm.sh/chart: {{ include "lamina.chart" . }}
{{ include "lamina.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
Selector labels
*/}}
{{- define "lamina.selectorLabels" -}}
app.kubernetes.io/name: {{ include "lamina.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/*
Create the name of the service account to use
*/}}
{{- define "lamina.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "lamina.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{/*
Detect if we're running on OpenShift
*/}}
{{- define "lamina.isOpenShift" -}}
{{- if eq .Values.platform.type "openshift" }}
{{- true }}
{{- else if eq .Values.platform.type "kubernetes" }}
{{- false }}
{{- else }}
{{- if .Capabilities.APIVersions.Has "route.openshift.io/v1" }}
{{- true }}
{{- else }}
{{- false }}
{{- end }}
{{- end }}
{{- end }}

{{/*
Determine if Ingress should be enabled
*/}}
{{- define "lamina.ingressEnabled" -}}
{{- if eq (toString .Values.ingress.enabled) "auto" }}
{{- if eq (include "lamina.isOpenShift" .) "true" }}
{{- false }}
{{- else }}
{{- true }}
{{- end }}
{{- else }}
{{- .Values.ingress.enabled }}
{{- end }}
{{- end }}

{{/*
Determine if Route should be enabled
*/}}
{{- define "lamina.routeEnabled" -}}
{{- if eq (toString .Values.route.enabled) "auto" }}
{{- if eq (include "lamina.isOpenShift" .) "true" }}
{{- true }}
{{- else }}
{{- false }}
{{- end }}
{{- else }}
{{- .Values.route.enabled }}
{{- end }}
{{- end }}

{{/*
Determine if ImageStream should be enabled
*/}}
{{- define "lamina.imageStreamEnabled" -}}
{{- if eq (toString .Values.imageStream.enabled) "auto" }}
{{- if eq (include "lamina.isOpenShift" .) "true" }}
{{- true }}
{{- else }}
{{- false }}
{{- end }}
{{- else }}
{{- .Values.imageStream.enabled }}
{{- end }}
{{- end }}

{{/*
Resolve the version shared by the upstream image and its ImageStream tag.
*/}}
{{- define "lamina.imageTag" -}}
{{- $tag := .Values.image.tag | default .Chart.AppVersion | toString -}}
{{- if and (eq $tag "latest") (eq (include "lamina.imageStreamEnabled" .) "true") -}}
{{- fail "image.tag must not be latest when ImageStream is enabled; use an immutable version tag" -}}
{{- end -}}
{{- $tag -}}
{{- end -}}

{{- define "lamina.sourceImage" -}}
{{- printf "%s:%s" .Values.image.repository (include "lamina.imageTag" .) -}}
{{- end -}}

{{/*
Get the image reference
*/}}
{{- define "lamina.image" -}}
{{- if eq (include "lamina.imageStreamEnabled" .) "true" }}
{{- $namespace := .Values.imageStream.namespace | default .Release.Namespace }}
{{- $imageName := .Values.imageStream.name | default (include "lamina.fullname" .) }}
{{- printf "image-registry.openshift-image-registry.svc:5000/%s/%s:%s" $namespace $imageName (include "lamina.imageTag" .) }}
{{- else }}
{{- include "lamina.sourceImage" . }}
{{- end }}
{{- end }}

{{/*
Lamina's Redis connection string always comes from a Secret. Select one source:
an existing Secret (for the Redis driver), explicit config, or the subchart.
*/}}
{{- define "lamina.redisSecretName" -}}
{{- $coordinator := .Values.config.StorageCoordinator | default dict -}}
{{- $redis := dig "Drivers" "Redis" (dict) $coordinator -}}
{{- $driver := $coordinator.Driver | default "InMemory" -}}
{{- range .Values.env -}}
{{- if eq (lower .name | replace "__" ":") "storagecoordinator:driver" -}}
{{- $driver = toString .value -}}
{{- end -}}
{{- end -}}
{{- if and .Values.secrets.existingSecret (or (eq (lower $driver) "redis") $redis.ConnectionString .Values.redis.enabled) -}}
{{- .Values.secrets.existingSecret -}}
{{- else if or $redis.ConnectionString .Values.redis.enabled -}}
{{- if not .Values.secrets.create -}}
{{- fail "Redis connection strings require secrets.create=true or secrets.existingSecret" -}}
{{- end -}}
{{- printf "%s-secrets" (include "lamina.fullname" .) -}}
{{- end -}}
{{- end -}}

{{- define "lamina.redisConnectionString" -}}
{{- $redis := dig "StorageCoordinator" "Drivers" "Redis" (dict) .Values.config -}}
{{- if $redis.ConnectionString -}}
{{- $redis.ConnectionString -}}
{{- else if .Values.redis.enabled -}}
{{- $serviceName := printf "%s-redis-master" .Release.Name -}}
{{- if .Values.redis.auth.enabled -}}
{{- if not .Values.redis.auth.password -}}
{{- fail "Redis authentication requires explicit Redis connection configuration or secrets.existingSecret when the subchart password is not supplied" -}}
{{- end -}}
{{- printf "%s:6379,password=%s" $serviceName .Values.redis.auth.password -}}
{{- else -}}
{{- printf "%s:6379" $serviceName -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/*
Avoid rendering aliases of the connection-string setting in a ConfigMap.
.NET configuration is case-insensitive and JSON keys can contain colons.
Require the chart's spelling of the driver key too, so selecting Redis cannot
bypass the existing-Secret wiring.
*/}}
{{- define "lamina.validateRedisConfigPaths" -}}
{{- range $key, $value := .node -}}
{{- $path := printf "%s%s" $.path $key -}}
{{- $normalized := lower $path -}}
{{- if and (eq $normalized "storagecoordinator:driver") (or (ne $path "StorageCoordinator:Driver") $.flattened (contains ":" $key)) -}}
{{- fail "Use the nested config.StorageCoordinator.Driver key to select a driver" -}}
{{- end -}}
{{- if or (eq $normalized "redis:connectionstring") (and (eq $normalized "storagecoordinator:drivers:redis:connectionstring") (ne $path "StorageCoordinator:Drivers:Redis:ConnectionString")) -}}
{{- fail "Use config.StorageCoordinator.Drivers.Redis.ConnectionString or secrets.existingSecret for the Redis connection string" -}}
{{- end -}}
{{- if and (eq $normalized "storagecoordinator:drivers:redis:connectionstring") (or $.flattened (contains ":" $key)) -}}
{{- fail "Use nested keys under config.StorageCoordinator.Drivers.Redis for the Redis connection string" -}}
{{- end -}}
{{- if kindIs "map" $value -}}
{{- include "lamina.validateRedisConfigPaths" (dict "node" $value "path" (printf "%s:" $path) "flattened" (or $.flattened (contains ":" $key))) -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/*
Whether the replicas coordinate through their own cluster (StorageCoordinator:Driver = Cluster).
*/}}
{{- define "lamina.clusterEnabled" -}}
{{- if eq (lower (toString (dig "StorageCoordinator" "Driver" "" .Values.config))) "cluster" }}true{{- end }}
{{- end }}

{{/*
Whether background task leadership uses Kubernetes Leases.
*/}}
{{- define "lamina.kubernetesLeadership" -}}
{{- if eq (lower (toString (dig "BackgroundLeadership" "Driver" "" .Values.config))) "kubernetes" }}true{{- end }}
{{- end }}

{{/*
Label selector of this release's pods, used for cluster discovery.
*/}}
{{- define "lamina.podSelector" -}}
app.kubernetes.io/name={{ include "lamina.name" . }},app.kubernetes.io/instance={{ .Release.Name }}
{{- end }}
