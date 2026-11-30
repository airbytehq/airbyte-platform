package tests

import (
	"testing"

	helmtests "github.com/airbytehq/airbyte-platform-internal/oss/charts/helm-tests"
	"github.com/stretchr/testify/assert"
	corev1 "k8s.io/api/core/v1"
)

func TestTemporalDisabled(t *testing.T) {
	opts := helmtests.BaseHelmOptions()
	opts.SetValues["temporal.enabled"] = "false"

	chartYaml, err := helmtests.RenderHelmChart(t, opts, chartPath, "airbyte", nil)
	assert.NoError(t, err)

	// Verify temporal resources are not created when disabled
	helmtests.AssertNoResource(t, chartYaml.String(), "Deployment", "airbyte-temporal")
	helmtests.AssertNoResource(t, chartYaml.String(), "Service", "airbyte-temporal")
	helmtests.AssertNoResource(t, chartYaml.String(), "ConfigMap", "airbyte-temporal-config")
}

func TestTemporalEnabled(t *testing.T) {
	opts := helmtests.BaseHelmOptions()
	opts.SetValues["temporal.enabled"] = "true"

	chartYaml, err := helmtests.RenderHelmChart(t, opts, chartPath, "airbyte", nil)
	assert.NoError(t, err)

	// Verify temporal resources are created when enabled
	assert.NotNil(t, helmtests.GetDeployment(chartYaml.String(), "airbyte-temporal"))
	assert.NotNil(t, helmtests.GetService(chartYaml.String(), "airbyte-temporal"))
}

func TestTemporalAutoSetup(t *testing.T) {
	t.Run("schema init container and namespace sidecar are rendered by default", func(tt *testing.T) {
		opts := helmtests.BaseHelmOptions()
		chartYaml, err := helmtests.RenderHelmChart(tt, opts, chartPath, "airbyte", nil)
		assert.NoError(tt, err)

		deploy := helmtests.GetDeployment(chartYaml.String(), "airbyte-temporal")
		assert.NotNil(tt, deploy)
		assert.Equal(tt, "temporalio/server:1.30.8", deploy.Spec.Template.Spec.Containers[0].Image)
		initContainers := deploy.Spec.Template.Spec.InitContainers
		assert.Len(tt, initContainers, 1)
		assert.Equal(tt, "temporal-schema-setup", initContainers[0].Name)
		assert.Equal(tt, "temporalio/admin-tools:1.30.8", initContainers[0].Image)
		initEnv := helmtests.EnvVarMap(initContainers[0].Env)
		for _, name := range []string{"DB", "POSTGRES_SEEDS", "DB_PORT", "POSTGRES_USER", "POSTGRES_PWD"} {
			assert.Contains(tt, initEnv, name)
		}

		containers := deploy.Spec.Template.Spec.Containers
		assert.Len(tt, containers, 2)
		assert.Equal(tt, "temporal-namespace-setup", containers[1].Name)
		assert.Equal(tt, "temporalio/admin-tools:1.30.8", containers[1].Image)
		assert.Contains(tt, containers[1].Command[2], "until temporal operator namespace describe --namespace default")
		assert.Equal(tt, "airbyte-temporal:7233", helmtests.EnvVarMap(containers[1].Env)["TEMPORAL_ADDRESS"].Value)
	})

	t.Run("admin-tools containers have default resources", func(tt *testing.T) {
		opts := helmtests.BaseHelmOptions()
		chartYaml, err := helmtests.RenderHelmChart(tt, opts, chartPath, "airbyte", nil)
		assert.NoError(tt, err)

		deploy := helmtests.GetDeployment(chartYaml.String(), "airbyte-temporal")
		assert.NotNil(tt, deploy)
		initContainer := deploy.Spec.Template.Spec.InitContainers[0]
		namespaceContainer := deploy.Spec.Template.Spec.Containers[1]

		for _, resources := range []corev1.ResourceRequirements{initContainer.Resources, namespaceContainer.Resources} {
			assert.Equal(tt, "50m", resources.Requests.Cpu().String())
			assert.Equal(tt, "64Mi", resources.Requests.Memory().String())
			assert.Equal(tt, "200m", resources.Limits.Cpu().String())
			assert.Equal(tt, "256Mi", resources.Limits.Memory().String())
		}
	})

	t.Run("admin-tools resource overrides apply to both containers", func(tt *testing.T) {
		opts := helmtests.BaseHelmOptions()
		opts.SetValues["temporal.adminTools.resources.limits.memory"] = "512Mi"
		chartYaml, err := helmtests.RenderHelmChart(tt, opts, chartPath, "airbyte", nil)
		assert.NoError(tt, err)

		deploy := helmtests.GetDeployment(chartYaml.String(), "airbyte-temporal")
		assert.NotNil(tt, deploy)
		assert.Equal(tt, "512Mi", deploy.Spec.Template.Spec.InitContainers[0].Resources.Limits.Memory().String())
		assert.Equal(tt, "512Mi", deploy.Spec.Template.Spec.Containers[1].Resources.Limits.Memory().String())
	})

	t.Run("admin-tools image tag follows the server tag by default", func(tt *testing.T) {
		opts := helmtests.BaseHelmOptions()
		opts.SetValues["temporal.image.tag"] = "1.30.9"
		chartYaml, err := helmtests.RenderHelmChart(tt, opts, chartPath, "airbyte", nil)
		assert.NoError(tt, err)

		deploy := helmtests.GetDeployment(chartYaml.String(), "airbyte-temporal")
		assert.NotNil(tt, deploy)
		assert.Equal(tt, "temporalio/admin-tools:1.30.9", deploy.Spec.Template.Spec.InitContainers[0].Image)
		assert.Equal(tt, "temporalio/admin-tools:1.30.9", deploy.Spec.Template.Spec.Containers[1].Image)
	})

	t.Run("admin-tools image tag can override the server tag", func(tt *testing.T) {
		opts := helmtests.BaseHelmOptions()
		opts.SetValues["temporal.image.tag"] = "1.30.9"
		opts.SetValues["temporal.adminTools.image.tag"] = "1.31.0"
		chartYaml, err := helmtests.RenderHelmChart(tt, opts, chartPath, "airbyte", nil)
		assert.NoError(tt, err)

		deploy := helmtests.GetDeployment(chartYaml.String(), "airbyte-temporal")
		assert.NotNil(tt, deploy)
		assert.Equal(tt, "temporalio/admin-tools:1.31.0", deploy.Spec.Template.Spec.InitContainers[0].Image)
		assert.Equal(tt, "temporalio/admin-tools:1.31.0", deploy.Spec.Template.Spec.Containers[1].Image)
	})

	t.Run("schema init container reads secrets from temporal-secrets", func(tt *testing.T) {
		opts := helmtests.BaseHelmOptions()
		opts.SetJsonValues["temporal.secrets"] = `{"POSTGRES_PWD":"foo"}`
		chartYaml, err := helmtests.RenderHelmChart(tt, opts, chartPath, "airbyte", nil)
		assert.NoError(tt, err)

		deploy := helmtests.GetDeployment(chartYaml.String(), "airbyte-temporal")
		assert.NotNil(tt, deploy)
		initEnv := helmtests.EnvVarMap(deploy.Spec.Template.Spec.InitContainers[0].Env)
		valueFrom := initEnv["POSTGRES_PWD"].ValueFrom
		assert.NotNil(tt, valueFrom)
		if valueFrom != nil {
			assert.NotNil(tt, valueFrom.SecretKeyRef)
			if valueFrom.SecretKeyRef != nil {
				assert.Equal(tt, "temporal-secrets", valueFrom.SecretKeyRef.Name)
				assert.Equal(tt, "POSTGRES_PWD", valueFrom.SecretKeyRef.Key)
			}
		}
	})

	t.Run("autoSetup disabled skips schema and namespace setup", func(tt *testing.T) {
		opts := helmtests.BaseHelmOptions()
		opts.SetValues["temporal.autoSetup"] = "false"
		chartYaml, err := helmtests.RenderHelmChart(tt, opts, chartPath, "airbyte", nil)
		assert.NoError(tt, err)

		deploy := helmtests.GetDeployment(chartYaml.String(), "airbyte-temporal")
		assert.NotNil(tt, deploy)
		assert.Empty(tt, deploy.Spec.Template.Spec.InitContainers)
		assert.Len(tt, deploy.Spec.Template.Spec.Containers, 1)
	})

	t.Run("extraInitContainers run before the schema init container", func(tt *testing.T) {
		opts := helmtests.BaseHelmOptions()
		opts.SetJsonValues = map[string]string{"temporal.extraInitContainers": `[{"name":"extra","image":"busybox"}]`}
		chartYaml, err := helmtests.RenderHelmChart(tt, opts, chartPath, "airbyte", nil)
		assert.NoError(tt, err)

		initContainers := helmtests.GetDeployment(chartYaml.String(), "airbyte-temporal").Spec.Template.Spec.InitContainers
		assert.Len(tt, initContainers, 2)
		assert.Equal(tt, "extra", initContainers[0].Name)
		assert.Equal(tt, "temporal-schema-setup", initContainers[1].Name)
	})
}

func TestTemporalBroadcastAddress(t *testing.T) {
	t.Run("defaults to the pod IP so each replica announces its own address", func(tt *testing.T) {
		opts := helmtests.BaseHelmOptions()
		opts.SetValues["temporal.replicaCount"] = "2"
		chartYaml, err := helmtests.RenderHelmChart(tt, opts, chartPath, "airbyte", nil)
		assert.NoError(tt, err)

		deploy := helmtests.GetDeployment(chartYaml.String(), "airbyte-temporal")
		assert.NotNil(tt, deploy)
		env := deploy.Spec.Template.Spec.Containers[0].Env
		var broadcast []corev1.EnvVar
		for _, e := range env {
			if e.Name == "TEMPORAL_BROADCAST_ADDRESS" {
				broadcast = append(broadcast, e)
			}
		}
		assert.Len(tt, broadcast, 1)
		assert.NotNil(tt, broadcast[0].ValueFrom)
		assert.NotNil(tt, broadcast[0].ValueFrom.FieldRef)
		assert.Equal(tt, "status.podIP", broadcast[0].ValueFrom.FieldRef.FieldPath)

		configMap := helmtests.GetConfigMap(chartYaml.String(), "airbyte-airbyte-env")
		assert.NotNil(tt, configMap)
		assert.NotContains(tt, configMap.Data, "TEMPORAL_BROADCAST_ADDRESS")
	})

	t.Run("uses temporal.temporalBroadcastAddress when set", func(tt *testing.T) {
		opts := helmtests.BaseHelmOptions()
		opts.SetValues["temporal.temporalBroadcastAddress"] = "10.0.0.5"
		chartYaml, err := helmtests.RenderHelmChart(tt, opts, chartPath, "airbyte", nil)
		assert.NoError(tt, err)

		deploy := helmtests.GetDeployment(chartYaml.String(), "airbyte-temporal")
		assert.NotNil(tt, deploy)
		env := helmtests.EnvVarMap(deploy.Spec.Template.Spec.Containers[0].Env)
		assert.Equal(tt, "10.0.0.5", env["TEMPORAL_BROADCAST_ADDRESS"].Value)
		assert.Nil(tt, env["TEMPORAL_BROADCAST_ADDRESS"].ValueFrom)
	})
}
