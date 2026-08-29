package kubernetes

import (
	"bytes"
	"io"
	"os"
	"slices"
	"testing"

	"gopkg.in/yaml.v3"
)

type kubernetesDocument struct {
	APIVersion string `yaml:"apiVersion"`
	Kind       string `yaml:"kind"`
	Metadata   struct {
		Name string `yaml:"name"`
	} `yaml:"metadata"`
	Spec struct {
		Template struct {
			Spec struct {
				AutomountServiceAccountToken *bool `yaml:"automountServiceAccountToken"`
				EnableServiceLinks           *bool `yaml:"enableServiceLinks"`
				SecurityContext              struct {
					RunAsNonRoot        bool   `yaml:"runAsNonRoot"`
					RunAsUser           int64  `yaml:"runAsUser"`
					RunAsGroup          int64  `yaml:"runAsGroup"`
					FSGroup             int64  `yaml:"fsGroup"`
					FSGroupChangePolicy string `yaml:"fsGroupChangePolicy"`
				} `yaml:"securityContext"`
				Containers []struct {
					Name            string   `yaml:"name"`
					Image           string   `yaml:"image"`
					ImagePullPolicy string   `yaml:"imagePullPolicy"`
					Args            []string `yaml:"args"`
					SecurityContext struct {
						RunAsNonRoot             bool  `yaml:"runAsNonRoot"`
						RunAsUser                int64 `yaml:"runAsUser"`
						RunAsGroup               int64 `yaml:"runAsGroup"`
						Privileged               *bool `yaml:"privileged"`
						AllowPrivilegeEscalation *bool `yaml:"allowPrivilegeEscalation"`
						ReadOnlyRootFilesystem   bool  `yaml:"readOnlyRootFilesystem"`
						Capabilities             struct {
							Drop []string `yaml:"drop"`
						} `yaml:"capabilities"`
					} `yaml:"securityContext"`
					VolumeMounts []struct {
						Name     string `yaml:"name"`
						ReadOnly bool   `yaml:"readOnly"`
					} `yaml:"volumeMounts"`
				} `yaml:"containers"`
				Volumes []struct {
					Name   string `yaml:"name"`
					Secret *struct {
						SecretName  string `yaml:"secretName"`
						DefaultMode int    `yaml:"defaultMode"`
					} `yaml:"secret"`
				} `yaml:"volumes"`
			} `yaml:"spec"`
		} `yaml:"template"`
	} `yaml:"spec"`
}

func TestSRPServerManifestHardening(t *testing.T) {
	data, err := os.ReadFile("srp-server.yaml")
	if err != nil {
		t.Fatal(err)
	}
	documents := decodeKubernetesDocuments(t, data)
	stateful := documents["srp-server/StatefulSet"]
	if stateful.Kind == "" {
		t.Fatal("missing srp-server StatefulSet")
	}
	pod := stateful.Spec.Template.Spec
	if pod.AutomountServiceAccountToken == nil || *pod.AutomountServiceAccountToken || pod.EnableServiceLinks == nil || *pod.EnableServiceLinks {
		t.Fatalf("pod metadata injection controls = automount %#v, serviceLinks %#v", pod.AutomountServiceAccountToken, pod.EnableServiceLinks)
	}
	if !pod.SecurityContext.RunAsNonRoot || pod.SecurityContext.RunAsUser != 65532 || pod.SecurityContext.RunAsGroup != 65532 ||
		pod.SecurityContext.FSGroup != 65532 || pod.SecurityContext.FSGroupChangePolicy != "OnRootMismatch" {
		t.Fatalf("pod security context = %#v", pod.SecurityContext)
	}
	if len(pod.Containers) != 1 {
		t.Fatalf("container count = %d", len(pod.Containers))
	}
	container := pod.Containers[0]
	if container.Image != "ghcr.io/qwerty-iot/simple-relay-proxy-server:v0.2.0" || container.ImagePullPolicy != "IfNotPresent" {
		t.Fatalf("image = %q (%s)", container.Image, container.ImagePullPolicy)
	}
	for _, arg := range []string{
		"--enrollment-key-file=/enrollment/key", "--client-ip-mode=proxy-v2", "--trusted-proxy-cidr=192.0.2.0/24",
	} {
		if !slices.Contains(container.Args, arg) {
			t.Errorf("container args do not contain %q: %#v", arg, container.Args)
		}
	}
	security := container.SecurityContext
	if !security.RunAsNonRoot || security.RunAsUser != 65532 || security.RunAsGroup != 65532 || security.Privileged == nil || *security.Privileged ||
		security.AllowPrivilegeEscalation == nil || *security.AllowPrivilegeEscalation || !security.ReadOnlyRootFilesystem || !slices.Contains(security.Capabilities.Drop, "ALL") {
		t.Fatalf("container security context = %#v", security)
	}
	for _, name := range []string{"tls", "enrollment"} {
		if !readOnlyMount(container.VolumeMounts, name) {
			t.Errorf("Secret mount %q is not read-only", name)
		}
		secret := secretVolume(pod.Volumes, name)
		if secret == nil || secret.DefaultMode != 0o440 {
			t.Errorf("Secret volume %q = %#v, want mode 0440", name, secret)
		}
	}
}

func TestNetworkPolicyExampleScopesTraefikPorts(t *testing.T) {
	data, err := os.ReadFile("network-policy-example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var document map[string]any
	if err := yaml.Unmarshal(data, &document); err != nil {
		t.Fatal(err)
	}
	if document["kind"] != "NetworkPolicy" {
		t.Fatalf("kind = %v, want NetworkPolicy", document["kind"])
	}
	assertContainsAll(t, data,
		"kubernetes.io/metadata.name: traefik",
		"app.kubernetes.io/name: traefik",
		"port: 7443",
		"port: 8080",
		"protocol: TCP",
	)
}

func decodeKubernetesDocuments(t *testing.T, data []byte) map[string]kubernetesDocument {
	t.Helper()
	documents := make(map[string]kubernetesDocument)
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	for {
		var document kubernetesDocument
		if err := decoder.Decode(&document); err != nil {
			if err == io.EOF {
				break
			}
			t.Fatal(err)
		}
		if document.Kind != "" {
			documents[document.Metadata.Name+"/"+document.Kind] = document
		}
	}
	return documents
}

func readOnlyMount(mounts []struct {
	Name     string `yaml:"name"`
	ReadOnly bool   `yaml:"readOnly"`
}, name string) bool {
	for _, mount := range mounts {
		if mount.Name == name {
			return mount.ReadOnly
		}
	}
	return false
}

func secretVolume(volumes []struct {
	Name   string `yaml:"name"`
	Secret *struct {
		SecretName  string `yaml:"secretName"`
		DefaultMode int    `yaml:"defaultMode"`
	} `yaml:"secret"`
}, name string) *struct {
	SecretName  string `yaml:"secretName"`
	DefaultMode int    `yaml:"defaultMode"`
} {
	for _, volume := range volumes {
		if volume.Name == name {
			return volume.Secret
		}
	}
	return nil
}
