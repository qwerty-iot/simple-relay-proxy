package kubernetes

import (
	"bytes"
	"io"
	"os"
	"reflect"
	"testing"

	"gopkg.in/yaml.v3"
)

type ingressRouteDocument struct {
	APIVersion string `yaml:"apiVersion"`
	Kind       string `yaml:"kind"`
	Metadata   struct {
		Name string `yaml:"name"`
	} `yaml:"metadata"`
	Spec struct {
		IngressClassName string   `yaml:"ingressClassName"`
		EntryPoints      []string `yaml:"entryPoints"`
		Routes           []struct {
			Kind     string `yaml:"kind"`
			Match    string `yaml:"match"`
			Services []struct {
				Name   string `yaml:"name"`
				Port   int    `yaml:"port"`
				Scheme string `yaml:"scheme"`
			} `yaml:"services"`
		} `yaml:"routes"`
		TLS *struct {
			SecretName string `yaml:"secretName"`
		} `yaml:"tls"`
	} `yaml:"spec"`
}

func TestTraefikExample(t *testing.T) {
	data, err := os.ReadFile("traefik-example.yaml")
	if err != nil {
		t.Fatal(err)
	}

	documents := make(map[string]ingressRouteDocument)
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	for {
		var document ingressRouteDocument
		if err := decoder.Decode(&document); err != nil {
			if err == io.EOF {
				break
			}
			t.Fatalf("decode Traefik example: %v", err)
		}
		if document.Kind == "" {
			continue
		}
		if _, exists := documents[document.Metadata.Name]; exists {
			t.Fatalf("duplicate IngressRoute %q", document.Metadata.Name)
		}
		documents[document.Metadata.Name] = document
	}

	if len(documents) != 2 {
		t.Fatalf("IngressRoute count = %d, want 2", len(documents))
	}

	public := requireIngressRoute(t, documents, "srp-grpc-public")
	assertIngressRoute(t, public, []string{"https"},
		"Host(`srp.qwerty-iot.com`) && PathPrefix(`/srp.v1.Relay/`)",
		"srp-server", 7443, "h2c")
	if public.Spec.TLS == nil || public.Spec.TLS.SecretName != "srp-server-tls" {
		t.Fatalf("public TLS = %#v, want Secret srp-server-tls", public.Spec.TLS)
	}

	management := requireIngressRoute(t, documents, "srp-management-internal")
	assertIngressRoute(t, management, []string{"http-internal"},
		"Host(`srp.qwerty-iot.com`) && PathPrefix(`/`)",
		"srp-server", 8080, "http")
	if management.Spec.TLS != nil {
		t.Fatalf("management TLS = %#v, want no TLS on the internal HTTP entrypoint", management.Spec.TLS)
	}

	assertContainsAll(t, data,
		"OPTION A -- h2c backend (active below)",
		"#     - --plaintext",
		"OPTION B -- HTTPS backend (alternative shown below)",
		"#           scheme: https",
		"#           serversTransport: srp-server-tls-backend",
		"# kind: ServersTransport",
		"#   name: srp-server-tls-backend",
		"#   serverName: srp.qwerty-iot.com",
		"#     - secret: srp-server-ca",
	)
}

func assertContainsAll(t *testing.T, data []byte, values ...string) {
	t.Helper()
	for _, value := range values {
		if !bytes.Contains(data, []byte(value)) {
			t.Errorf("Traefik example does not document %q", value)
		}
	}
}

func requireIngressRoute(t *testing.T, documents map[string]ingressRouteDocument, name string) ingressRouteDocument {
	t.Helper()
	document, ok := documents[name]
	if !ok {
		t.Fatalf("missing IngressRoute %q", name)
	}
	if document.APIVersion != "traefik.io/v1alpha1" || document.Kind != "IngressRoute" {
		t.Fatalf("%s type = %s %s, want traefik.io/v1alpha1 IngressRoute", name, document.APIVersion, document.Kind)
	}
	if document.Spec.IngressClassName != "traefik" {
		t.Fatalf("%s ingressClassName = %q, want traefik", name, document.Spec.IngressClassName)
	}
	return document
}

func assertIngressRoute(
	t *testing.T,
	document ingressRouteDocument,
	entryPoints []string,
	match string,
	serviceName string,
	servicePort int,
	scheme string,
) {
	t.Helper()
	if !reflect.DeepEqual(document.Spec.EntryPoints, entryPoints) {
		t.Fatalf("%s entryPoints = %#v, want %#v", document.Metadata.Name, document.Spec.EntryPoints, entryPoints)
	}
	if len(document.Spec.Routes) != 1 {
		t.Fatalf("%s route count = %d, want 1", document.Metadata.Name, len(document.Spec.Routes))
	}
	route := document.Spec.Routes[0]
	if route.Kind != "Rule" || route.Match != match {
		t.Fatalf("%s route = %q %q, want Rule %q", document.Metadata.Name, route.Kind, route.Match, match)
	}
	if len(route.Services) != 1 {
		t.Fatalf("%s service count = %d, want 1", document.Metadata.Name, len(route.Services))
	}
	service := route.Services[0]
	if service.Name != serviceName || service.Port != servicePort || service.Scheme != scheme {
		t.Fatalf("%s service = %s:%d (%s), want %s:%d (%s)", document.Metadata.Name,
			service.Name, service.Port, service.Scheme, serviceName, servicePort, scheme)
	}
}
