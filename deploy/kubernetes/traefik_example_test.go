package kubernetes

import (
	"bytes"
	"io"
	"os"
	"reflect"
	"testing"

	"gopkg.in/yaml.v3"
)

type traefikDocument struct {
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
				Name             string `yaml:"name"`
				Port             int    `yaml:"port"`
				Scheme           string `yaml:"scheme"`
				ServersTransport string `yaml:"serversTransport"`
			} `yaml:"services"`
		} `yaml:"routes"`
		TLS *struct {
			Passthrough bool `yaml:"passthrough"`
		} `yaml:"tls"`
		ProxyProtocol *struct {
			Version int `yaml:"version"`
		} `yaml:"proxyProtocol"`
	} `yaml:"spec"`
}

func TestTraefikExample(t *testing.T) {
	data, err := os.ReadFile("traefik-example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	documents := decodeTraefikDocuments(t, data)

	transport := requireTraefikDocument(t, documents, "srp-server-proxy-v2", "ServersTransportTCP")
	if transport.Spec.ProxyProtocol == nil || transport.Spec.ProxyProtocol.Version != 2 {
		t.Fatalf("PROXY transport = %#v, want version 2", transport.Spec.ProxyProtocol)
	}

	public := requireTraefikDocument(t, documents, "srp-grpc-public", "IngressRouteTCP")
	if !reflect.DeepEqual(public.Spec.EntryPoints, []string{"https"}) || len(public.Spec.Routes) != 1 {
		t.Fatalf("public route shape = %#v", public.Spec)
	}
	publicRoute := public.Spec.Routes[0]
	if publicRoute.Match != "HostSNI(`srp.qwerty-iot.com`)" || len(publicRoute.Services) != 1 {
		t.Fatalf("public TCP rule = %#v", publicRoute)
	}
	service := publicRoute.Services[0]
	if service.Name != "srp-server" || service.Port != 7443 || service.ServersTransport != "srp-server-proxy-v2" || service.Scheme != "" {
		t.Fatalf("public TCP service = %#v", service)
	}
	if public.Spec.TLS == nil || !public.Spec.TLS.Passthrough {
		t.Fatalf("public TLS = %#v, want passthrough", public.Spec.TLS)
	}

	management := requireTraefikDocument(t, documents, "srp-management-internal", "IngressRoute")
	if !reflect.DeepEqual(management.Spec.EntryPoints, []string{"http-internal"}) || len(management.Spec.Routes) != 1 {
		t.Fatalf("management route shape = %#v", management.Spec)
	}
	managementRoute := management.Spec.Routes[0]
	if managementRoute.Match != "Host(`srp.qwerty-iot.com`) && PathPrefix(`/`)" || len(managementRoute.Services) != 1 {
		t.Fatalf("management rule = %#v", managementRoute)
	}
	managementService := managementRoute.Services[0]
	if managementService.Name != "srp-server" || managementService.Port != 8080 || managementService.Scheme != "http" {
		t.Fatalf("management service = %#v", managementService)
	}

	assertContainsAll(t, data,
		"TCP router owns the complete SRP hostname",
		"proxyProtocol.trustedIPs",
		"Never enable proxyProtocol.insecure",
		"VERIFIED HTTPS/gRPC RE-ENCRYPTION FALLBACK",
		"--client-ip-mode=forwarded",
		"scheme: https",
		"serversTransport: srp-server-tls-backend",
		"serverName: srp.qwerty-iot.com",
		"TRUSTED DEVELOPMENT-ONLY H2C FALLBACK",
		"never use h2c as the production default",
	)
}

func decodeTraefikDocuments(t *testing.T, data []byte) map[string]traefikDocument {
	t.Helper()
	documents := make(map[string]traefikDocument)
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	for {
		var document traefikDocument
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
			t.Fatalf("duplicate Traefik resource %q", document.Metadata.Name)
		}
		documents[document.Metadata.Name] = document
	}
	return documents
}

func requireTraefikDocument(t *testing.T, documents map[string]traefikDocument, name, kind string) traefikDocument {
	t.Helper()
	document, ok := documents[name]
	if !ok {
		t.Fatalf("missing Traefik resource %q", name)
	}
	if document.APIVersion != "traefik.io/v1alpha1" || document.Kind != kind {
		t.Fatalf("%s type = %s %s, want traefik.io/v1alpha1 %s", name, document.APIVersion, document.Kind, kind)
	}
	if kind != "ServersTransportTCP" && document.Spec.IngressClassName != "traefik" {
		t.Fatalf("%s ingressClassName = %q, want traefik", name, document.Spec.IngressClassName)
	}
	return document
}

func assertContainsAll(t *testing.T, data []byte, values ...string) {
	t.Helper()
	for _, value := range values {
		if !bytes.Contains(data, []byte(value)) {
			t.Errorf("manifest does not document %q", value)
		}
	}
}
