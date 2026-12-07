package main

import (
	"encoding/json"
	"testing"
)

func TestOpenAPIVersionAndServer(t *testing.T) {
	document, err := versionOpenAPI("v0.26.2")
	if err != nil {
		t.Fatal(err)
	}
	var spec struct {
		Info struct {
			Version string
		}
		Servers []struct {
			URL string
		}
	}
	if err := json.Unmarshal(document, &spec); err != nil {
		t.Fatal(err)
	}
	if spec.Info.Version != "0.26.2" || len(spec.Servers) == 0 || spec.Servers[0].URL != "http://127.0.0.1:14914" {
		t.Fatalf("unexpected OpenAPI metadata: %+v", spec)
	}
}
