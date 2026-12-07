package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
)

type httpCredentialBinding struct {
	Workflow    string `json:"workflow"`
	Step        string `json:"step"`
	Method      string `json:"method"`
	URL         string `json:"url"`
	WorkspaceID string `json:"workspaceId"`
	Environment string `json:"environment"`
	SecretPath  string `json:"secretPath"`
	SecretKey   string `json:"secretKey"`
}

type infisicalHTTP struct {
	base     string
	token    string
	bindings map[string]httpCredentialBinding
	client   *http.Client
}

func credentialURL(raw string) (*url.URL, bool) {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.User != nil || u.Fragment != "" {
		return nil, false
	}
	address := net.ParseIP(u.Hostname())
	secure := u.Scheme == "https" || (u.Scheme == "http" && address != nil && address.IsLoopback())
	return u, secure
}

func newInfisicalHTTP(base, token, config string, client *http.Client) (*infisicalHTTP, error) {
	if strings.TrimSpace(config) == "" {
		return nil, nil
	}
	u, secure := credentialURL(base)
	if !secure || u.RawQuery != "" || (u.Path != "" && u.Path != "/" && u.Path != "/api") || token == "" {
		return nil, errors.New("configure a URL e o token do Infisical para credenciais HTTP")
	}
	decoder := json.NewDecoder(strings.NewReader(config))
	decoder.DisallowUnknownFields()
	bindings := map[string]httpCredentialBinding{}
	if err := decoder.Decode(&bindings); err != nil || len(bindings) == 0 || decoder.Decode(new(any)) != io.EOF {
		return nil, errors.New("BATUTA_HTTP_CREDENTIALS inválido")
	}
	for alias, binding := range bindings {
		target, secure := credentialURL(binding.URL)
		if !secure || !validName.MatchString(alias) || !validName.MatchString(binding.Workflow) ||
			!validName.MatchString(binding.Step) || binding.WorkspaceID == "" || binding.Environment == "" ||
			!strings.HasPrefix(binding.SecretPath, "/") || !validName.MatchString(binding.SecretKey) ||
			binding.Method == "" || binding.Method != strings.ToUpper(binding.Method) || target.String() != binding.URL {
			return nil, errors.New("vínculo de credencial HTTP inválido")
		}
	}
	u.Path, u.RawPath = "", ""
	return &infisicalHTTP{base: u.String(), token: token, bindings: bindings, client: client}, nil
}

func (connector *infisicalHTTP) authorize(ctx context.Context, claim *Claim, destination *http.Request) error {
	if connector == nil {
		return errors.New("conector de credenciais HTTP não configurado")
	}
	binding, ok := connector.bindings[claim.credentialRef]
	if !ok || binding.Workflow != claim.workflowName || binding.Step != claim.Task.Ref ||
		binding.URL != destination.URL.String() || binding.Method != destination.Method ||
		len(destination.Header.Values("Authorization")) != 0 {
		return errors.New("credencial HTTP não autorizada para este workflow, etapa ou destino")
	}
	query := url.Values{
		"workspaceId": {binding.WorkspaceID}, "environment": {binding.Environment},
		"secretPath": {binding.SecretPath}, "type": {"shared"},
		"include_imports": {"false"}, "expandSecretReferences": {"false"},
	}
	endpoint := connector.base + "/api/v3/secrets/raw/" + url.PathEscape(binding.SecretKey) + "?" + query.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return errors.New("não foi possível consultar a credencial no Infisical")
	}
	req.Header.Set("Authorization", "Bearer "+connector.token)
	res, err := connector.client.Do(req)
	if err != nil {
		return errors.New("falha ao consultar a credencial no Infisical")
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return errors.New("Infisical não disponibilizou a credencial")
	}
	var body struct {
		Secret struct {
			Value string `json:"secretValue"`
		} `json:"secret"`
	}
	if err := json.NewDecoder(io.LimitReader(res.Body, dataLimit)).Decode(&body); err != nil {
		return errors.New("resposta inválida ao consultar a credencial no Infisical")
	}
	value := body.Secret.Value
	if value == "" || strings.ContainsAny(value, "\r\n\t ") {
		return errors.New("credencial incompatível com autenticação Bearer")
	}
	destination.Header.Set("Authorization", "Bearer "+value)
	return nil
}
