package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

const cliVersion = "3.0.0"

// CLIConfig persists non-ephemeral user profile defaults in <UserConfigDir>/lunadb/config.json (0600).
type CLIConfig struct {
	ConsoleURL   string `json:"console_url,omitempty"`
	APIKey       string `json:"api_key,omitempty"`
	SessionToken string `json:"session_token,omitempty"`
	DefaultOrg   string `json:"default_org,omitempty"`
	DefaultProj  string `json:"default_project,omitempty"`
	UpdatedAt    string `json:"updated_at,omitempty"`
}

func resolveCLIConfigPath() (string, error) {
	if custom := strings.TrimSpace(os.Getenv("LUNADB_CONFIG_PATH")); custom != "" {
		return custom, nil
	}
	base, err := os.UserConfigDir()
	if err != nil || base == "" {
		base, err = os.UserHomeDir()
		if err != nil || base == "" {
			return "", errors.New("cannot determine user config directory; set LUNADB_CONFIG_PATH")
		}
	}
	return filepath.Join(base, "lunadb", "config.json"), nil
}

func loadCLIConfig() (CLIConfig, string, error) {
	p, err := resolveCLIConfigPath()
	if err != nil {
		return CLIConfig{}, "", err
	}
	raw, err := os.ReadFile(p)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return CLIConfig{}, p, nil
		}
		return CLIConfig{}, p, err
	}
	var cfg CLIConfig
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return CLIConfig{}, p, fmt.Errorf("malformed CLI config %s: %w", p, err)
	}
	return cfg, p, nil
}

func saveCLIConfig(cfg CLIConfig) (string, error) {
	p, err := resolveCLIConfigPath()
	if err != nil {
		return "", err
	}
	dir := filepath.Dir(p)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return "", err
	}
	cfg.UpdatedAt = time.Now().UTC().Format(time.RFC3339)
	data, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return "", err
	}
	data = append(data, '\n')

	tmp, err := os.CreateTemp(dir, ".config.json.tmp.*")
	if err != nil {
		return "", err
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()
	if err := tmp.Chmod(0600); err != nil {
		_ = tmp.Close()
		return "", err
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return "", err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return "", err
	}
	if err := tmp.Close(); err != nil {
		return "", err
	}
	if err := os.Rename(tmpName, p); err != nil {
		return "", err
	}
	_ = os.Chmod(p, 0600)
	cleanup = false
	return p, nil
}

func maskSecretPrefix(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "(none)"
	}
	if len(s) <= 8 {
		return "***"
	}
	if len(s) > 14 {
		return s[:12] + "***"
	}
	return s[:6] + "***"
}

func redactURI(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		if idx := strings.Index(trimmed, "://"); idx >= 0 {
			rest := trimmed[idx+3:]
			if at := strings.IndexByte(rest, '@'); at >= 0 {
				return trimmed[:idx+3] + "***@" + rest[at+1:]
			}
		}
		return "<redacted-uri>"
	}
	var b strings.Builder
	b.WriteString(u.Scheme)
	b.WriteString("://")
	if u.User != nil {
		uname := u.User.Username()
		if uname != "" {
			b.WriteString(url.QueryEscape(uname))
			b.WriteString(":***@")
		} else {
			b.WriteString("***@")
		}
	}
	b.WriteString(u.Host)
	b.WriteString(u.EscapedPath())
	if u.RawQuery != "" {
		q := u.Query()
		if q.Has("token") {
			q.Set("token", "***")
		}
		if q.Has("password") {
			q.Set("password", "***")
		}
		encQ := strings.ReplaceAll(q.Encode(), "%2A%2A%2A", "***")
		b.WriteByte('?')
		b.WriteString(encQ)
	}
	return b.String()
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}

func buildCustomCertPool(certPath string) (*x509.CertPool, error) {
	cp := firstNonEmpty(certPath, os.Getenv("LUNADB_CERT"))
	if cp == "" {
		for _, rel := range []string{"certificates/server.crt", "../certificates/server.crt"} {
			if st, err := os.Stat(rel); err == nil && !st.IsDir() {
				cp = rel
				break
			}
		}
	}
	if cp == "" {
		return nil, nil
	}
	pemBytes, err := os.ReadFile(cp)
	if err != nil {
		if strings.TrimSpace(certPath) != "" || strings.TrimSpace(os.Getenv("LUNADB_CERT")) != "" {
			return nil, fmt.Errorf("read certificate %q: %w", cp, err)
		}
		return nil, nil
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pemBytes) {
		return nil, fmt.Errorf("invalid PEM certificate in %q", cp)
	}
	return pool, nil
}

// consoleClient talks to the LunaDB-console Control Plane REST API (/api/v1/*).
type consoleClient struct {
	baseURL     string
	bearerToken string
	defaultOrg  string
	defaultProj string
	httpCli     *http.Client
}

type consoleAPIError struct {
	StatusCode int
	Code       string
	Message    string
}

func (e *consoleAPIError) Error() string {
	if e.Code != "" {
		return fmt.Sprintf("control-plane HTTP %d (%s): %s", e.StatusCode, e.Code, e.Message)
	}
	return fmt.Sprintf("control-plane HTTP %d: %s", e.StatusCode, e.Message)
}

func newConsoleClient(flagURL, flagAPIKey, flagOrg, flagProj, flagCert string, insecure bool) (*consoleClient, error) {
	saved, _, _ := loadCLIConfig()
	baseURL := strings.TrimRight(firstNonEmpty(flagURL, os.Getenv("LUNADB_CONSOLE_URL"), saved.ConsoleURL, "http://localhost:3000"), "/")
	token := firstNonEmpty(flagAPIKey, os.Getenv("LUNADB_API_KEY"), saved.APIKey, saved.SessionToken)
	org := firstNonEmpty(flagOrg, os.Getenv("LUNADB_ORG"), saved.DefaultOrg)
	proj := firstNonEmpty(flagProj, os.Getenv("LUNADB_PROJECT"), saved.DefaultProj)

	caPool, err := buildCustomCertPool(flagCert)
	if err != nil {
		return nil, err
	}
	tr := &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   10 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		TLSHandshakeTimeout: 10 * time.Second,
		TLSClientConfig: &tls.Config{
			MinVersion:         tls.VersionTLS12,
			RootCAs:            caPool,
			InsecureSkipVerify: insecure,
		},
	}
	return &consoleClient{
		baseURL:     baseURL,
		bearerToken: token,
		defaultOrg:  org,
		defaultProj: proj,
		httpCli: &http.Client{
			Transport: tr,
			Timeout:   60 * time.Second,
		},
	}, nil
}

func (c *consoleClient) doJSON(ctx context.Context, method, path string, reqBody any, out any) (int, http.Header, error) {
	var bodyReader io.Reader
	if reqBody != nil {
		raw, err := json.Marshal(reqBody)
		if err != nil {
			return 0, nil, err
		}
		bodyReader = bytes.NewReader(raw)
	}
	fullURL := c.baseURL + path
	req, err := http.NewRequestWithContext(ctx, method, fullURL, bodyReader)
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("X-Requested-With", "LunaDB-Console")
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.bearerToken != "" {
		req.Header.Set("Authorization", "Bearer "+c.bearerToken)
	}

	resp, err := c.httpCli.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()

	respBytes, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if err != nil {
		return resp.StatusCode, resp.Header, err
	}
	if resp.StatusCode >= 400 {
		var errEnv struct {
			Code  string `json:"code"`
			Error string `json:"error"`
		}
		if json.Unmarshal(respBytes, &errEnv) == nil && (errEnv.Error != "" || errEnv.Code != "") {
			return resp.StatusCode, resp.Header, &consoleAPIError{
				StatusCode: resp.StatusCode,
				Code:       errEnv.Code,
				Message:    errEnv.Error,
			}
		}
		return resp.StatusCode, resp.Header, &consoleAPIError{
			StatusCode: resp.StatusCode,
			Message:    strings.TrimSpace(string(respBytes)),
		}
	}
	if out != nil && len(bytes.TrimSpace(respBytes)) > 0 {
		dec := json.NewDecoder(bytes.NewReader(respBytes))
		dec.UseNumber()
		if err := dec.Decode(out); err != nil {
			return resp.StatusCode, resp.Header, err
		}
	}
	return resp.StatusCode, resp.Header, nil
}

func (c *consoleClient) projectPath(projectFlag string, suffix string) (string, error) {
	proj := firstNonEmpty(projectFlag, c.defaultProj)
	if proj == "" {
		return "", errors.New("project is required (pass --project <slug|id> or set LUNADB_PROJECT)")
	}
	base := "/api/v1/projects/" + url.PathEscape(proj) + suffix
	if c.defaultOrg != "" {
		sep := "?"
		if strings.Contains(base, "?") {
			sep = "&"
		}
		base += sep + "org=" + url.QueryEscape(c.defaultOrg)
	}
	return base, nil
}

type parsedDBURI struct {
	Addr               string
	Host               string
	ServerName         string
	Username           string
	Password           string
	Token              string
	Database           string
	CAPath             string
	InsecureSkipVerify bool
}

func parseLunaDBURI(raw string) (parsedDBURI, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return parsedDBURI{}, errors.New("empty connection URI")
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return parsedDBURI{}, fmt.Errorf("invalid connection URI %s", redactURI(trimmed))
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "lunadb" && scheme != "lunadbs" {
		return parsedDBURI{}, fmt.Errorf("unsupported URI scheme %q (expected lunadb:// or lunadbs://)", u.Scheme)
	}
	host := u.Hostname()
	if host == "" {
		return parsedDBURI{}, fmt.Errorf("connection URI missing host: %s", redactURI(trimmed))
	}
	port := u.Port()
	if port == "" {
		port = "5876"
	} else {
		pNum, pErr := strconv.Atoi(port)
		if pErr != nil || pNum <= 0 || pNum > 65535 {
			return parsedDBURI{}, fmt.Errorf("invalid port %q in URI", port)
		}
	}
	var user, pass string
	if u.User != nil {
		user = u.User.Username()
		pass, _ = u.User.Password()
	}
	q := u.Query()
	caPath := firstNonEmpty(q.Get("ca"), q.Get("cert"))
	serverName := firstNonEmpty(q.Get("servername"), q.Get("serverName"), host)
	insecure := false
	for _, k := range []string{"insecureSkipVerify", "insecure", "tlsInsecureSkipVerify"} {
		if v := strings.TrimSpace(q.Get(k)); v != "" {
			b, bErr := strconv.ParseBool(v)
			if bErr != nil {
				return parsedDBURI{}, fmt.Errorf("invalid boolean for %s in URI", k)
			}
			if b {
				insecure = true
			}
		}
	}
	return parsedDBURI{
		Addr:               net.JoinHostPort(host, port),
		Host:               host,
		ServerName:         serverName,
		Username:           user,
		Password:           pass,
		Token:              strings.TrimSpace(q.Get("token")),
		Database:           strings.Trim(u.Path, "/"),
		CAPath:             caPath,
		InsecureSkipVerify: insecure,
	}, nil
}
