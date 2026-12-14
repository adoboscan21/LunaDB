package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"text/tabwriter"
)

func runAuthCommand(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprintln(stderr, "Usage: lunadb auth <login|status|logout> [flags]")
		return 1
	}
	sub := args[0]
	rest := args[1:]

	switch sub {
	case "login":
		fs := flag.NewFlagSet("lunadb auth login", flag.ContinueOnError)
		fs.SetOutput(stderr)
		consoleURL := fs.String("console-url", "", "Control Plane base URL (default LUNADB_CONSOLE_URL or http://localhost:3000)")
		apiKeyStdin := fs.Bool("api-key-stdin", false, "Read ldb_live_* API key from stdin")
		email := fs.String("email", "", "Email for interactive session login")
		passwordStdin := fs.Bool("password-stdin", false, "Read account password from stdin")
		org := fs.String("org", "", "Default organization ID or slug")
		proj := fs.String("project", "", "Default project ID or slug")
		cert := fs.String("cert", "", "Optional PEM CA certificate path")
		insecure := fs.Bool("insecure", false, "Skip TLS verification (development only)")
		if err := fs.Parse(rest); err != nil {
			return 1
		}

		saved, _, _ := loadCLIConfig()
		baseURL := firstNonEmpty(*consoleURL, os.Getenv("LUNADB_CONSOLE_URL"), saved.ConsoleURL, "http://localhost:3000")

		var apiKey string
		if *apiKeyStdin {
			b, err := io.ReadAll(io.LimitReader(stdin, 4096))
			if err != nil {
				fmt.Fprintf(stderr, "error reading API key from stdin: %v\n", err)
				return 1
			}
			apiKey = strings.TrimSpace(string(b))
		} else if envKey := strings.TrimSpace(os.Getenv("LUNADB_API_KEY")); envKey != "" && *email == "" {
			apiKey = envKey
		}

		var sessionTok string
		if apiKey == "" && strings.TrimSpace(*email) != "" {
			if !*passwordStdin && strings.TrimSpace(os.Getenv("LUNADB_CONSOLE_PASSWORD")) == "" {
				fmt.Fprintln(stderr, "error: pass --password-stdin (or LUNADB_API_KEY / --api-key-stdin) to avoid exposing passwords in process arguments")
				return 1
			}
			var pw string
			if *passwordStdin {
				b, err := io.ReadAll(io.LimitReader(stdin, 4096))
				if err != nil {
					fmt.Fprintf(stderr, "error reading password from stdin: %v\n", err)
					return 1
				}
				pw = strings.TrimRight(string(b), "\r\n")
			} else {
				pw = os.Getenv("LUNADB_CONSOLE_PASSWORD")
			}
			cli, err := newConsoleClient(baseURL, "", *org, *proj, *cert, *insecure)
			if err != nil {
				fmt.Fprintf(stderr, "error: %v\n", err)
				return 1
			}
			var loginOut map[string]any
			_, hdr, err := cli.doJSON(ctx, http.MethodPost, "/api/v1/auth/login", map[string]any{
				"email":    strings.TrimSpace(*email),
				"password": pw,
			}, &loginOut)
			if err != nil {
				fmt.Fprintf(stderr, "login failed: %v\n", err)
				return 1
			}
			for _, sc := range hdr.Values("Set-Cookie") {
				for _, part := range strings.Split(sc, ";") {
					kv := strings.SplitN(strings.TrimSpace(part), "=", 2)
					if len(kv) == 2 && kv[0] == "lunadb_session" {
						sessionTok = strings.TrimSpace(kv[1])
					}
				}
			}
			if sessionTok == "" {
				fmt.Fprintln(stderr, "login failed: server did not return a session cookie")
				return 1
			}
		}

		if apiKey == "" && sessionTok == "" {
			fmt.Fprintln(stderr, "error: supply LUNADB_API_KEY, --api-key-stdin, or --email with --password-stdin")
			return 1
		}

		activeTok := firstNonEmpty(apiKey, sessionTok)
		cli, err := newConsoleClient(baseURL, activeTok, *org, *proj, *cert, *insecure)
		if err != nil {
			fmt.Fprintf(stderr, "error: %v\n", err)
			return 1
		}
		var me struct {
			User struct {
				Email string `json:"email"`
			} `json:"user"`
			Organizations []struct {
				ID   string `json:"id"`
				Slug string `json:"slug"`
				Name string `json:"name"`
			} `json:"organizations"`
		}
		if _, _, err := cli.doJSON(ctx, http.MethodGet, "/api/v1/auth/me", nil, &me); err != nil {
			fmt.Fprintf(stderr, "authentication verification failed: %v\n", err)
			return 1
		}

		defaultOrg := firstNonEmpty(*org, saved.DefaultOrg)
		if defaultOrg == "" && len(me.Organizations) == 1 {
			defaultOrg = me.Organizations[0].Slug
			if defaultOrg == "" {
				defaultOrg = me.Organizations[0].ID
			}
		}
		newCfg := CLIConfig{
			ConsoleURL:   strings.TrimRight(baseURL, "/"),
			APIKey:       apiKey,
			SessionToken: sessionTok,
			DefaultOrg:   defaultOrg,
			DefaultProj:  firstNonEmpty(*proj, saved.DefaultProj),
		}
		cfgPath, err := saveCLIConfig(newCfg)
		if err != nil {
			fmt.Fprintf(stderr, "failed saving config: %v\n", err)
			return 1
		}
		fmt.Fprintf(stdout, "Authenticated as %s (saved to %s with 0600 permissions)\n", me.User.Email, cfgPath)
		return 0

	case "status":
		fs := flag.NewFlagSet("lunadb auth status", flag.ContinueOnError)
		fs.SetOutput(stderr)
		consoleURL := fs.String("console-url", "", "Control Plane base URL")
		output := fs.String("output", "table", "Output format: table|json")
		cert := fs.String("cert", "", "Optional PEM CA certificate path")
		insecure := fs.Bool("insecure", false, "Skip TLS verification")
		if err := fs.Parse(rest); err != nil {
			return 1
		}

		saved, cfgPath, _ := loadCLIConfig()
		cli, err := newConsoleClient(*consoleURL, "", "", "", *cert, *insecure)
		if err != nil {
			fmt.Fprintf(stderr, "error: %v\n", err)
			return 1
		}
		var me map[string]any
		authenticated := false
		if cli.bearerToken != "" {
			if _, _, err := cli.doJSON(ctx, http.MethodGet, "/api/v1/auth/me", nil, &me); err == nil {
				authenticated = true
			}
		}
		statusObj := map[string]any{
			"authenticated":   authenticated,
			"console_url":     cli.baseURL,
			"credential_hint": maskSecretPrefix(cli.bearerToken),
			"default_org":     firstNonEmpty(cli.defaultOrg, saved.DefaultOrg),
			"default_project": firstNonEmpty(cli.defaultProj, saved.DefaultProj),
			"config_path":     cfgPath,
		}
		if me != nil {
			statusObj["user"] = me["user"]
			statusObj["organizations"] = me["organizations"]
		}
		if strings.EqualFold(*output, "json") {
			writePrettyJSON(stdout, statusObj)
		} else {
			fmt.Fprintf(stdout, "Console URL:      %s\n", cli.baseURL)
			fmt.Fprintf(stdout, "Authenticated:    %v\n", authenticated)
			fmt.Fprintf(stdout, "Credential:       %s\n", maskSecretPrefix(cli.bearerToken))
			fmt.Fprintf(stdout, "Default Org:      %s\n", firstNonEmpty(cli.defaultOrg, "(none)"))
			fmt.Fprintf(stdout, "Default Project:  %s\n", firstNonEmpty(cli.defaultProj, "(none)"))
			fmt.Fprintf(stdout, "Config File:      %s\n", cfgPath)
		}
		if !authenticated {
			return 1
		}
		return 0

	case "logout":
		saved, cfgPath, err := loadCLIConfig()
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			fmt.Fprintf(stderr, "error: %v\n", err)
			return 1
		}
		if saved.SessionToken != "" {
			if cli, cErr := newConsoleClient(saved.ConsoleURL, saved.SessionToken, "", "", "", false); cErr == nil {
				_, _, _ = cli.doJSON(ctx, http.MethodPost, "/api/v1/auth/logout", map[string]any{}, nil)
			}
		}
		saved.APIKey = ""
		saved.SessionToken = ""
		if _, err := saveCLIConfig(saved); err != nil {
			fmt.Fprintf(stderr, "error clearing config: %v\n", err)
			return 1
		}
		fmt.Fprintf(stdout, "Logged out cleanly (%s)\n", cfgPath)
		return 0

	default:
		fmt.Fprintf(stderr, "unknown auth subcommand %q (expected login, status, logout)\n", sub)
		return 1
	}
}

func runBranchCommand(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprintln(stderr, "Usage: lunadb branch <create|list|delete|wake|suspend|url> [flags]")
		return 1
	}
	sub := args[0]
	rest := args[1:]

	switch sub {
	case "create", "ensure":
		branchName, flagArgs := extractPositionalAndFlags(rest)
		fs := flag.NewFlagSet("lunadb branch create", flag.ContinueOnError)
		fs.SetOutput(stderr)
		consoleURL := fs.String("console-url", "", "Control Plane base URL")
		apiKey := fs.String("api-key", "", "Optional API key override (prefer LUNADB_API_KEY)")
		org := fs.String("org", "", "Organization ID or slug")
		project := fs.String("project", "", "Project ID, slug, or name")
		from := fs.String("from", "main", "Parent branch name or ID")
		ifNotExists := fs.Bool("if-not-exists", sub == "ensure", "Succeed idempotently if branch already exists")
		ephemeralTTL := fs.Int("ephemeral-token", 0, "Issue bounded-TTL ephemeral token (60..86400s) instead of permanent DB password")
		showSecret := fs.Bool("show-secret", false, "Include unredacted URI/credentials in table or json output")
		output := fs.String("output", "table", "Output format: table|json|env")
		cert := fs.String("cert", "", "Optional PEM CA certificate")
		insecure := fs.Bool("insecure", false, "Skip TLS verification")
		if err := fs.Parse(flagArgs); err != nil {
			return 1
		}
		if branchName == "" && fs.NArg() > 0 {
			branchName = fs.Arg(0)
		}
		if strings.TrimSpace(branchName) == "" {
			fmt.Fprintln(stderr, "error: branch name is required: lunadb branch create <name> --project <slug|id>")
			return 1
		}

		cli, err := newConsoleClient(*consoleURL, *apiKey, *org, *project, *cert, *insecure)
		if err != nil {
			fmt.Fprintf(stderr, "error: %v\n", err)
			return 1
		}
		suffix := "/branches"
		if *ifNotExists {
			suffix += "?if_not_exists=true"
		}
		pPath, err := cli.projectPath(*project, suffix)
		if err != nil {
			fmt.Fprintf(stderr, "error: %v\n", err)
			return 1
		}

		reqBody := map[string]any{
			"name":          branchName,
			"from":          *from,
			"if_not_exists": *ifNotExists,
		}
		if *ephemeralTTL > 0 {
			reqBody["ephemeral_token_ttl_seconds"] = *ephemeralTTL
		}

		var out map[string]any
		if _, _, err := cli.doJSON(ctx, http.MethodPost, pPath, reqBody, &out); err != nil {
			fmt.Fprintf(stderr, "branch create failed: %v\n", err)
			return 1
		}
		renderBranchConnectionOutput(stdout, out, *output, *showSecret)
		return 0

	case "list":
		fs := flag.NewFlagSet("lunadb branch list", flag.ContinueOnError)
		fs.SetOutput(stderr)
		consoleURL := fs.String("console-url", "", "Control Plane base URL")
		apiKey := fs.String("api-key", "", "Optional API key override")
		org := fs.String("org", "", "Organization ID or slug")
		project := fs.String("project", "", "Project ID, slug, or name")
		output := fs.String("output", "table", "Output format: table|json")
		cert := fs.String("cert", "", "Optional PEM CA certificate")
		insecure := fs.Bool("insecure", false, "Skip TLS verification")
		if err := fs.Parse(rest); err != nil {
			return 1
		}
		cli, err := newConsoleClient(*consoleURL, *apiKey, *org, *project, *cert, *insecure)
		if err != nil {
			fmt.Fprintf(stderr, "error: %v\n", err)
			return 1
		}
		pPath, err := cli.projectPath(*project, "/branches")
		if err != nil {
			fmt.Fprintf(stderr, "error: %v\n", err)
			return 1
		}
		var out struct {
			Branches []struct {
				ID        string `json:"id"`
				Name      string `json:"name"`
				IsPrimary bool   `json:"is_primary"`
				State     string `json:"state"`
			} `json:"branches"`
			Endpoints []struct {
				ID           string `json:"id"`
				BranchID     string `json:"branch_id"`
				EndpointSlug string `json:"endpoint_slug"`
				Role         string `json:"role"`
				State        string `json:"state"`
			} `json:"endpoints"`
		}
		if _, _, err := cli.doJSON(ctx, http.MethodGet, pPath, nil, &out); err != nil {
			fmt.Fprintf(stderr, "branch list failed: %v\n", err)
			return 1
		}
		if strings.EqualFold(*output, "json") {
			writePrettyJSON(stdout, out)
			return 0
		}
		epByBranch := make(map[string]string)
		epStateByBranch := make(map[string]string)
		for _, ep := range out.Endpoints {
			if ep.Role == "primary" {
				epByBranch[ep.BranchID] = ep.EndpointSlug
				epStateByBranch[ep.BranchID] = ep.State
			}
		}
		tw := tabwriter.NewWriter(stdout, 0, 4, 2, ' ', 0)
		fmt.Fprintln(tw, "NAME\tBRANCH_ID\tPRIMARY\tENDPOINT\tSTATE")
		for _, br := range out.Branches {
			st := firstNonEmpty(epStateByBranch[br.ID], br.State)
			fmt.Fprintf(tw, "%s\t%s\t%v\t%s\t%s\n", br.Name, br.ID, br.IsPrimary, epByBranch[br.ID], st)
		}
		_ = tw.Flush()
		return 0

	case "delete":
		branchRef, flagArgs := extractPositionalAndFlags(rest)
		fs := flag.NewFlagSet("lunadb branch delete", flag.ContinueOnError)
		fs.SetOutput(stderr)
		consoleURL := fs.String("console-url", "", "Control Plane base URL")
		apiKey := fs.String("api-key", "", "Optional API key override")
		org := fs.String("org", "", "Organization ID or slug")
		project := fs.String("project", "", "Project ID, slug, or name")
		cert := fs.String("cert", "", "Optional PEM CA certificate")
		insecure := fs.Bool("insecure", false, "Skip TLS verification")
		if err := fs.Parse(flagArgs); err != nil {
			return 1
		}
		if branchRef == "" && fs.NArg() > 0 {
			branchRef = fs.Arg(0)
		}
		if strings.TrimSpace(branchRef) == "" {
			fmt.Fprintln(stderr, "error: branch name or ID is required: lunadb branch delete <name|id>")
			return 1
		}
		cli, err := newConsoleClient(*consoleURL, *apiKey, *org, *project, *cert, *insecure)
		if err != nil {
			fmt.Fprintf(stderr, "error: %v\n", err)
			return 1
		}
		pPath, err := cli.projectPath(*project, "/branches/"+url.PathEscape(branchRef))
		if err != nil {
			fmt.Fprintf(stderr, "error: %v\n", err)
			return 1
		}
		if _, _, err := cli.doJSON(ctx, http.MethodDelete, pPath, nil, nil); err != nil {
			fmt.Fprintf(stderr, "branch delete failed: %v\n", err)
			return 1
		}
		fmt.Fprintf(stdout, "Deleted branch %s\n", branchRef)
		return 0

	case "wake", "suspend":
		branchRef, flagArgs := extractPositionalAndFlags(rest)
		fs := flag.NewFlagSet("lunadb branch "+sub, flag.ContinueOnError)
		fs.SetOutput(stderr)
		consoleURL := fs.String("console-url", "", "Control Plane base URL")
		apiKey := fs.String("api-key", "", "Optional API key override")
		org := fs.String("org", "", "Organization ID or slug")
		project := fs.String("project", "", "Project ID, slug, or name")
		cert := fs.String("cert", "", "Optional PEM CA certificate")
		insecure := fs.Bool("insecure", false, "Skip TLS verification")
		if err := fs.Parse(flagArgs); err != nil {
			return 1
		}
		if branchRef == "" && fs.NArg() > 0 {
			branchRef = fs.Arg(0)
		}
		if branchRef == "" {
			branchRef = "main"
		}
		cli, err := newConsoleClient(*consoleURL, *apiKey, *org, *project, *cert, *insecure)
		if err != nil {
			fmt.Fprintf(stderr, "error: %v\n", err)
			return 1
		}
		epID, err := resolveBranchPrimaryEndpointID(ctx, cli, *project, branchRef)
		if err != nil {
			fmt.Fprintf(stderr, "error: %v\n", err)
			return 1
		}
		if _, _, err := cli.doJSON(ctx, http.MethodPost, "/api/v1/endpoints/"+url.PathEscape(epID)+"/"+sub, map[string]any{}, nil); err != nil {
			fmt.Fprintf(stderr, "branch %s failed: %v\n", sub, err)
			return 1
		}
		fmt.Fprintf(stdout, "Branch %s (%s) -> %s OK\n", branchRef, epID, sub)
		return 0

	case "url":
		branchRef, flagArgs := extractPositionalAndFlags(rest)
		fs := flag.NewFlagSet("lunadb branch url", flag.ContinueOnError)
		fs.SetOutput(stderr)
		consoleURL := fs.String("console-url", "", "Control Plane base URL")
		apiKey := fs.String("api-key", "", "Optional API key override")
		org := fs.String("org", "", "Organization ID or slug")
		project := fs.String("project", "", "Project ID, slug, or name")
		username := fs.String("user", "", "Database username (default app)")
		ephemeralTTL := fs.Int("ephemeral-token", 0, "Issue bounded-TTL ephemeral token (60..86400s)")
		showSecret := fs.Bool("show-secret", false, "Show unredacted URI in table/json output")
		output := fs.String("output", "table", "Output format: table|json|env")
		cert := fs.String("cert", "", "Optional PEM CA certificate")
		insecure := fs.Bool("insecure", false, "Skip TLS verification")
		if err := fs.Parse(flagArgs); err != nil {
			return 1
		}
		if branchRef == "" && fs.NArg() > 0 {
			branchRef = fs.Arg(0)
		}
		if branchRef == "" {
			branchRef = "main"
		}
		cli, err := newConsoleClient(*consoleURL, *apiKey, *org, *project, *cert, *insecure)
		if err != nil {
			fmt.Fprintf(stderr, "error: %v\n", err)
			return 1
		}
		epID, err := resolveBranchPrimaryEndpointID(ctx, cli, *project, branchRef)
		if err != nil {
			fmt.Fprintf(stderr, "error: %v\n", err)
			return 1
		}
		var out map[string]any
		reqBody := map[string]any{
			"username":                    strings.TrimSpace(*username),
			"ephemeral_token_ttl_seconds": *ephemeralTTL,
		}
		if _, _, err := cli.doJSON(ctx, http.MethodPost, "/api/v1/endpoints/"+url.PathEscape(epID)+"/connection-uri", reqBody, &out); err != nil {
			fmt.Fprintf(stderr, "branch url failed: %v\n", err)
			return 1
		}
		out["branch"] = map[string]any{"name": branchRef}
		renderBranchConnectionOutput(stdout, out, *output, *showSecret)
		return 0

	default:
		fmt.Fprintf(stderr, "unknown branch subcommand %q\n", sub)
		return 1
	}
}

func resolveBranchPrimaryEndpointID(ctx context.Context, cli *consoleClient, projectFlag, branchRef string) (string, error) {
	pPath, err := cli.projectPath(projectFlag, "/branches/"+url.PathEscape(branchRef))
	if err != nil {
		return "", err
	}
	var out struct {
		PrimaryEndpoint *struct {
			ID string `json:"id"`
		} `json:"primary_endpoint"`
	}
	if _, _, err := cli.doJSON(ctx, http.MethodGet, pPath, nil, &out); err != nil {
		return "", err
	}
	if out.PrimaryEndpoint == nil || out.PrimaryEndpoint.ID == "" {
		return "", fmt.Errorf("branch %q has no primary endpoint", branchRef)
	}
	return out.PrimaryEndpoint.ID, nil
}

func renderBranchConnectionOutput(w io.Writer, payload map[string]any, format string, showSecret bool) {
	brMap, _ := payload["branch"].(map[string]any)
	epMap, _ := payload["endpoint"].(map[string]any)
	connMap, _ := payload["connections"].(map[string]any)

	branchID, _ := brMap["id"].(string)
	branchName, _ := brMap["name"].(string)
	epID, _ := epMap["id"].(string)
	host, _ := connMap["host"].(string)
	rawURI, _ := connMap["uri"].(string)
	redacted, _ := connMap["redacted_uri"].(string)
	if redacted == "" && rawURI != "" {
		redacted = redactURI(rawURI)
	}
	edgeURL, _ := connMap["edge_url"].(string)
	authTok, _ := connMap["auth_token"].(string)
	projID, _ := connMap["project_id"].(string)
	if projID == "" {
		if p, ok := brMap["project_id"].(string); ok {
			projID = p
		}
	}

	switch strings.ToLower(strings.TrimSpace(format)) {
	case "env":
		if projID != "" {
			fmt.Fprintf(w, "LUNADB_PROJECT_ID=%s\n", projID)
		}
		if branchID != "" {
			fmt.Fprintf(w, "LUNADB_BRANCH_ID=%s\n", branchID)
		}
		if branchName != "" {
			fmt.Fprintf(w, "LUNADB_BRANCH_NAME=%s\n", branchName)
		}
		if epID != "" {
			fmt.Fprintf(w, "LUNADB_ENDPOINT_ID=%s\n", epID)
		}
		if host != "" {
			fmt.Fprintf(w, "LUNADB_ENDPOINT_HOST=%s\n", host)
		}
		if rawURI != "" {
			fmt.Fprintf(w, "LUNADB_URI=%s\n", rawURI)
		}
		if edgeURL != "" {
			fmt.Fprintf(w, "LUNADB_EDGE_URL=%s\n", edgeURL)
		}
		if authTok != "" {
			fmt.Fprintf(w, "LUNADB_AUTH_TOKEN=%s\n", authTok)
		}

	case "json":
		outCopy := make(map[string]any, len(payload))
		for k, v := range payload {
			outCopy[k] = v
		}
		if !showSecret && connMap != nil {
			safeConn := make(map[string]any, len(connMap))
			for k, v := range connMap {
				switch k {
				case "uri":
					safeConn[k] = redacted
				case "auth_token":
					safeConn[k] = maskSecretPrefix(authTok)
				case "go_snippet", "node_snippet", "edge_snippet", "cli_snippet":
					// Omit raw embedded passwords when --show-secret is false
				default:
					safeConn[k] = v
				}
			}
			outCopy["connections"] = safeConn
		}
		writePrettyJSON(w, outCopy)

	default:
		displayURI := redacted
		if showSecret {
			displayURI = rawURI
		}
		if branchName != "" || branchID != "" {
			fmt.Fprintf(w, "Branch:        %s (%s)\n", firstNonEmpty(branchName, "-"), firstNonEmpty(branchID, "-"))
		}
		if epID != "" || host != "" {
			fmt.Fprintf(w, "Endpoint:      %s (%s)\n", firstNonEmpty(host, "-"), firstNonEmpty(epID, "-"))
		}
		fmt.Fprintf(w, "L4 TLS URI:    %s\n", displayURI)
		fmt.Fprintf(w, "Edge HTTP/2:   %s\n", edgeURL)
		if authTok != "" {
			if showSecret {
				fmt.Fprintf(w, "Auth Token:    %s\n", authTok)
			} else {
				fmt.Fprintf(w, "Auth Token:    %s (pass --show-secret or --output env to reveal)\n", maskSecretPrefix(authTok))
			}
		} else if !showSecret {
			fmt.Fprintln(w, "(Secret masked by default; pass --show-secret or --output env for CI pipelines)")
		}
	}
}

func runBackupCommand(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprintln(stderr, "Usage: lunadb backup <create|list> [flags]")
		return 1
	}
	sub := args[0]
	rest := args[1:]

	fs := flag.NewFlagSet("lunadb backup "+sub, flag.ContinueOnError)
	fs.SetOutput(stderr)
	consoleURL := fs.String("console-url", "", "Control Plane base URL")
	apiKey := fs.String("api-key", "", "Optional API key override")
	org := fs.String("org", "", "Organization ID or slug")
	project := fs.String("project", "", "Project ID, slug, or name")
	output := fs.String("output", "table", "Output format: table|json")
	cert := fs.String("cert", "", "Optional PEM CA certificate")
	insecure := fs.Bool("insecure", false, "Skip TLS verification")
	if err := fs.Parse(rest); err != nil {
		return 1
	}
	cli, err := newConsoleClient(*consoleURL, *apiKey, *org, *project, *cert, *insecure)
	if err != nil {
		fmt.Fprintf(stderr, "error: %v\n", err)
		return 1
	}
	pPath, err := cli.projectPath(*project, "/backups")
	if err != nil {
		fmt.Fprintf(stderr, "error: %v\n", err)
		return 1
	}

	switch sub {
	case "create":
		var out map[string]any
		if _, _, err := cli.doJSON(ctx, http.MethodPost, pPath, map[string]any{}, &out); err != nil {
			fmt.Fprintf(stderr, "backup create failed: %v\n", err)
			return 1
		}
		writePrettyJSON(stdout, out)
		return 0
	case "list":
		var out struct {
			Backups []struct {
				ID        string `json:"id"`
				BranchID  string `json:"branch_id"`
				BaseLSN   any    `json:"base_lsn"`
				SizeBytes any    `json:"size_bytes"`
				Status    string `json:"status"`
				CreatedAt string `json:"created_at"`
			} `json:"backups"`
		}
		if _, _, err := cli.doJSON(ctx, http.MethodGet, pPath, nil, &out); err != nil {
			fmt.Fprintf(stderr, "backup list failed: %v\n", err)
			return 1
		}
		if strings.EqualFold(*output, "json") {
			writePrettyJSON(stdout, out)
			return 0
		}
		tw := tabwriter.NewWriter(stdout, 0, 4, 2, ' ', 0)
		fmt.Fprintln(tw, "BACKUP_ID\tBRANCH_ID\tBASE_LSN\tBYTES\tSTATUS\tCREATED_AT")
		for _, b := range out.Backups {
			fmt.Fprintf(tw, "%s\t%s\t%v\t%v\t%s\t%s\n", b.ID, b.BranchID, b.BaseLSN, b.SizeBytes, b.Status, b.CreatedAt)
		}
		_ = tw.Flush()
		return 0
	default:
		fmt.Fprintf(stderr, "unknown backup subcommand %q\n", sub)
		return 1
	}
}

func runRestoreCommand(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("lunadb restore", flag.ContinueOnError)
	fs.SetOutput(stderr)
	consoleURL := fs.String("console-url", "", "Control Plane base URL")
	apiKey := fs.String("api-key", "", "Optional API key override")
	org := fs.String("org", "", "Organization ID or slug")
	project := fs.String("project", "", "Project ID, slug, or name")
	backupID := fs.String("backup", "", "Base backup ID (optional when --target-time is supplied)")
	targetBranch := fs.String("target-branch", "", "Name for the restored branch")
	targetTime := fs.String("target-time", "", "Optional RFC3339 PITR target timestamp")
	targetLSN := fs.Uint64("target-lsn", 0, "Optional PITR target LSN")
	showSecret := fs.Bool("show-secret", false, "Reveal connection secret")
	output := fs.String("output", "table", "Output format: table|json|env")
	cert := fs.String("cert", "", "Optional PEM CA certificate")
	insecure := fs.Bool("insecure", false, "Skip TLS verification")
	if err := fs.Parse(args); err != nil {
		return 1
	}
	cli, err := newConsoleClient(*consoleURL, *apiKey, *org, *project, *cert, *insecure)
	if err != nil {
		fmt.Fprintf(stderr, "error: %v\n", err)
		return 1
	}
	pPath, err := cli.projectPath(*project, "/pitr/restore")
	if err != nil {
		fmt.Fprintf(stderr, "error: %v\n", err)
		return 1
	}
	req := map[string]any{
		"backup_id":          strings.TrimSpace(*backupID),
		"target_branch_name": strings.TrimSpace(*targetBranch),
		"target_time":        strings.TrimSpace(*targetTime),
	}
	if *targetLSN > 0 {
		req["target_lsn"] = *targetLSN
	}
	var out map[string]any
	if _, _, err := cli.doJSON(ctx, http.MethodPost, pPath, req, &out); err != nil {
		fmt.Fprintf(stderr, "restore failed: %v\n", err)
		return 1
	}
	renderBranchConnectionOutput(stdout, out, *output, *showSecret)
	return 0
}

// extractPositionalAndFlags allows passing flags either before or after a single positional argument
// (e.g. `lunadb branch create pr-42 --project app` OR `lunadb branch create --project app pr-42`).
func extractPositionalAndFlags(args []string) (string, []string) {
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		return args[0], args[1:]
	}
	return "", args
}

func writePrettyJSON(w io.Writer, v any) {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(v)
}
