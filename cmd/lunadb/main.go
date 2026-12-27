package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"lunadb/internal/store"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := runCLI(ctx, os.Args[1:], os.Stdin, os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

func runCLI(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		printUsage(stdout)
		return 0
	}
	switch args[0] {
	case "help", "-h", "--help":
		printUsage(stdout)
		return 0
	case "version", "-v", "--version":
		fmt.Fprintf(stdout, "lunadb version %s\n", cliVersion)
		return 0
	case "auth":
		return runAuthCommand(ctx, args[1:], stdin, stdout, stderr)
	case "branch":
		return runBranchCommand(ctx, args[1:], stdout, stderr)
	case "backup":
		return runBackupCommand(ctx, args[1:], stdout, stderr)
	case "restore":
		return runRestoreCommand(ctx, args[1:], stdout, stderr)
	case "import":
		return runImportCommand(ctx, args[1:], stdin, stdout, stderr)
	case "export":
		return runExportCommand(ctx, args[1:], stdout, stderr)
	case "schema":
		return runSchemaCommand(ctx, args[1:], stdout, stderr)
	case "query":
		return runQueryOrExplainCommand(ctx, false, args[1:], stdout, stderr)
	case "explain":
		return runQueryOrExplainCommand(ctx, true, args[1:], stdout, stderr)
	case "mget":
		return runMGetCommand(ctx, args[1:], stdout, stderr)
	case "rollup":
		return runRollupCommand(ctx, args[1:], stdout, stderr)
	case "db":
		if len(args) >= 2 && args[1] == "mget" {
			return runMGetCommand(ctx, args[2:], stdout, stderr)
		}
		fmt.Fprintf(stderr, "usage: lunadb db mget <collection> <key1> [key2 ...]\n")
		return 1
	case "watch":
		return runWatchCommand(ctx, args[1:], stdout, stderr)
	case "shell":
		return runShellCommand(ctx, args[1:], stdin, stdout, stderr)
	default:
		fmt.Fprintf(stderr, "unknown command %q (run 'lunadb help' for usage)\n", args[0])
		return 1
	}
}

func printUsage(w io.Writer) {
	fmt.Fprintf(w, `LunaDB Official CLI (%s) — Cloud Branching, CI/CD, Streaming Import/Export & Schema Migrations

Usage:
  lunadb <command> [subcommand] [flags]

Cloud & CI/CD Commands:
  auth     login|status|logout       Authenticate with LunaDB Cloud Control Plane (API Key or session)
  branch   create|list|delete|url    Manage instant database branches & preview environments (--output env)
           wake|suspend
  backup   create|list               Trigger or list encrypted backups
  restore                            Point-in-Time Recovery (PITR) into a new branch

Data & Schema Commands (L4 TLS --uri or HTTP/2 Edge --edge-url):
  import                             Stream NDJSON / JSON-array / MongoDB Extended JSON v2 in O(1) RAM
  export                             Deterministic keyset-paginated NDJSON export
  schema   pull|diff|apply           Declarative schema & B-Tree/BM25/HNSW index migrations (lunadb.schema.json)
  query                              Execute JSON/Hybrid BM25+Vector query
  mget                               Batch-fetch multiple documents by _id over a single snapshot
  rollup   create|list|delete|query  Manage native incremental materialized rollups
  explain                            Inspect cost-based & hybrid query execution plan
  watch                              Stream real-time Change Streams CDC events as NDJSON
  shell                              Interactive LunaDB REPL session
  version                            Print CLI version
`, cliVersion)
}

func runMGetCommand(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("mget", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var dbOpts dbConnectOptions
	fs.StringVar(&dbOpts.URI, "uri", "", "L4 TLS connection URI")
	fs.StringVar(&dbOpts.EdgeURL, "edge-url", "", "HTTP/2 Edge gateway URL")
	fs.StringVar(&dbOpts.Token, "token", "", "Bearer session token")
	fs.StringVar(&dbOpts.Username, "username", "", "Database username")
	fs.StringVar(&dbOpts.Password, "password", "", "Database password")
	fs.StringVar(&dbOpts.CertPath, "ca", "", "Path to PEM CA certificate")
	fs.StringVar(&dbOpts.ServerName, "servername", "", "TLS SNI override")
	fs.BoolVar(&dbOpts.Insecure, "insecure", false, "Skip TLS verification")
	if err := fs.Parse(args); err != nil {
		return 1
	}
	pos := fs.Args()
	if len(pos) < 2 {
		fmt.Fprintf(stderr, "usage: lunadb mget [flags] <collection> <key1> [key2 ...]\n")
		return 1
	}
	db, err := openDBClient(ctx, dbOpts)
	if err != nil {
		fmt.Fprintf(stderr, "mget connect failed: %v\n", err)
		return 1
	}
	defer db.Close()
	docs, missing, err := db.GetMany(ctx, pos[0], pos[1:])
	if err != nil {
		fmt.Fprintf(stderr, "mget failed: %v\n", err)
		return 1
	}
	enc := json.NewEncoder(stdout)
	enc.SetIndent("", "  ")
	_ = enc.Encode(map[string]any{"results": docs, "missing": missing})
	return 0
}

func runRollupCommand(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprintf(stderr, "usage: lunadb rollup <create|list|delete|query> [flags] ...\n")
		return 1
	}
	sub := args[0]
	fs := flag.NewFlagSet("rollup "+sub, flag.ContinueOnError)
	fs.SetOutput(stderr)
	var dbOpts dbConnectOptions
	bindDBFlags(fs, &dbOpts)
	if err := fs.Parse(args[1:]); err != nil {
		return 1
	}
	pos := fs.Args()
	db, err := openDBClient(ctx, dbOpts)
	if err != nil {
		fmt.Fprintf(stderr, "rollup connect failed: %v\n", err)
		return 1
	}
	defer db.Close()

	switch sub {
	case "list":
		if len(pos) < 1 {
			fmt.Fprintf(stderr, "usage: lunadb rollup list [flags] <collection>\n")
			return 1
		}
		rollups, err := db.RollupList(ctx, pos[0])
		if err != nil {
			fmt.Fprintf(stderr, "rollup list failed: %v\n", err)
			return 1
		}
		writePrettyJSON(stdout, map[string]any{"rollups": rollups})
		return 0
	case "create":
		if len(pos) < 2 {
			fmt.Fprintf(stderr, "usage: lunadb rollup create [flags] <collection> <spec-json>\n")
			return 1
		}
		var spec store.RollupSpec
		if err := json.Unmarshal([]byte(pos[1]), &spec); err != nil {
			fmt.Fprintf(stderr, "invalid rollup spec JSON: %v\n", err)
			return 1
		}
		created, err := db.RollupCreate(ctx, pos[0], spec)
		if err != nil {
			fmt.Fprintf(stderr, "rollup create failed: %v\n", err)
			return 1
		}
		writePrettyJSON(stdout, map[string]any{"rollup": created})
		return 0
	case "delete":
		if len(pos) < 2 {
			fmt.Fprintf(stderr, "usage: lunadb rollup delete [flags] <collection> <name>\n")
			return 1
		}
		if err := db.RollupDelete(ctx, pos[0], pos[1]); err != nil {
			fmt.Fprintf(stderr, "rollup delete failed: %v\n", err)
			return 1
		}
		writePrettyJSON(stdout, map[string]any{"ok": true})
		return 0
	case "query":
		if len(pos) < 2 {
			fmt.Fprintf(stderr, "usage: lunadb rollup query [flags] <collection> <name> [query-json]\n")
			return 1
		}
		qMap := map[string]any{}
		if len(pos) >= 3 && strings.TrimSpace(pos[2]) != "" {
			if err := json.Unmarshal([]byte(pos[2]), &qMap); err != nil {
				fmt.Fprintf(stderr, "invalid query JSON: %v\n", err)
				return 1
			}
		}
		rows, err := db.RollupQuery(ctx, pos[0], pos[1], qMap)
		if err != nil {
			fmt.Fprintf(stderr, "rollup query failed: %v\n", err)
			return 1
		}
		writePrettyJSON(stdout, map[string]any{"results": rows})
		return 0
	default:
		fmt.Fprintf(stderr, "unknown rollup subcommand %q (expected create|list|delete|query)\n", sub)
		return 1
	}
}

func runShellCommand(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("lunadb shell", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var dbOpts dbConnectOptions
	bindDBFlags(fs, &dbOpts)
	if err := fs.Parse(args); err != nil {
		return 1
	}
	if dbOpts.URI == "" && fs.NArg() > 0 {
		dbOpts.URI = fs.Arg(0)
	}
	db, err := openDBClient(ctx, dbOpts)
	if err != nil {
		fmt.Fprintf(stderr, "connection error: %v\n", err)
		return 1
	}
	defer db.Close()

	fmt.Fprintln(stdout, "Connected to LunaDB interactive shell. Commands: collections | create <col> | indexes <col> | query <col> <json> | explain <col> <json> | exit")
	scanner := bufio.NewScanner(stdin)
	scanner.Buffer(make([]byte, 64<<10), 16<<20)
	for {
		fmt.Fprint(stdout, "lunadb> ")
		if !scanner.Scan() {
			fmt.Fprintln(stdout)
			if err := scanner.Err(); err != nil {
				fmt.Fprintf(stderr, "input error: %v\n", err)
				return 1
			}
			return 0
		}
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		if line == "exit" || line == "quit" {
			return 0
		}
		parts := strings.SplitN(line, " ", 3)
		verb := strings.ToLower(parts[0])
		switch verb {
		case "help":
			fmt.Fprintln(stdout, "  collections                 List collections")
			fmt.Fprintln(stdout, "  create <collection>         Create collection")
			fmt.Fprintln(stdout, "  indexes <collection>        List index specs")
			fmt.Fprintln(stdout, "  schema <collection>         Inspect collection schema")
			fmt.Fprintln(stdout, "  query <collection> [json]   Run query")
			fmt.Fprintln(stdout, "  explain <collection> [json] Explain query plan")
			fmt.Fprintln(stdout, "  exit                        Quit shell")
		case "collections":
			cols, err := db.ListCollections(ctx)
			if err != nil {
				fmt.Fprintf(stderr, "error: %v\n", err)
				continue
			}
			writePrettyJSON(stdout, cols)
		case "create":
			if len(parts) < 2 {
				fmt.Fprintln(stderr, "usage: create <collection>")
				continue
			}
			if err := db.CreateCollection(ctx, strings.TrimSpace(parts[1])); err != nil {
				fmt.Fprintf(stderr, "error: %v\n", err)
				continue
			}
			fmt.Fprintln(stdout, "OK")
		case "indexes":
			if len(parts) < 2 {
				fmt.Fprintln(stderr, "usage: indexes <collection>")
				continue
			}
			specs, err := db.ListIndexes(ctx, strings.TrimSpace(parts[1]))
			if err != nil {
				fmt.Fprintf(stderr, "error: %v\n", err)
				continue
			}
			writePrettyJSON(stdout, specs)
		case "schema":
			if len(parts) < 2 {
				fmt.Fprintln(stderr, "usage: schema <collection>")
				continue
			}
			sc, err := db.GetSchema(ctx, strings.TrimSpace(parts[1]))
			if err != nil {
				fmt.Fprintf(stderr, "error: %v\n", err)
				continue
			}
			writePrettyJSON(stdout, sc)
		case "query", "explain":
			if len(parts) < 2 {
				fmt.Fprintf(stderr, "usage: %s <collection> [json]\n", verb)
				continue
			}
			rawQ := "{}"
			if len(parts) == 3 {
				rawQ = parts[2]
			}
			var qMap map[string]any
			if err := json.Unmarshal([]byte(rawQ), &qMap); err != nil {
				fmt.Fprintf(stderr, "invalid JSON: %v\n", err)
				continue
			}
			if verb == "explain" {
				qMap["explain"] = true
			}
			docs, nextCur, exp, err := db.QueryPage(ctx, strings.TrimSpace(parts[1]), qMap)
			if err != nil {
				fmt.Fprintf(stderr, "error: %v\n", err)
				continue
			}
			if verb == "explain" {
				writePrettyJSON(stdout, exp)
			} else {
				writePrettyJSON(stdout, map[string]any{"results": docs, "next_cursor": nextCur})
			}
		default:
			fmt.Fprintf(stderr, "unknown shell command %q (type 'help')\n", verb)
		}
	}
}
