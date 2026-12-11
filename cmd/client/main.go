package main

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
)

type parsedCLIConnection struct {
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

func redactURIString(raw string) string {
	idx := strings.Index(raw, "://")
	if idx < 0 {
		return "<redacted-uri>"
	}
	scheme := raw[:idx+3]
	rest := raw[idx+3:]
	if at := strings.IndexByte(rest, '@'); at >= 0 {
		rest = "***@" + rest[at+1:]
	}
	if q := strings.IndexByte(rest, '?'); q >= 0 {
		rest = rest[:q] + "?***"
	}
	return scheme + rest
}

// parseCLIURI parses lunadb:// or lunadbs:// connection URIs without leaking credentials in errors.
func parseCLIURI(raw string) (parsedCLIConnection, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return parsedCLIConnection{}, errors.New("empty connection URI")
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return parsedCLIConnection{}, fmt.Errorf("invalid connection URI %s", redactURIString(trimmed))
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "lunadb" && scheme != "lunadbs" {
		return parsedCLIConnection{}, fmt.Errorf("unsupported URI scheme %q (expected lunadb:// or lunadbs://)", u.Scheme)
	}
	host := u.Hostname()
	if host == "" {
		return parsedCLIConnection{}, fmt.Errorf("connection URI missing host: %s", redactURIString(trimmed))
	}
	port := u.Port()
	if port == "" {
		port = "5876"
	} else {
		pNum, pErr := strconv.Atoi(port)
		if pErr != nil || pNum <= 0 || pNum > 65535 {
			return parsedCLIConnection{}, fmt.Errorf("invalid port %q in URI", port)
		}
	}

	var user, pass string
	if u.User != nil {
		user = u.User.Username()
		pass, _ = u.User.Password()
	}
	dbName := strings.Trim(u.Path, "/")
	q := u.Query()
	caPath := strings.TrimSpace(q.Get("ca"))
	if caPath == "" {
		caPath = strings.TrimSpace(q.Get("cert"))
	}
	serverName := strings.TrimSpace(q.Get("servername"))
	if serverName == "" {
		serverName = strings.TrimSpace(q.Get("serverName"))
	}
	insecure := false
	for _, k := range []string{"insecureSkipVerify", "insecure", "tlsInsecureSkipVerify"} {
		if v := strings.TrimSpace(q.Get(k)); v != "" {
			b, bErr := strconv.ParseBool(v)
			if bErr != nil {
				return parsedCLIConnection{}, fmt.Errorf("invalid boolean for %s in URI", k)
			}
			if b {
				insecure = true
			}
		}
	}

	return parsedCLIConnection{
		Addr:               net.JoinHostPort(host, port),
		Host:               host,
		ServerName:         serverName,
		Username:           user,
		Password:           pass,
		Token:              strings.TrimSpace(q.Get("token")),
		Database:           dbName,
		CAPath:             caPath,
		InsecureSkipVerify: insecure,
	}, nil
}

// loadOptionalRootCAs loads a custom PEM certificate pool if an explicit flag, LUNADB_CERT env,
// URI ?ca= path, or auto-discovered local certificates/server.crt exists; otherwise returns (nil, false, nil)
// so crypto/tls uses the operating system's trusted Root CA store.
func loadOptionalRootCAs(certFlag string, certExplicit bool, uriCAPath string) (*x509.CertPool, bool, error) {
	envCert := strings.TrimSpace(os.Getenv("LUNADB_CERT"))
	explicit := certExplicit || envCert != "" || uriCAPath != ""

	var candidatePath string
	switch {
	case certExplicit:
		candidatePath = certFlag
	case uriCAPath != "":
		candidatePath = uriCAPath
	case envCert != "":
		candidatePath = envCert
	default:
		resolved := resolveCertPath(certFlag, false)
		if isRegularFile(resolved) {
			candidatePath = resolved
		}
	}

	if candidatePath == "" {
		// Fall back cleanly to OS system Root CAs!
		return nil, false, nil
	}

	caCert, err := os.ReadFile(candidatePath)
	if err != nil {
		if explicit {
			return nil, false, fmt.Errorf("failed to read TLS certificate '%s': %w", candidatePath, err)
		}
		return nil, false, nil
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caCert) {
		return nil, false, fmt.Errorf("failed to parse PEM certificate from '%s'", candidatePath)
	}
	return pool, true, nil
}

func main() {
	log.SetFlags(0)

	urlPtr := flag.String("url", "", "Connection URI (e.g. lunadb://user:pass@host:5876/default)")
	usernamePtr := flag.String("u", "", "Username for authentication")
	passwordPtr := flag.String("p", "", "Password for authentication (prefer omitting -p to enter interactively or use LUNADB_PASSWORD)")
	certPathPtr := flag.String("cert", defaultCertRelPath, "Optional path to a custom CA/server PEM certificate (defaults to local certificates/server.crt if present, else OS Root CAs)")
	insecurePtr := flag.Bool("insecure", false, "Skip TLS certificate verification (development/testing only)")
	flag.Parse()

	var certFlagExplicit, userExplicit, passExplicit, insecureExplicit bool
	flag.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "cert":
			certFlagExplicit = true
		case "u":
			userExplicit = true
		case "p":
			passExplicit = true
		case "insecure":
			insecureExplicit = true
		}
	})

	addr := "localhost:5876"
	var uriCfg parsedCLIConnection
	rawURI := strings.TrimSpace(*urlPtr)
	if rawURI == "" && flag.NArg() > 0 && (strings.HasPrefix(flag.Arg(0), "lunadb://") || strings.HasPrefix(flag.Arg(0), "lunadbs://")) {
		rawURI = flag.Arg(0)
	} else if flag.NArg() > 0 {
		addr = flag.Arg(0)
	}

	if rawURI != "" {
		parsed, err := parseCLIURI(rawURI)
		if err != nil {
			log.Fatal(colorErr("Error: %v", err))
		}
		uriCfg = parsed
		addr = parsed.Addr
	}

	host, _, err := net.SplitHostPort(addr)
	if err != nil || host == "" {
		log.Fatal(colorErr("Error: The server address must be in 'host:port', '[ipv6]:port', or 'lunadb://...' format. Provided: %s", addr))
	}

	serverName := host
	if uriCfg.ServerName != "" {
		serverName = uriCfg.ServerName
	}
	insecure := uriCfg.InsecureSkipVerify
	if insecureExplicit {
		insecure = *insecurePtr
	}

	caCertPool, usedCustomCA, err := loadOptionalRootCAs(*certPathPtr, certFlagExplicit, uriCfg.CAPath)
	if err != nil {
		log.Fatal(colorErr("%v", err))
	}

	fmt.Println(colorInfo("Connecting to LunaDB server at ", addr))
	if insecure {
		fmt.Println(colorErr("WARNING: TLS certificate verification is DISABLED (-insecure). Do not use in production!"))
	} else if !usedCustomCA {
		fmt.Println(colorInfo("Using operating system trusted Root CAs for TLS verification."))
	}

	tlsConfig := &tls.Config{
		RootCAs:            caCertPool,
		ServerName:         serverName,
		MinVersion:         tls.VersionTLS12,
		InsecureSkipVerify: insecure,
	}

	conn, err := tls.Dial("tcp", addr, tlsConfig)
	if err != nil {
		log.Fatal(colorErr("Failed to connect via TLS to %s: %v", addr, err))
	}
	defer conn.Close()

	fmt.Println(colorOK("√ Connected securely (TLS 1.2+)."))

	user := uriCfg.Username
	if userExplicit {
		user = *usernamePtr
	}
	pass := uriCfg.Password
	if passExplicit {
		pass = *passwordPtr
	}
	if pass == "" {
		pass = os.Getenv("LUNADB_PASSWORD")
	}

	client := newCLI(conn)
	if err := client.runWithOptions(user, pass, uriCfg.Token, uriCfg.Database); err != nil {
		log.Fatal(colorErr("Client error: %v", err))
	}
}
