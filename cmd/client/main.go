package main

import (
	"crypto/tls"
	"crypto/x509"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
)

func main() {
	log.SetFlags(0)

	usernamePtr := flag.String("u", "", "Username for authentication")
	passwordPtr := flag.String("p", "", "Password for authentication (prefer omitting -p to enter interactively or use LUNADB_PASSWORD)")
	certPathPtr := flag.String("cert", defaultCertRelPath, "Path to the server's TLS certificate (or set LUNADB_CERT)")
	flag.Parse()

	certFlagExplicit := false
	flag.Visit(func(f *flag.Flag) {
		if f.Name == "cert" {
			certFlagExplicit = true
		}
	})
	certPath := resolveCertPath(*certPathPtr, certFlagExplicit)

	addr := "localhost:5876"
	if flag.NArg() > 0 {
		addr = flag.Arg(0)
	}

	host, _, err := net.SplitHostPort(addr)
	if err != nil || host == "" {
		log.Fatal(colorErr("Error: The server address must be in 'host:port' or '[ipv6]:port' format. Provided: %s", addr))
	}

	fmt.Println(colorInfo("Connecting to LunaDB server at ", addr))
	caCert, err := os.ReadFile(certPath)
	if err != nil {
		log.Fatal(colorErr("Failed to read server certificate '%s': %v (use -cert <path> to specify location)", certPath, err))
	}
	caCertPool := x509.NewCertPool()
	if !caCertPool.AppendCertsFromPEM(caCert) {
		log.Fatal(colorErr("Failed to parse PEM certificate from '%s'", certPath))
	}

	tlsConfig := &tls.Config{
		RootCAs:    caCertPool,
		ServerName: host,
		MinVersion: tls.VersionTLS12,
	}

	conn, err := tls.Dial("tcp", addr, tlsConfig)
	if err != nil {
		log.Fatal(colorErr("Failed to connect via TLS to %s: %v", addr, err))
	}
	defer conn.Close()

	fmt.Println(colorOK("√ Connected securely."))

	pass := *passwordPtr
	if pass == "" {
		pass = os.Getenv("LUNADB_PASSWORD")
	}

	client := newCLI(conn)
	if err := client.run(*usernamePtr, pass); err != nil {
		log.Fatal(colorErr("Client error: %v", err))
	}
}
