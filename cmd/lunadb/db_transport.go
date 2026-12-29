package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"reflect"
	"sort"
	"strings"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/protocol"
	"lunadb/internal/store"
)

// dbConnectOptions configures either L4 Binary TLS (--uri / LUNADB_URI) or HTTP/2 Edge (--edge-url / LUNADB_EDGE_URL).
type dbConnectOptions struct {
	URI        string
	EdgeURL    string
	Token      string
	Username   string
	Password   string
	CertPath   string
	ServerName string
	Insecure   bool
}

// dbClient abstracts LunaDB data-plane operations across L4 TLS (:5876/:15876) and Edge HTTP/2 (:8443).
type dbClient interface {
	Close() error
	ListCollections(ctx context.Context) ([]string, error)
	CreateCollection(ctx context.Context, col string) error
	GetSchema(ctx context.Context, col string) (*store.CollectionSchema, error)
	SetSchema(ctx context.Context, col string, schema *store.CollectionSchema) error
	ListIndexes(ctx context.Context, col string) ([]store.IndexSpec, error)
	CreateIndexEx(ctx context.Context, col string, spec store.IndexSpec) (store.IndexSpec, error)
	DeleteIndex(ctx context.Context, col, name string) error
	InsertBatch(ctx context.Context, col string, items map[string][]byte, onDuplicate string) (inserted, updated, skipped int, err error)
	QueryPage(ctx context.Context, col string, query map[string]any) (docs []bson.M, nextCursor string, explain bson.M, err error)
	Mutate(ctx context.Context, col, key string, req map[string]any) (map[string]any, error)
	GetMany(ctx context.Context, col string, keys []string, readPref string, minLSN uint64) (docs []bson.M, missing []string, err error)
	RollupCreate(ctx context.Context, col string, spec store.RollupSpec) (store.RollupSpec, error)
	RollupList(ctx context.Context, col string) ([]store.RollupSpec, error)
	RollupDelete(ctx context.Context, col, name string) error
	RollupQuery(ctx context.Context, col, name string, query map[string]any) ([]bson.M, error)
	Watch(ctx context.Context, opts map[string]any, onEvent func(event map[string]any) error) error
}

func resolveDBTransport(opts dbConnectOptions) (useEdge bool, rawURI, rawEdge, tok, user, pass string, ok bool) {
	flagURI := strings.TrimSpace(opts.URI)
	flagEdge := strings.TrimSpace(opts.EdgeURL)
	envURI := strings.TrimSpace(os.Getenv("LUNADB_URI"))
	envEdge := strings.TrimSpace(os.Getenv("LUNADB_EDGE_URL"))
	envTok := firstNonEmpty(os.Getenv("LUNADB_AUTH_TOKEN"), os.Getenv("LUNADB_TOKEN"))
	envUser := strings.TrimSpace(os.Getenv("LUNADB_USER"))
	envPass := strings.TrimSpace(os.Getenv("LUNADB_PASSWORD"))

	rawURI = firstNonEmpty(flagURI, envURI)
	rawEdge = firstNonEmpty(flagEdge, envEdge)
	tok = firstNonEmpty(opts.Token, envTok)
	user = firstNonEmpty(opts.Username, envUser)
	pass = firstNonEmpty(opts.Password, envPass)

	// Explicit CLI target flags always take precedence over environment variables.
	if flagURI != "" {
		return false, rawURI, rawEdge, tok, user, pass, true
	}
	if flagEdge != "" {
		return true, rawURI, rawEdge, tok, user, pass, true
	}

	// Neither --uri nor --edge-url flag was passed: prefer LUNADB_URI unless it lacks credentials
	// and explicit Edge credentials were supplied alongside LUNADB_EDGE_URL.
	if envURI != "" {
		hasExplicitEdgeCreds := envTok != "" || (envUser != "" && envPass != "")
		if parsed, err := parseLunaDBURI(envURI); err == nil {
			uriHasCreds := parsed.Token != "" || (parsed.Username != "" && parsed.Password != "")
			if !uriHasCreds && envEdge != "" && hasExplicitEdgeCreds {
				return true, rawURI, rawEdge, tok, user, pass, true
			}
		}
		return false, rawURI, rawEdge, tok, user, pass, true
	}
	if envEdge != "" {
		return true, rawURI, rawEdge, tok, user, pass, true
	}
	return false, "", "", tok, user, pass, false
}

func openDBClient(ctx context.Context, opts dbConnectOptions) (dbClient, error) {
	useEdge, rawURI, rawEdge, tok, user, pass, ok := resolveDBTransport(opts)
	if !ok {
		return nil, errors.New("database target required: pass --uri <lunadb://...> (or LUNADB_URI) or --edge-url <https://...> (or LUNADB_EDGE_URL)")
	}
	if useEdge {
		return newEdgeDBClient(rawEdge, tok, user, pass, opts.CertPath, opts.ServerName, opts.Insecure)
	}
	return dialL4DBClientWithRetry(ctx, rawURI, tok, user, pass, opts.CertPath, opts.ServerName, opts.Insecure)
}

// ============================================================================
// L4 Binary Wire Protocol v2 TLS Client (pooled on demand for concurrent import)
// ============================================================================

type l4DialParams struct {
	addr       string
	database   string
	token      string
	username   string
	password   string
	tlsCfg     *tls.Config
}

type l4Conn struct {
	mu   sync.Mutex
	conn net.Conn
}

type l4DBClient struct {
	params l4DialParams
	poolMu sync.Mutex
	idle   []*l4Conn
	closed bool
}

func dialL4DBClientWithRetry(ctx context.Context, rawURI, flagTok, flagUser, flagPass, flagCert, flagSNI string, flagInsecure bool) (*l4DBClient, error) {
	parsed, err := parseLunaDBURI(rawURI)
	if err != nil {
		return nil, err
	}
	caPool, err := buildCustomCertPool(firstNonEmpty(flagCert, parsed.CAPath))
	if err != nil {
		return nil, err
	}
	sni := firstNonEmpty(flagSNI, parsed.ServerName, parsed.Host)
	params := l4DialParams{
		addr:     parsed.Addr,
		database: parsed.Database,
		token:    firstNonEmpty(flagTok, parsed.Token),
		username: firstNonEmpty(flagUser, parsed.Username),
		password: firstNonEmpty(flagPass, parsed.Password),
		tlsCfg: &tls.Config{
			MinVersion:         tls.VersionTLS12,
			RootCAs:            caPool,
			ServerName:         sni,
			InsecureSkipVerify: flagInsecure || parsed.InsecureSkipVerify,
		},
	}
	cli := &l4DBClient{params: params}
	c, err := cli.acquire(ctx)
	if err != nil {
		return nil, err
	}
	cli.release(c)
	return cli, nil
}

func (c *l4DBClient) dialOne(ctx context.Context) (*l4Conn, error) {
	backoff := 200 * time.Millisecond
	for attempt := 0; attempt < 12; attempt++ {
		d := &tls.Dialer{
			NetDialer: &net.Dialer{Timeout: 15 * time.Second, KeepAlive: 30 * time.Second},
			Config:    c.params.tlsCfg.Clone(),
		}
		nc, err := d.DialContext(ctx, "tcp", c.params.addr)
		if err != nil {
			return nil, err
		}
		_ = nc.SetDeadline(time.Now().Add(30 * time.Second))

		// Negotiate mandatory Protocol v3 CmdHello
		helloBytes, _ := bson.Marshal(protocol.ClientHello{
			ProtocolVersion: 3,
			ClientName:      "lunadb-cli",
			ClientVersion:   cliVersion,
			Database:        c.params.database,
			Capabilities:    protocol.ServerCapabilitiesV3,
		})
		if wErr := protocol.WriteHelloCommand(nc, helloBytes); wErr != nil {
			_ = nc.Close()
			return nil, wErr
		}
		st, msg, data, rErr := protocol.ReadResponse(nc)
		if rErr != nil {
			_ = nc.Close()
			return nil, rErr
		}
		if st != protocol.StatusOk {
			var se protocol.StructuredError
			_ = bson.Unmarshal(data, &se)
			_ = nc.Close()
			if se.Code == protocol.ErrCodeEndpointWaking || (se.Code == protocol.ErrCodeTenantSuspended && se.Retryable) {
				select {
				case <-ctx.Done():
					return nil, ctx.Err()
				case <-time.After(backoff):
					if backoff < 2*time.Second {
						backoff *= 2
					}
					continue
				}
			}
			return nil, formatWireErr(st, msg, data)
		}

		// Authenticate via Bearer Token or Username/Password
		if c.params.token != "" {
			if err := protocol.WriteAuthTokenCommand(nc, c.params.token); err != nil {
				_ = nc.Close()
				return nil, err
			}
		} else if c.params.username != "" {
			if err := protocol.WriteAuthenticateCommand(nc, c.params.username, c.params.password); err != nil {
				_ = nc.Close()
				return nil, err
			}
		} else {
			_ = nc.Close()
			return nil, errors.New("database credentials missing in URI / flags (supply username:password or ?token=...)")
		}
		aSt, aMsg, aData, aErr := protocol.ReadResponse(nc)
		_ = nc.SetDeadline(time.Time{})
		if aErr != nil {
			_ = nc.Close()
			return nil, aErr
		}
		if aSt != protocol.StatusOk {
			_ = nc.Close()
			return nil, formatWireErr(aSt, aMsg, aData)
		}
		return &l4Conn{conn: nc}, nil
	}
	return nil, errors.New("timed out waiting for endpoint to wake")
}

func formatWireErr(status protocol.ResponseStatus, msg string, data []byte) error {
	if len(data) > 0 {
		var se protocol.StructuredError
		if bson.Unmarshal(data, &se) == nil && (se.Code != "" || se.Message != "") {
			m := se.Message
			if m == "" {
				m = msg
			}
			return fmt.Errorf("%s: %s", se.Code, m)
		}
	}
	if msg != "" {
		return fmt.Errorf("lunadb status 0x%02x: %s", status, msg)
	}
	return fmt.Errorf("lunadb error status 0x%02x", status)
}

func (c *l4DBClient) acquire(ctx context.Context) (*l4Conn, error) {
	c.poolMu.Lock()
	if c.closed {
		c.poolMu.Unlock()
		return nil, errors.New("db client closed")
	}
	n := len(c.idle)
	if n > 0 {
		lc := c.idle[n-1]
		c.idle = c.idle[:n-1]
		c.poolMu.Unlock()
		return lc, nil
	}
	c.poolMu.Unlock()
	return c.dialOne(ctx)
}

func (c *l4DBClient) release(lc *l4Conn) {
	if lc == nil || lc.conn == nil {
		return
	}
	c.poolMu.Lock()
	if c.closed || len(c.idle) >= 16 {
		c.poolMu.Unlock()
		_ = lc.conn.Close()
		return
	}
	c.idle = append(c.idle, lc)
	c.poolMu.Unlock()
}

func (c *l4DBClient) Close() error {
	c.poolMu.Lock()
	c.closed = true
	conns := c.idle
	c.idle = nil
	c.poolMu.Unlock()
	for _, lc := range conns {
		if lc.conn != nil {
			_ = lc.conn.Close()
		}
	}
	return nil
}

func (c *l4DBClient) roundTrip(ctx context.Context, writeFn func(w io.Writer) error) (protocol.ResponseStatus, string, []byte, error) {
	lc, err := c.acquire(ctx)
	if err != nil {
		return 0, "", nil, err
	}
	lc.mu.Lock()
	deadline := time.Now().Add(60 * time.Second)
	if dl, ok := ctx.Deadline(); ok && dl.Before(deadline) {
		deadline = dl
	}
	_ = lc.conn.SetDeadline(deadline)
	var frameBuf bytes.Buffer
	if err := writeFn(&frameBuf); err != nil {
		_ = lc.conn.SetDeadline(time.Time{})
		lc.mu.Unlock()
		c.release(lc)
		return 0, "", nil, err
	}
	if _, err := lc.conn.Write(frameBuf.Bytes()); err != nil {
		lc.mu.Unlock()
		_ = lc.conn.Close()
		return 0, "", nil, err
	}
	st, msg, data, rErr := protocol.ReadResponse(lc.conn)
	_ = lc.conn.SetDeadline(time.Time{})
	lc.mu.Unlock()
	if rErr != nil {
		_ = lc.conn.Close()
		return 0, "", nil, rErr
	}
	c.release(lc)
	return st, msg, data, nil
}

func (c *l4DBClient) ListCollections(ctx context.Context) ([]string, error) {
	st, msg, data, err := c.roundTrip(ctx, protocol.WriteCollectionListCommand)
	if err != nil {
		return nil, err
	}
	if st != protocol.StatusOk {
		return nil, formatWireErr(st, msg, data)
	}
	var wrap struct {
		List []string `bson:"list"`
	}
	if len(data) > 0 {
		_ = bson.Unmarshal(data, &wrap)
	}
	sort.Strings(wrap.List)
	return wrap.List, nil
}

func (c *l4DBClient) CreateCollection(ctx context.Context, col string) error {
	st, msg, data, err := c.roundTrip(ctx, func(w io.Writer) error {
		return protocol.WriteCollectionCreateCommand(w, col)
	})
	if err != nil {
		return err
	}
	if st != protocol.StatusOk {
		return formatWireErr(st, msg, data)
	}
	return nil
}

func (c *l4DBClient) GetSchema(ctx context.Context, col string) (*store.CollectionSchema, error) {
	st, msg, data, err := c.roundTrip(ctx, func(w io.Writer) error {
		return protocol.WriteCollectionSchemaGetCommand(w, col)
	})
	if err != nil {
		return nil, err
	}
	if st == protocol.StatusNotFound {
		return nil, nil
	}
	if st != protocol.StatusOk {
		return nil, formatWireErr(st, msg, data)
	}
	if len(data) == 0 {
		return nil, nil
	}
	var rawMap bson.M
	if bson.Unmarshal(data, &rawMap) == nil && len(rawMap) == 0 {
		return nil, nil
	}
	var sc store.CollectionSchema
	if err := bson.Unmarshal(data, &sc); err != nil {
		return nil, err
	}
	if sc.Mode == "" && len(sc.Properties) == 0 && len(sc.Required) == 0 {
		return nil, nil
	}
	return &sc, nil
}

func (c *l4DBClient) SetSchema(ctx context.Context, col string, schema *store.CollectionSchema) error {
	var raw []byte
	if schema != nil {
		var err error
		raw, err = bson.Marshal(schema)
		if err != nil {
			return err
		}
	}
	st, msg, data, err := c.roundTrip(ctx, func(w io.Writer) error {
		return protocol.WriteCollectionSchemaSetCommand(w, col, raw)
	})
	if err != nil {
		return err
	}
	if st != protocol.StatusOk {
		return formatWireErr(st, msg, data)
	}
	return nil
}

func (c *l4DBClient) ListIndexes(ctx context.Context, col string) ([]store.IndexSpec, error) {
	st, msg, data, err := c.roundTrip(ctx, func(w io.Writer) error {
		return protocol.WriteCollectionIndexListCommand(w, col)
	})
	if err != nil {
		return nil, err
	}
	if st != protocol.StatusOk {
		return nil, formatWireErr(st, msg, data)
	}
	var wrap struct {
		List  []string          `bson:"list"`
		Specs []store.IndexSpec `bson:"specs"`
	}
	if len(data) > 0 {
		_ = bson.Unmarshal(data, &wrap)
	}
	if len(wrap.Specs) > 0 {
		return wrap.Specs, nil
	}
	specs := make([]store.IndexSpec, 0, len(wrap.List))
	for _, name := range wrap.List {
		specs = append(specs, store.IndexSpec{
			Name:   name,
			Type:   store.IndexTypeBTree,
			Fields: []store.IndexFieldSpec{{Field: name, Direction: "ASC"}},
		})
	}
	return specs, nil
}

func (c *l4DBClient) CreateIndexEx(ctx context.Context, col string, spec store.IndexSpec) (store.IndexSpec, error) {
	specBytes, err := bson.Marshal(spec)
	if err != nil {
		return store.IndexSpec{}, err
	}
	st, msg, data, err := c.roundTrip(ctx, func(w io.Writer) error {
		return protocol.WriteIndexCreateExCommand(w, col, specBytes)
	})
	if err != nil {
		return store.IndexSpec{}, err
	}
	if st != protocol.StatusOk {
		return store.IndexSpec{}, formatWireErr(st, msg, data)
	}
	var created store.IndexSpec
	if len(data) > 0 {
		_ = bson.Unmarshal(data, &created)
	}
	return created, nil
}

func (c *l4DBClient) DeleteIndex(ctx context.Context, col, name string) error {
	st, msg, data, err := c.roundTrip(ctx, func(w io.Writer) error {
		return protocol.WriteCollectionIndexDeleteCommand(w, col, name)
	})
	if err != nil {
		return err
	}
	if st != protocol.StatusOk {
		return formatWireErr(st, msg, data)
	}
	return nil
}

func (c *l4DBClient) InsertBatch(ctx context.Context, col string, items map[string][]byte, onDuplicate string) (int, int, int, error) {
	if len(items) == 0 {
		return 0, 0, 0, nil
	}
	keys := make([]string, 0, len(items))
	for k := range items {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	return runInsertBatch(ctx, col, keys, items, onDuplicate, batchTransportOps{
		getMany: func(ctx context.Context, col string, keys []string) ([]bson.M, []string, error) {
			return c.GetMany(ctx, col, keys, "", 0)
		},
		setMany: func(ctx context.Context, col string, subKeys []string, items map[string][]byte) (int, int, int, error) {
			rawArr := make([]bson.Raw, 0, len(subKeys))
			for _, k := range subKeys {
				rawArr = append(rawArr, bson.Raw(items[k]))
			}
			payload, err := bson.Marshal(bson.M{"array": rawArr})
			if err != nil {
				return 0, 0, 0, err
			}
			st, msg, data, err := c.roundTrip(ctx, func(w io.Writer) error {
				return protocol.WriteCollectionItemSetManyCommand(w, col, payload)
			})
			if err != nil {
				return 0, 0, 0, err
			}
			if st != protocol.StatusOk {
				return 0, 0, 0, formatWireErr(st, msg, data)
			}
			ins, dup, inv := parseSetManySummaryEx(msg, len(subKeys))
			return ins, dup, inv, nil
		},
		updateMany: func(ctx context.Context, col string, updateItems []bson.M) (int, int, error) {
			uPayload, err := bson.Marshal(bson.M{"array": updateItems})
			if err != nil {
				return 0, 0, err
			}
			uSt, uMsg, uData, uErr := c.roundTrip(ctx, func(w io.Writer) error {
				return protocol.WriteCollectionItemUpdateManyCommand(w, col, uPayload)
			})
			if uErr != nil {
				return 0, 0, uErr
			}
			if uSt != protocol.StatusOk {
				return 0, 0, formatWireErr(uSt, uMsg, uData)
			}
			upd, failed := parseUpdateManySummary(uMsg)
			return upd, failed, nil
		},
	})
}

type batchTransportOps struct {
	getMany    func(ctx context.Context, col string, keys []string) ([]bson.M, []string, error)
	setMany    func(ctx context.Context, col string, keys []string, items map[string][]byte) (inserted, duplicated, invalid int, err error)
	updateMany func(ctx context.Context, col string, updateItems []bson.M) (updated, failed int, err error)
}

func runInsertBatch(ctx context.Context, col string, keys []string, items map[string][]byte, onDuplicate string, ops batchTransportOps) (int, int, int, error) {
	if onDuplicate != "upsert" {
		inserted, duplicated, invalid, err := ops.setMany(ctx, col, keys, items)
		if err != nil {
			return 0, 0, 0, err
		}
		switch onDuplicate {
		case "skip":
			return inserted, 0, duplicated + invalid, nil
		case "fail":
			if duplicated > 0 {
				return inserted, 0, duplicated + invalid, fmt.Errorf("duplicate key conflict: %d document(s) already exist in %q", duplicated, col)
			}
			return inserted, 0, invalid, nil
		default:
			return inserted, 0, duplicated + invalid, nil
		}
	}

	// Upsert: batch-read existing keys via MGET first so new inserts go only to SetMany
	// and existing documents go only to UpdateMany (avoiding redundant updates, double-counting,
	// and spurious updated_at/CDC mutations on freshly inserted docs).
	_, missingKeys, err := ops.getMany(ctx, col, keys)
	if err != nil {
		return 0, 0, 0, err
	}
	missingSet := make(map[string]struct{}, len(missingKeys))
	for _, k := range missingKeys {
		missingSet[k] = struct{}{}
	}
	newKeys := make([]string, 0, len(missingKeys))
	existingKeys := make([]string, 0, max(0, len(keys)-len(missingKeys)))
	for _, k := range keys {
		if _, isMissing := missingSet[k]; isMissing {
			newKeys = append(newKeys, k)
		} else {
			existingKeys = append(existingKeys, k)
		}
	}

	updateItems, skippedCount, err := buildUpdateManyPayload(existingKeys, items)
	if err != nil {
		return 0, 0, 0, err
	}

	var inserted, invalidCount int
	if len(newKeys) > 0 {
		var raceDup int
		inserted, raceDup, invalidCount, err = ops.setMany(ctx, col, newKeys, items)
		if err != nil {
			return 0, 0, 0, err
		}
		if raceDup > 0 {
			var racedKeys []string
			if raceDup >= len(newKeys) {
				racedKeys = newKeys
			} else {
				afterDocs, _, mErr := ops.getMany(ctx, col, newKeys)
				if mErr != nil {
					return inserted, 0, skippedCount + invalidCount, mErr
				}
				racedKeys = detectRacedKeys(newKeys, items, afterDocs)
			}
			if len(racedKeys) > 0 {
				raceUpdates, raceOnlyID, bErr := buildUpdateManyPayload(racedKeys, items)
				if bErr != nil {
					return inserted, 0, skippedCount + invalidCount, bErr
				}
				updateItems = append(updateItems, raceUpdates...)
				skippedCount += raceOnlyID
			}
			if raceDup > len(racedKeys) {
				skippedCount += raceDup - len(racedKeys)
			}
		}
	}

	var updated, failedCount int
	if len(updateItems) > 0 {
		updated, failedCount, err = ops.updateMany(ctx, col, updateItems)
		if err != nil {
			return inserted, 0, skippedCount + invalidCount, err
		}
	}
	return inserted, updated, skippedCount + invalidCount + failedCount, nil
}

func detectRacedKeys(newKeys []string, items map[string][]byte, storedDocs []bson.M) []string {
	storedByID := make(map[string]bson.M, len(storedDocs))
	for _, d := range storedDocs {
		if id, ok := d["_id"].(string); ok && id != "" {
			storedByID[id] = d
		}
	}
	var raced []string
	for _, k := range newKeys {
		stored, ok := storedByID[k]
		if !ok {
			continue
		}
		var want bson.M
		if err := bson.Unmarshal(items[k], &want); err != nil {
			continue
		}
		differs := false
		for fk, fv := range want {
			if fk == "_id" {
				continue
			}
			sv, exists := stored[fk]
			if !exists || !reflect.DeepEqual(sv, fv) {
				differs = true
				break
			}
		}
		if differs {
			raced = append(raced, k)
		}
	}
	return raced
}

func buildUpdateManyPayload(keys []string, items map[string][]byte) ([]bson.M, int, error) {
	updateItems := make([]bson.M, 0, len(keys))
	onlyIDSkipped := 0
	for _, k := range keys {
		var doc bson.M
		if err := bson.Unmarshal(items[k], &doc); err != nil {
			return nil, 0, err
		}
		delete(doc, "_id")
		if len(doc) == 0 {
			onlyIDSkipped++
			continue
		}
		updateItems = append(updateItems, bson.M{
			"_id":   k,
			"patch": bson.M{"$set": doc},
		})
	}
	return updateItems, onlyIDSkipped, nil
}

func parseSetManySummaryEx(msg string, total int) (inserted int, duplicated int, invalid int) {
	// Server returns: "OK: %d items set. %d duplicates skipped. %d invalid."
	n, _ := fmt.Sscanf(msg, "OK: %d items set. %d duplicates skipped. %d invalid.", &inserted, &duplicated, &invalid)
	if n == 3 {
		return inserted, duplicated, invalid
	}
	if n == 2 {
		return inserted, duplicated, 0
	}
	return total, 0, 0
}

func parseUpdateManySummary(msg string) (updated int, failed int) {
	// Server returns: "OK: %d items updated. %d failed." (possibly followed by commit LSN metadata).
	n, _ := fmt.Sscanf(msg, "OK: %d items updated. %d failed.", &updated, &failed)
	if n == 2 {
		return updated, failed
	}
	if n == 1 {
		return updated, 0
	}
	return 0, 0
}

func (c *l4DBClient) QueryPage(ctx context.Context, col string, query map[string]any) ([]bson.M, string, bson.M, error) {
	qBytes, err := bson.Marshal(query)
	if err != nil {
		return nil, "", nil, err
	}
	st, msg, data, err := c.roundTrip(ctx, func(w io.Writer) error {
		return protocol.WriteCollectionQueryCommand(w, col, qBytes)
	})
	if err != nil {
		return nil, "", nil, err
	}
	if st != protocol.StatusOk {
		return nil, "", nil, formatWireErr(st, msg, data)
	}
	var env struct {
		Results    []bson.M `bson:"results"`
		NextCursor string   `bson:"next_cursor"`
	}
	if len(data) > 0 {
		if err := bson.Unmarshal(data, &env); err != nil {
			return nil, "", nil, err
		}
	}
	if explain, _ := query["explain"].(bool); explain {
		if len(env.Results) == 1 {
			return nil, "", env.Results[0], nil
		}
		return nil, "", bson.M{"plan": env.Results}, nil
	}
	return env.Results, env.NextCursor, nil, nil
}

func (c *l4DBClient) Mutate(ctx context.Context, col, key string, req map[string]any) (map[string]any, error) {
	payload, err := bson.Marshal(req)
	if err != nil {
		return nil, err
	}
	st, msg, data, err := c.roundTrip(ctx, func(w io.Writer) error {
		return protocol.WriteCollectionItemMutateCommand(w, col, key, payload)
	})
	if err != nil {
		return nil, err
	}
	if st != protocol.StatusOk {
		return nil, formatWireErr(st, msg, data)
	}
	out := map[string]any{"ok": true}
	if len(data) > 0 {
		var m bson.M
		if err := bson.Unmarshal(data, &m); err != nil {
			return nil, err
		}
		for k, v := range m {
			out[k] = v
		}
	}
	return out, nil
}

func (c *l4DBClient) GetMany(ctx context.Context, col string, keys []string, _ string, minLSN uint64) ([]bson.M, []string, error) {
	if minLSN > 0 {
		uniqueKeys := make([]string, 0, len(keys))
		seen := make(map[string]struct{}, len(keys))
		for _, k := range keys {
			if _, dup := seen[k]; !dup {
				seen[k] = struct{}{}
				uniqueKeys = append(uniqueKeys, k)
			}
		}
		if len(uniqueKeys) == 0 {
			return []bson.M{}, []string{}, nil
		}
		qDocs, _, _, qErr := c.QueryPage(ctx, col, map[string]any{
			"filter":  map[string]any{"field": "_id", "op": "in", "value": uniqueKeys},
			"limit":   len(uniqueKeys),
			"min_lsn": int64(minLSN),
		})
		if qErr != nil {
			return nil, nil, qErr
		}
		byID := make(map[string]bson.M, len(qDocs))
		for _, d := range qDocs {
			if id, ok := d["_id"].(string); ok && id != "" {
				byID[id] = d
			}
		}
		docs := make([]bson.M, 0, len(byID))
		missing := make([]string, 0)
		for _, k := range uniqueKeys {
			if d, ok := byID[k]; ok {
				docs = append(docs, d)
			} else {
				missing = append(missing, k)
			}
		}
		return docs, missing, nil
	}
	st, msg, data, err := c.roundTrip(ctx, func(w io.Writer) error {
		return protocol.WriteCollectionItemGetManyCommand(w, col, keys)
	})
	if err != nil {
		return nil, nil, err
	}
	if st != protocol.StatusOk {
		return nil, nil, formatWireErr(st, msg, data)
	}
	var env struct {
		Results []struct {
			ID  string `bson:"_id"`
			Doc bson.M `bson:"doc"`
		} `bson:"results"`
		Missing []string `bson:"missing"`
	}
	if len(data) > 0 {
		if err := bson.Unmarshal(data, &env); err != nil {
			return nil, nil, err
		}
	}
	docs := make([]bson.M, 0, len(env.Results))
	for _, r := range env.Results {
		docs = append(docs, r.Doc)
	}
	if env.Missing == nil {
		env.Missing = []string{}
	}
	return docs, env.Missing, nil
}

func (c *l4DBClient) RollupCreate(ctx context.Context, col string, spec store.RollupSpec) (store.RollupSpec, error) {
	specBytes, err := bson.Marshal(spec)
	if err != nil {
		return store.RollupSpec{}, err
	}
	st, msg, data, err := c.roundTrip(ctx, func(w io.Writer) error {
		return protocol.WriteRollupCreateCommand(w, col, specBytes)
	})
	if err != nil {
		return store.RollupSpec{}, err
	}
	if st != protocol.StatusOk {
		return store.RollupSpec{}, formatWireErr(st, msg, data)
	}
	var out store.RollupSpec
	if len(data) > 0 {
		if err := bson.Unmarshal(data, &out); err != nil {
			return store.RollupSpec{}, err
		}
	}
	return out, nil
}

func (c *l4DBClient) RollupList(ctx context.Context, col string) ([]store.RollupSpec, error) {
	st, msg, data, err := c.roundTrip(ctx, func(w io.Writer) error {
		return protocol.WriteRollupListCommand(w, col)
	})
	if err != nil {
		return nil, err
	}
	if st != protocol.StatusOk {
		return nil, formatWireErr(st, msg, data)
	}
	var env struct {
		Rollups []store.RollupSpec `bson:"rollups"`
	}
	if len(data) > 0 {
		if err := bson.Unmarshal(data, &env); err != nil {
			return nil, err
		}
	}
	if env.Rollups == nil {
		env.Rollups = []store.RollupSpec{}
	}
	return env.Rollups, nil
}

func (c *l4DBClient) RollupDelete(ctx context.Context, col, name string) error {
	st, msg, data, err := c.roundTrip(ctx, func(w io.Writer) error {
		return protocol.WriteRollupDeleteCommand(w, col, name)
	})
	if err != nil {
		return err
	}
	if st != protocol.StatusOk {
		return formatWireErr(st, msg, data)
	}
	return nil
}

func (c *l4DBClient) RollupQuery(ctx context.Context, col, name string, query map[string]any) ([]bson.M, error) {
	if query == nil {
		query = map[string]any{}
	}
	qBytes, err := bson.Marshal(query)
	if err != nil {
		return nil, err
	}
	st, msg, data, err := c.roundTrip(ctx, func(w io.Writer) error {
		return protocol.WriteRollupQueryCommand(w, col, name, qBytes)
	})
	if err != nil {
		return nil, err
	}
	if st != protocol.StatusOk {
		return nil, formatWireErr(st, msg, data)
	}
	var env struct {
		Results []bson.M `bson:"results"`
	}
	if len(data) > 0 {
		if err := bson.Unmarshal(data, &env); err != nil {
			return nil, err
		}
	}
	if env.Results == nil {
		env.Results = []bson.M{}
	}
	return env.Results, nil
}

func (c *l4DBClient) Watch(ctx context.Context, opts map[string]any, onEvent func(event map[string]any) error) error {
	lc, err := c.dialOne(ctx)
	if err != nil {
		return err
	}
	defer lc.conn.Close()

	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-ctx.Done():
			_ = lc.conn.Close()
		case <-done:
		}
	}()

	optsBytes, err := bson.Marshal(opts)
	if err != nil {
		return err
	}
	if err := protocol.WriteWatchCommand(lc.conn, optsBytes); err != nil {
		return err
	}
	st, msg, data, err := protocol.ReadResponse(lc.conn)
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return err
	}
	if st != protocol.StatusOk {
		return formatWireErr(st, msg, data)
	}
	for {
		kind, payload, fErr := protocol.ReadWatchSubFrame(lc.conn)
		if fErr != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fErr
		}
		switch kind {
		case protocol.WatchFrameEvent:
			var ev map[string]any
			if err := bson.Unmarshal(payload, &ev); err != nil {
				return err
			}
			if err := onEvent(ev); err != nil {
				return err
			}
		case protocol.WatchFrameHeartbeat:
			continue
		case protocol.WatchFrameEnd:
			var se protocol.StructuredError
			if len(payload) > 0 && bson.Unmarshal(payload, &se) == nil && se.Code != "" {
				return fmt.Errorf("%s: %s", se.Code, se.Message)
			}
			return nil
		}
	}
}

// ============================================================================
// Edge HTTP/2 Gateway Client (/v1/rpc, /v1/query, /v1/watch)
// ============================================================================

type edgeDBClient struct {
	baseURL    string
	authHeader string
	httpCli    *http.Client
	streamCli  *http.Client
}

func newEdgeDBClient(rawEdgeURL, token, user, pass, certPath, sni string, insecure bool) (*edgeDBClient, error) {
	u, err := url.Parse(strings.TrimSpace(rawEdgeURL))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("invalid --edge-url %q (expected https://host:port)", rawEdgeURL)
	}
	if token == "" && u.Query().Get("token") != "" {
		token = u.Query().Get("token")
	}
	if user == "" && u.User != nil {
		user = u.User.Username()
		pass, _ = u.User.Password()
	}
	var authHdr string
	if token != "" {
		authHdr = "Bearer " + token
	} else if user != "" {
		authHdr = "Basic " + base64.StdEncoding.EncodeToString([]byte(user+":"+pass))
	} else {
		return nil, errors.New("edge credentials required: pass --token / LUNADB_AUTH_TOKEN or --user/--password")
	}

	caPool, err := buildCustomCertPool(certPath)
	if err != nil {
		return nil, err
	}
	serverName := firstNonEmpty(sni, u.Hostname())
	tr := &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   15 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		ForceAttemptHTTP2:   true,
		MaxIdleConnsPerHost: 16,
		TLSClientConfig: &tls.Config{
			MinVersion:         tls.VersionTLS12,
			RootCAs:            caPool,
			ServerName:         serverName,
			InsecureSkipVerify: insecure,
		},
	}
	cleanBase := u.Scheme + "://" + u.Host
	return &edgeDBClient{
		baseURL:    cleanBase,
		authHeader: authHdr,
		httpCli:    &http.Client{Transport: tr, Timeout: 60 * time.Second},
		streamCli:  &http.Client{Transport: tr},
	}, nil
}

func (e *edgeDBClient) Close() error {
	e.httpCli.CloseIdleConnections()
	return nil
}

func (e *edgeDBClient) doEdgeRequest(ctx context.Context, method, path, contentType, accept string, rawBody []byte, isRead bool, errPrefix string) ([]byte, error) {
	backoff := 200 * time.Millisecond
	for attempt := 0; attempt < 10; attempt++ {
		var bodyReader io.Reader
		if len(rawBody) > 0 {
			bodyReader = bytes.NewReader(rawBody)
		}
		req, err := http.NewRequestWithContext(ctx, method, e.baseURL+path, bodyReader)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Authorization", e.authHeader)
		if contentType != "" {
			req.Header.Set("Content-Type", contentType)
		}
		if accept != "" {
			req.Header.Set("Accept", accept)
		}

		resp, err := e.httpCli.Do(req)
		if err != nil {
			return nil, err
		}
		respBytes, rErr := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
		_ = resp.Body.Close()
		if rErr != nil {
			return nil, rErr
		}
		if resp.StatusCode == http.StatusServiceUnavailable {
			var errEnv struct {
				Code      string `json:"code"`
				Error     string `json:"error"`
				Retryable bool   `json:"retryable"`
			}
			// Retry ERR_ENDPOINT_WAKING (endpoint was asleep and did not execute the request),
			// and only retry other retryable 503 responses on read operations — never blindly
			// retrying non-idempotent writes on generic 503.
			if json.Unmarshal(respBytes, &errEnv) == nil && (errEnv.Code == protocol.ErrCodeEndpointWaking || (isRead && errEnv.Retryable)) {
				select {
				case <-ctx.Done():
					return nil, ctx.Err()
				case <-time.After(backoff):
					if backoff < 2*time.Second {
						backoff *= 2
					}
					continue
				}
			}
		}
		if resp.StatusCode >= 400 {
			var errEnv struct {
				Code  string `json:"code"`
				Error string `json:"error"`
			}
			if json.Unmarshal(respBytes, &errEnv) == nil && (errEnv.Code != "" || errEnv.Error != "") {
				return nil, fmt.Errorf("%s: %s", errEnv.Code, errEnv.Error)
			}
			return nil, fmt.Errorf("%s HTTP %d: %s", errPrefix, resp.StatusCode, strings.TrimSpace(string(respBytes)))
		}
		return respBytes, nil
	}
	return nil, errors.New("edge endpoint waking retry limit exceeded")
}

func (e *edgeDBClient) doEdgeJSON(ctx context.Context, path string, reqBody any, out any, isRead bool) error {
	raw, err := json.Marshal(reqBody)
	if err != nil {
		return err
	}
	respBytes, err := e.doEdgeRequest(ctx, http.MethodPost, path, "application/json", "application/json", raw, isRead, "edge")
	if err != nil {
		return err
	}
	if out != nil && len(bytes.TrimSpace(respBytes)) > 0 {
		dec := json.NewDecoder(bytes.NewReader(respBytes))
		dec.UseNumber()
		return dec.Decode(out)
	}
	return nil
}

func (e *edgeDBClient) ListCollections(ctx context.Context) ([]string, error) {
	var res struct {
		Collections []string `json:"collections"`
	}
	if err := e.doEdgeJSON(ctx, "/v1/rpc", map[string]any{"op": "collection_list"}, &res, true); err != nil {
		return nil, err
	}
	sort.Strings(res.Collections)
	return res.Collections, nil
}

func (e *edgeDBClient) CreateCollection(ctx context.Context, col string) error {
	return e.doEdgeJSON(ctx, "/v1/rpc", map[string]any{"op": "collection_create", "collection": col}, nil, false)
}

func (e *edgeDBClient) GetSchema(ctx context.Context, col string) (*store.CollectionSchema, error) {
	var res struct {
		Schema json.RawMessage `json:"schema"`
	}
	err := e.doEdgeJSON(ctx, "/v1/rpc", map[string]any{"op": "schema_get", "collection": col}, &res, true)
	if err != nil {
		if strings.Contains(err.Error(), "ERR_NOT_FOUND") {
			return nil, nil
		}
		return nil, err
	}
	if len(res.Schema) == 0 || string(res.Schema) == "null" || string(res.Schema) == "{}" {
		return nil, nil
	}
	var sc store.CollectionSchema
	if err := json.Unmarshal(res.Schema, &sc); err != nil {
		return nil, err
	}
	if sc.Mode == "" && len(sc.Properties) == 0 && len(sc.Required) == 0 {
		return nil, nil
	}
	return &sc, nil
}

func (e *edgeDBClient) SetSchema(ctx context.Context, col string, schema *store.CollectionSchema) error {
	return e.doEdgeJSON(ctx, "/v1/rpc", map[string]any{
		"op":         "schema_set",
		"collection": col,
		"schema":     schema,
	}, nil, false)
}

func (e *edgeDBClient) ListIndexes(ctx context.Context, col string) ([]store.IndexSpec, error) {
	var res struct {
		Indexes    []string          `json:"indexes"`
		IndexSpecs []store.IndexSpec `json:"index_specs"`
	}
	if err := e.doEdgeJSON(ctx, "/v1/rpc", map[string]any{"op": "index_list", "collection": col}, &res, true); err != nil {
		return nil, err
	}
	if len(res.IndexSpecs) > 0 {
		return res.IndexSpecs, nil
	}
	out := make([]store.IndexSpec, 0, len(res.Indexes))
	for _, n := range res.Indexes {
		out = append(out, store.IndexSpec{
			Name:   n,
			Type:   store.IndexTypeBTree,
			Fields: []store.IndexFieldSpec{{Field: n, Direction: "ASC"}},
		})
	}
	return out, nil
}

func (e *edgeDBClient) CreateIndexEx(ctx context.Context, col string, spec store.IndexSpec) (store.IndexSpec, error) {
	var res struct {
		Index store.IndexSpec `json:"index"`
	}
	err := e.doEdgeJSON(ctx, "/v1/rpc", map[string]any{
		"op":         "index_create_ex",
		"collection": col,
		"index_spec": spec,
	}, &res, false)
	return res.Index, err
}

func (e *edgeDBClient) DeleteIndex(ctx context.Context, col, name string) error {
	return e.doEdgeJSON(ctx, "/v1/rpc", map[string]any{
		"op":         "index_delete",
		"collection": col,
		"field":      name,
	}, nil, false)
}

func (e *edgeDBClient) InsertBatch(ctx context.Context, col string, items map[string][]byte, onDuplicate string) (int, int, int, error) {
	if len(items) == 0 {
		return 0, 0, 0, nil
	}
	// Encode RPC payload in application/bson so exact int64 (> 2^53), DateTime, and Binary survive over HTTP/2 Edge!
	keys := make([]string, 0, len(items))
	for k := range items {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	sendBSONRPC := func(payload bson.M) (string, error) {
		bodyBytes, err := bson.Marshal(payload)
		if err != nil {
			return "", err
		}
		rb, err := e.doEdgeRequest(ctx, http.MethodPost, "/v1/rpc", "application/bson", "application/json", bodyBytes, false, "edge")
		if err != nil {
			return "", err
		}
		var out struct {
			Message string `json:"message"`
		}
		_ = json.Unmarshal(rb, &out)
		return out.Message, nil
	}

	return runInsertBatch(ctx, col, keys, items, onDuplicate, batchTransportOps{
		getMany: func(ctx context.Context, col string, keys []string) ([]bson.M, []string, error) {
			return e.GetMany(ctx, col, keys, "", 0)
		},
		setMany: func(ctx context.Context, col string, subKeys []string, items map[string][]byte) (int, int, int, error) {
			docs := make([]bson.M, 0, len(subKeys))
			for _, k := range subKeys {
				var m bson.M
				if err := bson.Unmarshal(items[k], &m); err != nil {
					return 0, 0, 0, err
				}
				docs = append(docs, m)
			}
			msg, err := sendBSONRPC(bson.M{
				"op":         "set_many",
				"collection": col,
				"docs":       docs,
			})
			if err != nil {
				return 0, 0, 0, err
			}
			ins, dup, inv := parseSetManySummaryEx(msg, len(subKeys))
			return ins, dup, inv, nil
		},
		updateMany: func(ctx context.Context, col string, updateItems []bson.M) (int, int, error) {
			uMsg, err := sendBSONRPC(bson.M{
				"op":         "update_many",
				"collection": col,
				"items":      updateItems,
			})
			if err != nil {
				return 0, 0, err
			}
			upd, failed := parseUpdateManySummary(uMsg)
			return upd, failed, nil
		},
	})
}

func (e *edgeDBClient) QueryPage(ctx context.Context, col string, query map[string]any) ([]bson.M, string, bson.M, error) {
	bodyBytes, err := json.Marshal(map[string]any{
		"collection": col,
		"query":      query,
	})
	if err != nil {
		return nil, "", nil, err
	}
	rb, err := e.doEdgeRequest(ctx, http.MethodPost, "/v1/query", "application/json", "application/bson", bodyBytes, true, "edge query")
	if err != nil {
		return nil, "", nil, err
	}
	var wrap struct {
		Results    []bson.M `bson:"results"`
		NextCursor string   `bson:"next_cursor"`
		Explain    bson.M   `bson:"explain"`
	}
	if err := bson.Unmarshal(rb, &wrap); err != nil {
		return nil, "", nil, err
	}
	if explain, _ := query["explain"].(bool); explain {
		if len(wrap.Explain) > 0 {
			return nil, "", wrap.Explain, nil
		}
		if len(wrap.Results) == 1 {
			return nil, "", wrap.Results[0], nil
		}
		return nil, "", bson.M{"plan": wrap.Results}, nil
	}
	return wrap.Results, wrap.NextCursor, nil, nil
}

func (e *edgeDBClient) Mutate(ctx context.Context, col, key string, req map[string]any) (map[string]any, error) {
	rpcBody := map[string]any{
		"op":         "mutate",
		"collection": col,
		"key":        key,
		"update":     req["update"],
		"upsert":     req["upsert"],
	}
	if c, ok := req["condition"]; ok {
		rpcBody["condition"] = c
	}
	if rd, ok := req["return_document"]; ok {
		rpcBody["return_document"] = rd
	}
	bodyBytes, err := json.Marshal(rpcBody)
	if err != nil {
		return nil, err
	}
	rb, err := e.doEdgeRequest(ctx, http.MethodPost, "/v1/rpc", "application/json", "application/json", bodyBytes, false, "edge mutate")
	if err != nil {
		return nil, err
	}
	var out map[string]any
	if err := json.Unmarshal(rb, &out); err != nil {
		return nil, err
	}
	return out, nil
}

func (e *edgeDBClient) GetMany(ctx context.Context, col string, keys []string, readPref string, minLSN uint64) ([]bson.M, []string, error) {
	reqBody := map[string]any{"keys": keys}
	if rp := strings.TrimSpace(readPref); rp != "" {
		reqBody["read_preference"] = rp
	}
	if minLSN > 0 {
		reqBody["min_lsn"] = minLSN
	}
	bodyBytes, err := json.Marshal(reqBody)
	if err != nil {
		return nil, nil, err
	}
	rb, err := e.doEdgeRequest(ctx, http.MethodPost, "/v1/collections/"+url.PathEscape(col)+"/mget", "application/json", "application/bson", bodyBytes, true, "edge mget")
	if err != nil {
		return nil, nil, err
	}
	var env struct {
		Results []struct {
			ID  string `bson:"_id"`
			Doc bson.M `bson:"doc"`
		} `bson:"results"`
		Missing []string `bson:"missing"`
	}
	if err := bson.Unmarshal(rb, &env); err != nil {
		return nil, nil, err
	}
	docs := make([]bson.M, 0, len(env.Results))
	for _, r := range env.Results {
		docs = append(docs, r.Doc)
	}
	if env.Missing == nil {
		env.Missing = []string{}
	}
	return docs, env.Missing, nil
}

func (e *edgeDBClient) RollupCreate(ctx context.Context, col string, spec store.RollupSpec) (store.RollupSpec, error) {
	bodyBytes, err := json.Marshal(spec)
	if err != nil {
		return store.RollupSpec{}, err
	}
	rb, err := e.doEdgeRequest(ctx, http.MethodPost, "/v1/collections/"+url.PathEscape(col)+"/rollups", "application/json", "application/json", bodyBytes, false, "edge rollup create")
	if err != nil {
		return store.RollupSpec{}, err
	}
	var env struct {
		Rollup store.RollupSpec `json:"rollup"`
	}
	if err := json.Unmarshal(rb, &env); err != nil {
		return store.RollupSpec{}, err
	}
	return env.Rollup, nil
}

func (e *edgeDBClient) RollupList(ctx context.Context, col string) ([]store.RollupSpec, error) {
	rb, err := e.doEdgeRequest(ctx, http.MethodGet, "/v1/collections/"+url.PathEscape(col)+"/rollups", "", "application/json", nil, true, "edge rollup list")
	if err != nil {
		return nil, err
	}
	var env struct {
		Rollups []store.RollupSpec `json:"rollups"`
	}
	if err := json.Unmarshal(rb, &env); err != nil {
		return nil, err
	}
	if env.Rollups == nil {
		env.Rollups = []store.RollupSpec{}
	}
	return env.Rollups, nil
}

func (e *edgeDBClient) RollupDelete(ctx context.Context, col, name string) error {
	_, err := e.doEdgeRequest(ctx, http.MethodDelete, "/v1/collections/"+url.PathEscape(col)+"/rollups/"+url.PathEscape(name), "", "application/json", nil, false, "edge rollup delete")
	return err
}

func (e *edgeDBClient) RollupQuery(ctx context.Context, col, name string, query map[string]any) ([]bson.M, error) {
	if query == nil {
		query = map[string]any{}
	}
	bodyBytes, err := json.Marshal(query)
	if err != nil {
		return nil, err
	}
	rb, err := e.doEdgeRequest(ctx, http.MethodPost, "/v1/collections/"+url.PathEscape(col)+"/rollups/"+url.PathEscape(name)+"/query", "application/json", "application/json", bodyBytes, true, "edge rollup query")
	if err != nil {
		return nil, err
	}
	var env struct {
		Results []bson.M `json:"results"`
	}
	if err := json.Unmarshal(rb, &env); err != nil {
		return nil, err
	}
	if env.Results == nil {
		env.Results = []bson.M{}
	}
	return env.Results, nil
}

func (e *edgeDBClient) Watch(ctx context.Context, opts map[string]any, onEvent func(event map[string]any) error) error {
	bodyBytes, err := json.Marshal(opts)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.baseURL+"/v1/watch", bytes.NewReader(bodyBytes))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", e.authHeader)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/x-ndjson")

	resp, err := e.streamCli.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		rb, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
		return fmt.Errorf("edge watch HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(rb)))
	}

	br := bufio.NewReaderSize(resp.Body, 64<<10)
	for {
		line, err := br.ReadBytes('\n')
		if len(bytes.TrimSpace(line)) > 0 {
			var frame map[string]any
			if jErr := json.Unmarshal(line, &frame); jErr == nil {
				switch frame["type"] {
				case "ready", "heartbeat":
					continue
				case "end":
					if code, _ := frame["code"].(string); code != "" {
						return fmt.Errorf("%s: %v", code, frame["error"])
					}
					if errMsg, _ := frame["error"].(string); errMsg != "" {
						return fmt.Errorf("%s", errMsg)
					}
					return nil
				case "error":
					return fmt.Errorf("%v: %v", frame["code"], frame["error"])
				default:
					if ev, ok := frame["event"].(map[string]any); ok {
						if err := onEvent(ev); err != nil {
							return err
						}
					} else {
						if err := onEvent(frame); err != nil {
							return err
						}
					}
				}
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) || ctx.Err() != nil {
				return nil
			}
			return err
		}
	}
}
