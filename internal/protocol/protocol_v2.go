package protocol

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"

	"go.mongodb.org/mongo-driver/bson"
)

// Protocol v2 additive command opcodes (28..37). Legacy v1 clients (1..27) remain 100% compatible.
const (
	CmdHello               CommandType = 28 // HELLO client_hello_bson (pre-auth allowed)
	CmdIndexCreateEx       CommandType = 29 // INDEX_CREATE_EX collectionName, indexSpecBSON
	CmdCollectionSchemaSet CommandType = 30 // SCHEMA_SET collectionName, schemaBSON (empty clears)
	CmdCollectionSchemaGet CommandType = 31 // SCHEMA_GET collectionName
	CmdBeginEx             CommandType = 32 // BEGIN_EX txOptionsBSON
	CmdAuthToken           CommandType = 33 // AUTH_TOKEN signedToken (pre-auth allowed)
	CmdTokenIssue          CommandType = 34 // TOKEN_ISSUE ttlSeconds(uint32 LE)
	CmdAnalyze             CommandType = 35 // ANALYZE collectionName
	CmdCompact             CommandType = 36 // COMPACT collectionName (empty = full DB)
	CmdReplStream           CommandType = 37 // REPL_STREAM fromLSN(uint64 LE), replicaID(str)
	CmdCollectionItemMutate  CommandType = 38 // ITEM_MUTATE collectionName, key, mutateReqBSON
	CmdWatch                 CommandType = 39 // WATCH watchOptsBSON (upgrades socket to server->client CDC sub-frames)
	CmdCollectionItemGetMany CommandType = 40 // MGET collectionName, keyCount(u32 LE), keys...
	CmdRollupCreate          CommandType = 41 // ROLLUP_CREATE collectionName, rollupSpecBSON
	CmdRollupList            CommandType = 42 // ROLLUP_LIST collectionName
	CmdRollupDelete          CommandType = 43 // ROLLUP_DELETE collectionName, rollupName
	CmdRollupQuery           CommandType = 44 // ROLLUP_QUERY collectionName, rollupName, queryBSON
)

const (
	MaxHelloPayloadLen        uint32 = 64 * 1024        // 64 KiB cap for pre-auth CmdHello
	MaxTokenFieldLen          uint32 = 4096             // 4 KiB cap for pre-auth CmdAuthToken
	MaxWatchOptionsPayloadLen uint32 = 64 * 1024        // 64 KiB cap for CmdWatch options BSON
	MaxWatchSubFrameLen       uint32 = 64 * 1024 * 1024 // 64 MiB cap for a single Watch sub-frame
	MaxMGetKeys               uint32 = 10000            // Maximum keys per native MGET batch
)

// Server->client sub-frame tags emitted after CmdWatch initial StatusOk handshake.
const (
	WatchFrameEvent     byte = 1
	WatchFrameHeartbeat byte = 2
	WatchFrameEnd       byte = 3
)

// Structured error codes negotiated via CmdHello ("structured_errors").
const (
	ErrCodeBadCommand         = "ERR_BAD_COMMAND"
	ErrCodeMVCCConflict       = "ERR_MVCC_CONFLICT"
	ErrCodeUniqueViolation   = "ERR_UNIQUE_VIOLATION"
	ErrCodeSchemaViolation   = "ERR_SCHEMA_VIOLATION"
	ErrCodeTimeout           = "ERR_TIMEOUT"
	ErrCodeResourceExhausted = "ERR_RESOURCE_EXHAUSTED"
	ErrCodeReadOnlyReplica   = "ERR_READ_ONLY_REPLICA"
	ErrCodeDiskFull          = "ERR_DISK_FULL"
	ErrCodeKeyExists         = "ERR_KEY_EXISTS"
	ErrCodeReadOnlyTx        = "ERR_READ_ONLY_TX"
	ErrCodeAuthInvalid       = "ERR_AUTH_INVALID"

	// Protocol v2.1 Open Core control & HA fencing codes
	ErrCodeQuotaExceeded   = "ERR_QUOTA_EXCEEDED"
	ErrCodeRateLimited     = "ERR_RATE_LIMITED"
	ErrCodeTenantSuspended = "ERR_TENANT_SUSPENDED"
	ErrCodeEndpointWaking  = "ERR_ENDPOINT_WAKING"
	ErrCodeFencedPrimary          = "ERR_FENCED_PRIMARY"
	ErrCodeSyncQuorumUnavailable  = "ERR_SYNC_QUORUM_UNAVAILABLE"

	// Protocol v2.2 / v3.0 Atomic Update Operator, Change Stream & Causal Read codes
	ErrCodeInvalidUpdateOp    = "ERR_INVALID_UPDATE_OP"
	ErrCodeInvalidUpdatePath  = "ERR_INVALID_UPDATE_PATH"
	ErrCodeTypeMismatch       = "ERR_TYPE_MISMATCH"
	ErrCodeNumericOverflow    = "ERR_NUMERIC_OVERFLOW"
	ErrCodeImmutableField     = "ERR_IMMUTABLE_FIELD"
	ErrCodeResumeTokenExpired = "ERR_RESUME_TOKEN_EXPIRED"
	ErrCodeReplicaLagExceeded = "ERR_REPLICA_LAG_EXCEEDED"
)

// Protocol capabilities advertised by LunaDB v3.
var ServerCapabilitiesV3 = []string{
	"structured_errors",
	"index_v2",
	"schema",
	"tx_options",
	"auth_token",
	"cursor",
	"analyze",
	"compact",
	"quota_errors",
	"timelines",
	"atomic_ops",
	"change_streams",
	"hybrid_search",
	"causal_reads",
	"mget",
	"rollups",
}

// ClientHello is the BSON payload sent by v2 clients in CmdHello.
type ClientHello struct {
	ProtocolVersion int      `bson:"protocol_version" json:"protocol_version"`
	ClientName      string   `bson:"client_name,omitempty" json:"client_name,omitempty"`
	ClientVersion   string   `bson:"client_version,omitempty" json:"client_version,omitempty"`
	Database        string   `bson:"database,omitempty" json:"database,omitempty"`
	Capabilities    []string `bson:"capabilities,omitempty" json:"capabilities,omitempty"`
}

// ServerHello is the BSON payload returned by LunaDB in response to CmdHello.
type ServerHello struct {
	ProtocolVersion int      `bson:"protocol_version" json:"protocol_version"`
	ServerVersion   string   `bson:"server_version" json:"server_version"`
	Role            string   `bson:"role" json:"role"`
	ClusterID       string   `bson:"cluster_id" json:"cluster_id"`
	Term            uint64   `bson:"term,omitempty" json:"term,omitempty"`
	Capabilities    []string `bson:"capabilities" json:"capabilities"`
}

// StructuredError is serialized into Response.Data on non-OK responses when "structured_errors" is negotiated.
type StructuredError struct {
	Code      string         `bson:"code" json:"code"`
	Message   string         `bson:"message" json:"message"`
	Retryable bool           `bson:"retryable" json:"retryable"`
	Details   map[string]any `bson:"details,omitempty" json:"details,omitempty"`
}

// EncodeStructuredError marshals a StructuredError into BSON.
func EncodeStructuredError(se StructuredError) []byte {
	b, err := bson.Marshal(se)
	if err != nil {
		return nil
	}
	return b
}

// --- CmdHello (28) ---

func WriteHelloCommand(w io.Writer, helloBSON []byte) error {
	if _, err := checkUint32Limit(len(helloBSON), MaxHelloPayloadLen, "hello payload"); err != nil {
		return err
	}
	var buf bytes.Buffer
	buf.WriteByte(byte(CmdHello))
	if err := writeBytesToBuf(&buf, helloBSON); err != nil {
		return err
	}
	return flushCommandBuf(w, &buf)
}

func ReadHelloCommand(r io.Reader) ([]byte, error) {
	var payloadLen uint32
	if err := binary.Read(r, ByteOrder, &payloadLen); err != nil {
		return nil, fmt.Errorf("failed to read hello payload length: %w", err)
	}
	if payloadLen > MaxHelloPayloadLen {
		return nil, fmt.Errorf("hello payload length (%d) exceeds pre-auth limit (%d)", payloadLen, MaxHelloPayloadLen)
	}
	return readBoundedSlice(r, payloadLen)
}

// --- CmdIndexCreateEx (29) ---

func WriteIndexCreateExCommand(w io.Writer, collectionName string, specBSON []byte) error {
	var buf bytes.Buffer
	buf.WriteByte(byte(CmdIndexCreateEx))
	if err := writeStringToBuf(&buf, collectionName); err != nil {
		return err
	}
	if err := writeBytesToBuf(&buf, specBSON); err != nil {
		return err
	}
	return flushCommandBuf(w, &buf)
}

func ReadIndexCreateExCommand(r io.Reader) (string, []byte, error) {
	col, err := ReadString(r)
	if err != nil {
		return "", nil, err
	}
	specBytes, err := ReadBytes(r)
	if err != nil {
		return "", nil, err
	}
	return col, specBytes, nil
}

// --- CmdCollectionSchemaSet (30) ---

func WriteCollectionSchemaSetCommand(w io.Writer, collectionName string, schemaBSON []byte) error {
	var buf bytes.Buffer
	buf.WriteByte(byte(CmdCollectionSchemaSet))
	if err := writeStringToBuf(&buf, collectionName); err != nil {
		return err
	}
	if err := writeBytesToBuf(&buf, schemaBSON); err != nil {
		return err
	}
	return flushCommandBuf(w, &buf)
}

func ReadCollectionSchemaSetCommand(r io.Reader) (string, []byte, error) {
	col, err := ReadString(r)
	if err != nil {
		return "", nil, err
	}
	schemaBytes, err := ReadBytes(r)
	if err != nil {
		return "", nil, err
	}
	return col, schemaBytes, nil
}

// --- CmdCollectionSchemaGet (31) ---

func WriteCollectionSchemaGetCommand(w io.Writer, collectionName string) error {
	var buf bytes.Buffer
	buf.WriteByte(byte(CmdCollectionSchemaGet))
	if err := writeStringToBuf(&buf, collectionName); err != nil {
		return err
	}
	return flushCommandBuf(w, &buf)
}

func ReadCollectionSchemaGetCommand(r io.Reader) (string, error) {
	return ReadString(r)
}

// --- CmdBeginEx (32) ---

func WriteBeginExCommand(w io.Writer, optsBSON []byte) error {
	var buf bytes.Buffer
	buf.WriteByte(byte(CmdBeginEx))
	if err := writeBytesToBuf(&buf, optsBSON); err != nil {
		return err
	}
	return flushCommandBuf(w, &buf)
}

func ReadBeginExCommand(r io.Reader) ([]byte, error) {
	return ReadBytes(r)
}

// --- CmdAuthToken (33) ---

func WriteAuthTokenCommand(w io.Writer, token string) error {
	if _, err := checkUint32Limit(len(token), MaxTokenFieldLen, "auth token"); err != nil {
		return err
	}
	var buf bytes.Buffer
	buf.WriteByte(byte(CmdAuthToken))
	if err := writeStringToBuf(&buf, token); err != nil {
		return err
	}
	return flushCommandBuf(w, &buf)
}

func ReadAuthTokenCommand(r io.Reader) (string, error) {
	return ReadStringWithMax(r, MaxTokenFieldLen)
}

// --- CmdTokenIssue (34) ---

func WriteTokenIssueCommand(w io.Writer, ttlSeconds uint32) error {
	var buf [5]byte
	buf[0] = byte(CmdTokenIssue)
	ByteOrder.PutUint32(buf[1:5], ttlSeconds)
	_, err := w.Write(buf[:])
	return err
}

func ReadTokenIssueCommand(r io.Reader) (uint32, error) {
	var ttl uint32
	if err := binary.Read(r, ByteOrder, &ttl); err != nil {
		return 0, fmt.Errorf("failed to read token TTL: %w", err)
	}
	return ttl, nil
}

// --- CmdAnalyze (35) ---

func WriteAnalyzeCommand(w io.Writer, collectionName string) error {
	var buf bytes.Buffer
	buf.WriteByte(byte(CmdAnalyze))
	if err := writeStringToBuf(&buf, collectionName); err != nil {
		return err
	}
	return flushCommandBuf(w, &buf)
}

func ReadAnalyzeCommand(r io.Reader) (string, error) {
	return ReadString(r)
}

// --- CmdCompact (36) ---

func WriteCompactCommand(w io.Writer, collectionName string) error {
	var buf bytes.Buffer
	buf.WriteByte(byte(CmdCompact))
	if err := writeStringToBuf(&buf, collectionName); err != nil {
		return err
	}
	return flushCommandBuf(w, &buf)
}

func ReadCompactCommand(r io.Reader) (string, error) {
	return ReadString(r)
}

// --- CmdReplStream (37) ---

// Replication wire frame message types sent from Primary -> Replica.
const (
	ReplFrameSnapshot    byte   = 1 // [1][baseLSN 8B LE][archiveLen 8B LE][.tar.zst stream...]
	ReplFrameRecord      byte   = 2 // [2][lsn 8B LE][recLen 4B LE][ReplRecord bytes...]
	ReplFrameHeartbeat   byte   = 3 // [3][primaryLSN 8B LE]
	ReplAckApplied       byte   = 1 // Replica -> Primary: [1][appliedLSN 8B LE]
	ReplForceSnapshotLSN uint64 = ^uint64(0) // Sentinel fromLSN requesting unconditional snapshot resync (e.g. Term divergence)
)

func WriteReplStreamCommand(w io.Writer, fromLSN uint64, replicaID string) error {
	var buf bytes.Buffer
	buf.WriteByte(byte(CmdReplStream))
	var lsnBuf [8]byte
	ByteOrder.PutUint64(lsnBuf[:], fromLSN)
	buf.Write(lsnBuf[:])
	if err := writeStringToBuf(&buf, replicaID); err != nil {
		return err
	}
	return flushCommandBuf(w, &buf)
}

func ReadReplStreamCommand(r io.Reader) (uint64, string, error) {
	var fromLSN uint64
	if err := binary.Read(r, ByteOrder, &fromLSN); err != nil {
		return 0, "", fmt.Errorf("failed to read repl fromLSN: %w", err)
	}
	replicaID, err := ReadStringWithMax(r, MaxAuthFieldLen)
	if err != nil {
		return 0, "", err
	}
	return fromLSN, replicaID, nil
}

// --- CmdCollectionItemMutate (38) ---

func WriteCollectionItemMutateCommand(w io.Writer, collectionName, key string, reqBSON []byte) error {
	var buf bytes.Buffer
	buf.WriteByte(byte(CmdCollectionItemMutate))
	if err := writeStringToBuf(&buf, collectionName); err != nil {
		return err
	}
	if err := writeStringToBuf(&buf, key); err != nil {
		return err
	}
	if err := writeBytesToBuf(&buf, reqBSON); err != nil {
		return err
	}
	return flushCommandBuf(w, &buf)
}

func ReadCollectionItemMutateCommand(r io.Reader) (string, string, []byte, error) {
	col, err := ReadString(r)
	if err != nil {
		return "", "", nil, err
	}
	key, err := ReadString(r)
	if err != nil {
		return "", "", nil, err
	}
	reqBytes, err := ReadBytes(r)
	if err != nil {
		return "", "", nil, err
	}
	return col, key, reqBytes, nil
}

// --- CmdWatch (39) & Watch Sub-Frames ---

func WriteWatchCommand(w io.Writer, optsBSON []byte) error {
	if uint32(len(optsBSON)) > MaxWatchOptionsPayloadLen {
		return fmt.Errorf("WATCH options payload exceeds %d bytes", MaxWatchOptionsPayloadLen)
	}
	var buf bytes.Buffer
	buf.WriteByte(byte(CmdWatch))
	if err := writeBytesToBuf(&buf, optsBSON); err != nil {
		return err
	}
	return flushCommandBuf(w, &buf)
}

func ReadWatchCommand(r io.Reader) ([]byte, error) {
	var payloadLen uint32
	if err := binary.Read(r, ByteOrder, &payloadLen); err != nil {
		return nil, fmt.Errorf("failed to read WATCH payload length: %w", err)
	}
	if payloadLen > MaxWatchOptionsPayloadLen {
		return nil, fmt.Errorf("WATCH payload length (%d) exceeds limit (%d)", payloadLen, MaxWatchOptionsPayloadLen)
	}
	return readBoundedSlice(r, payloadLen)
}

// WriteWatchSubFrame writes [frameKind:1B][payloadLen:u32 LE][payload] onto an active WATCH stream.
func WriteWatchSubFrame(w io.Writer, frameKind byte, payload []byte) error {
	if uint32(len(payload)) > MaxWatchSubFrameLen {
		return fmt.Errorf("watch sub-frame payload (%d bytes) exceeds maximum %d", len(payload), MaxWatchSubFrameLen)
	}
	var hdr [5]byte
	hdr[0] = frameKind
	ByteOrder.PutUint32(hdr[1:5], uint32(len(payload)))
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	if len(payload) > 0 {
		if _, err := w.Write(payload); err != nil {
			return err
		}
	}
	return nil
}

// ReadWatchSubFrame reads [frameKind:1B][payloadLen:u32 LE][payload] from an active WATCH stream.
func ReadWatchSubFrame(r io.Reader) (byte, []byte, error) {
	var hdr [5]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return 0, nil, err
	}
	kind := hdr[0]
	n := ByteOrder.Uint32(hdr[1:5])
	if n > MaxWatchSubFrameLen {
		return 0, nil, fmt.Errorf("watch sub-frame length %d exceeds maximum %d", n, MaxWatchSubFrameLen)
	}
	if n == 0 {
		return kind, nil, nil
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(r, buf); err != nil {
		return 0, nil, err
	}
	return kind, buf, nil
}

// DiscardCommandPayload consumes and validates the exact wire payload for any command opcode (1..38)
// without executing it, preserving TCP frame synchronization when rejecting a request (e.g., ERR_RATE_LIMITED).
func DiscardCommandPayload(r io.Reader, cmdType CommandType) error {
	switch cmdType {
	case CmdHello:
		_, err := ReadHelloCommand(r)
		return err
	case CmdIndexCreateEx:
		_, _, err := ReadIndexCreateExCommand(r)
		return err
	case CmdCollectionSchemaSet:
		_, _, err := ReadCollectionSchemaSetCommand(r)
		return err
	case CmdCollectionSchemaGet:
		_, err := ReadCollectionSchemaGetCommand(r)
		return err
	case CmdBeginEx:
		_, err := ReadBeginExCommand(r)
		return err
	case CmdAuthToken:
		_, err := ReadAuthTokenCommand(r)
		return err
	case CmdTokenIssue:
		_, err := ReadTokenIssueCommand(r)
		return err
	case CmdAnalyze:
		_, err := ReadAnalyzeCommand(r)
		return err
	case CmdCompact:
		_, err := ReadCompactCommand(r)
		return err
	case CmdReplStream:
		_, _, err := ReadReplStreamCommand(r)
		return err
	case CmdCollectionItemMutate:
		_, _, _, err := ReadCollectionItemMutateCommand(r)
		return err
	case CmdWatch:
		_, err := ReadWatchCommand(r)
		return err
	case CmdCollectionItemGetMany:
		_, _, err := ReadCollectionItemGetManyCommand(r)
		return err
	case CmdRollupCreate:
		_, _, err := ReadRollupCreateCommand(r)
		return err
	case CmdRollupList:
		_, err := ReadRollupListCommand(r)
		return err
	case CmdRollupDelete:
		_, _, err := ReadRollupDeleteCommand(r)
		return err
	case CmdRollupQuery:
		_, _, _, err := ReadRollupQueryCommand(r)
		return err
	default:
		_, err := ReadCommandPayload(r, cmdType)
		return err
	}
}

// --- CmdCollectionItemGetMany (40) ---

func WriteCollectionItemGetManyCommand(w io.Writer, collectionName string, keys []string) error {
	count, err := checkUint32Limit(len(keys), MaxMGetKeys, "mget keys count")
	if err != nil {
		return err
	}
	colLen, err := checkUint32Limit(len(collectionName), MaxStringLen, "collection name")
	if err != nil {
		return err
	}
	total := 1 + 4 + len(collectionName) + 4
	for _, k := range keys {
		kl, kErr := checkUint32Limit(len(k), MaxStringLen, "mget key")
		if kErr != nil {
			return kErr
		}
		total += 4 + int(kl)
		if total > MaxTotalPayloadLen {
			return fmt.Errorf("mget frame size exceeds maximum allowed limit (%d bytes)", MaxTotalPayloadLen)
		}
	}
	bp := acquireWireBuf(total)
	defer releaseWireBuf(bp)
	b := *bp
	var lenBuf [4]byte
	b = append(b, byte(CmdCollectionItemGetMany))
	ByteOrder.PutUint32(lenBuf[:], colLen)
	b = append(b, lenBuf[:]...)
	b = append(b, collectionName...)
	ByteOrder.PutUint32(lenBuf[:], count)
	b = append(b, lenBuf[:]...)
	for _, k := range keys {
		ByteOrder.PutUint32(lenBuf[:], uint32(len(k)))
		b = append(b, lenBuf[:]...)
		b = append(b, k...)
	}
	*bp = b
	_, err = w.Write(b)
	return err
}

func ReadCollectionItemGetManyCommand(r io.Reader) (string, []string, error) {
	col, err := ReadString(r)
	if err != nil {
		return "", nil, fmt.Errorf("failed to read collection name (mget): %w", err)
	}
	var count uint32
	if err := binary.Read(r, ByteOrder, &count); err != nil {
		return "", nil, fmt.Errorf("failed to read mget key count: %w", err)
	}
	if count > MaxMGetKeys {
		return "", nil, fmt.Errorf("mget key count (%d) exceeds maximum allowed limit (%d)", count, MaxMGetKeys)
	}
	if count == 0 {
		return col, []string{}, nil
	}
	initCap := int(count)
	if initCap > 1024 {
		initCap = 1024
	}
	keys := make([]string, 0, initCap)
	totalBytes := 1 + 4 + len(col) + 4
	for i := uint32(0); i < count; i++ {
		k, kErr := ReadString(r)
		if kErr != nil {
			return "", nil, fmt.Errorf("failed to read mget key[%d]: %w", i, kErr)
		}
		totalBytes += 4 + len(k)
		if totalBytes > MaxTotalPayloadLen {
			return "", nil, fmt.Errorf("mget total payload exceeds maximum allowed limit (%d bytes)", MaxTotalPayloadLen)
		}
		keys = append(keys, k)
	}
	return col, keys, nil
}

// --- CmdRollupCreate (41) ---

func WriteRollupCreateCommand(w io.Writer, collectionName string, specBSON []byte) error {
	var buf bytes.Buffer
	buf.WriteByte(byte(CmdRollupCreate))
	if err := writeStringToBuf(&buf, collectionName); err != nil {
		return err
	}
	if err := writeBytesToBuf(&buf, specBSON); err != nil {
		return err
	}
	return flushCommandBuf(w, &buf)
}

func ReadRollupCreateCommand(r io.Reader) (string, []byte, error) {
	col, err := ReadString(r)
	if err != nil {
		return "", nil, err
	}
	specBytes, err := ReadBytes(r)
	if err != nil {
		return "", nil, err
	}
	return col, specBytes, nil
}

// --- CmdRollupList (42) ---

func WriteRollupListCommand(w io.Writer, collectionName string) error {
	var buf bytes.Buffer
	buf.WriteByte(byte(CmdRollupList))
	if err := writeStringToBuf(&buf, collectionName); err != nil {
		return err
	}
	return flushCommandBuf(w, &buf)
}

func ReadRollupListCommand(r io.Reader) (string, error) {
	return ReadString(r)
}

// --- CmdRollupDelete (43) ---

func WriteRollupDeleteCommand(w io.Writer, collectionName, rollupName string) error {
	var buf bytes.Buffer
	buf.WriteByte(byte(CmdRollupDelete))
	if err := writeStringToBuf(&buf, collectionName); err != nil {
		return err
	}
	if err := writeStringToBuf(&buf, rollupName); err != nil {
		return err
	}
	return flushCommandBuf(w, &buf)
}

func ReadRollupDeleteCommand(r io.Reader) (string, string, error) {
	col, err := ReadString(r)
	if err != nil {
		return "", "", err
	}
	name, err := ReadString(r)
	if err != nil {
		return "", "", err
	}
	return col, name, nil
}

// --- CmdRollupQuery (44) ---

func WriteRollupQueryCommand(w io.Writer, collectionName, rollupName string, queryBSON []byte) error {
	var buf bytes.Buffer
	buf.WriteByte(byte(CmdRollupQuery))
	if err := writeStringToBuf(&buf, collectionName); err != nil {
		return err
	}
	if err := writeStringToBuf(&buf, rollupName); err != nil {
		return err
	}
	if err := writeBytesToBuf(&buf, queryBSON); err != nil {
		return err
	}
	return flushCommandBuf(w, &buf)
}

func ReadRollupQueryCommand(r io.Reader) (string, string, []byte, error) {
	col, err := ReadString(r)
	if err != nil {
		return "", "", nil, err
	}
	name, err := ReadString(r)
	if err != nil {
		return "", "", nil, err
	}
	qBytes, err := ReadBytes(r)
	if err != nil {
		return "", "", nil, err
	}
	return col, name, qBytes, nil
}

// ReadResponse decodes a server response frame [status 1B][msgLen 4B LE][msg][dataLen 4B LE][data].
func ReadResponse(r io.Reader) (ResponseStatus, string, []byte, error) {
	var stBuf [1]byte
	if _, err := io.ReadFull(r, stBuf[:]); err != nil {
		return 0, "", nil, fmt.Errorf("failed to read response status: %w", err)
	}
	msg, err := ReadString(r)
	if err != nil {
		return 0, "", nil, fmt.Errorf("failed to read response message: %w", err)
	}
	data, err := ReadBytes(r)
	if err != nil {
		return 0, "", nil, fmt.Errorf("failed to read response data: %w", err)
	}
	return ResponseStatus(stBuf[0]), msg, data, nil
}
