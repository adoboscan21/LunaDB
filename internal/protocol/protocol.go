package protocol

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"math"
)

// CommandType defines the type of operation requested by the client.
type CommandType byte

const (
	// Collection Management Commands
	CmdCollectionCreate      CommandType = iota + 1 // CREATE_COLLECTION collectionName
	CmdCollectionDelete                             // DELETE_COLLECTION collectionName
	CmdCollectionList                               // LIST_COLLECTIONS
	CmdCollectionIndexCreate                        // CREATE_COLLECTION_INDEX collectionName, fieldName
	CmdCollectionIndexDelete                        // DELETE_COLLECTION_INDEX collectionName, fieldName
	CmdCollectionIndexList                          // LIST_COLLECTION_INDEXES collectionName

	// Collection Item Commands
	CmdCollectionItemSet        // SET_COLLECTION_ITEM collectionName, key, value
	CmdCollectionItemSetMany    // SET_COLLECTION_ITEMS_MANY collectionName, json_array
	CmdCollectionItemGet        // GET_COLLECTION_ITEM collectionName, key
	CmdCollectionItemDelete     // DELETE_COLLECTION_ITEM collectionName, key
	CmdCollectionItemList       // LIST_COLLECTION_ITEMS collectionName
	CmdCollectionQuery          // QUERY_COLLECTION collectionName, query_json
	CmdCollectionItemDeleteMany // DELETE_COLLECTION_ITEMS_MANY collectionName, keys_array
	CmdCollectionItemUpdate     // UPDATE_COLLECTION_ITEM collectionName, key, patch_value
	CmdCollectionItemUpdateMany // UPDATE_COLLECTION_ITEMS_MANY collectionName, json_array
	CmdCollectionUpdateWhere    // UPDATE_WHERE collectionName, query_json, patch_json
	CmdCollectionDeleteWhere    // DELETE_WHERE collectionName, query_json

	// Authentication Commands
	CmdAuthenticate       // AUTH username, password
	CmdChangeUserPassword // CHANGE_USER_PASSWORD target_username, new_password

	// User Management Commands
	CmdUserCreate // USER_CREATE username, password, permissions_json
	CmdUserUpdate // USER_UPDATE username, permissions_json
	CmdUserDelete // USER_DELETE username

	// Admin Commands
	CmdBackup  // BACKUP
	CmdRestore // RESTORE backup_name

	// Transaction Commands
	CmdBegin
	CmdCommit
	CmdRollback
)

// IsValidCommandType verifies whether the command byte corresponds to a defined v1 or v2 protocol opcode.
func IsValidCommandType(cmd CommandType) bool {
	return cmd >= CmdCollectionCreate && cmd <= CmdCollectionItemMutate
}

// ResponseStatus defines the status of a server response.
type ResponseStatus byte

const (
	StatusOk           ResponseStatus = iota + 1
	StatusNotFound                    // Not found status.
	StatusError                       // Generic error status.
	StatusBadCommand                  // Bad command format.
	StatusUnauthorized                // Unauthorized access.
	StatusBadRequest                  // Bad request (e.g., empty key/name).
)

var ByteOrder = binary.LittleEndian

const (
	MaxAuthFieldLen    uint32 = 1024              // 1 KB máximo para usuario/contraseña en AUTH pre-autenticación
	MaxStringLen       uint32 = 32 * 1024 * 1024  // 32 MB
	MaxBytesLen        uint32 = 64 * 1024 * 1024  // 64 MB
	MaxDeleteKeysCount uint32 = 100000            // Máximo de llaves por lote DELETE_MANY
	MaxTotalPayloadLen int    = 160 * 1024 * 1024 // Cota total de seguridad por frame
	preallocChunkCap   uint32 = 4096              // Evitar asignaciones masivas antes de recibir bytes reales
)

func checkUint32Limit(length int, maxAllowed uint32, label string) (uint32, error) {
	if length < 0 || uint64(length) > uint64(math.MaxUint32) || uint64(length) > uint64(maxAllowed) {
		return 0, fmt.Errorf("%s length (%d bytes) exceeds maximum allowed limit (%d bytes)", label, length, maxAllowed)
	}
	return uint32(length), nil
}

func readBoundedSlice(r io.Reader, length uint32) ([]byte, error) {
	if length == 0 {
		return []byte{}, nil
	}
	if length <= preallocChunkCap {
		buf := make([]byte, length)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		return buf, nil
	}

	// Para payloads grandes no asignamos decenas de MB de golpe confiando en la cabecera:
	// crecemos conforme llegan bytes reales de la red hasta exactamente `length`.
	limited := io.LimitReader(r, int64(length))
	data, err := io.ReadAll(limited)
	if err != nil {
		return nil, err
	}
	if uint32(len(data)) < length {
		return nil, io.ErrUnexpectedEOF
	}
	return data, nil
}

func writeStringToBuf(buf *bytes.Buffer, s string) error {
	uLen, err := checkUint32Limit(len(s), MaxStringLen, "string")
	if err != nil {
		return err
	}
	var lenBytes [4]byte
	ByteOrder.PutUint32(lenBytes[:], uLen)
	_, _ = buf.Write(lenBytes[:])
	_, _ = buf.WriteString(s)
	return nil
}

func writeBytesToBuf(buf *bytes.Buffer, b []byte) error {
	uLen, err := checkUint32Limit(len(b), MaxBytesLen, "payload")
	if err != nil {
		return err
	}
	var lenBytes [4]byte
	ByteOrder.PutUint32(lenBytes[:], uLen)
	_, _ = buf.Write(lenBytes[:])
	_, _ = buf.Write(b)
	return nil
}

func flushCommandBuf(w io.Writer, buf *bytes.Buffer) error {
	_, err := w.Write(buf.Bytes())
	return err
}

// ReadCommandType reads the command type from the connection.
func ReadCommandType(r io.Reader) (CommandType, error) {
	var buf [1]byte
	if _, err := io.ReadFull(r, buf[:]); err != nil {
		return 0, fmt.Errorf("failed to read command type: %w", err)
	}
	return CommandType(buf[0]), nil
}

// ReadStringWithMax reads a length-prefixed string enforcing a custom maximum length.
func ReadStringWithMax(r io.Reader, maxLen uint32) (string, error) {
	var strLen uint32
	if err := binary.Read(r, ByteOrder, &strLen); err != nil {
		return "", fmt.Errorf("failed to read string length: %w", err)
	}
	if strLen > maxLen {
		return "", fmt.Errorf("string length (%d bytes) exceeds maximum allowed limit (%d bytes)", strLen, maxLen)
	}
	strBytes, err := readBoundedSlice(r, strLen)
	if err != nil {
		return "", fmt.Errorf("failed to read string bytes: %w", err)
	}
	return string(strBytes), nil
}

// ReadString reads a length-prefixed string from the connection safely.
func ReadString(r io.Reader) (string, error) {
	return ReadStringWithMax(r, MaxStringLen)
}

// WriteString writes a length-prefixed string to the connection in a single buffered write.
func WriteString(w io.Writer, s string) error {
	var buf bytes.Buffer
	buf.Grow(4 + len(s))
	if err := writeStringToBuf(&buf, s); err != nil {
		return err
	}
	if err := flushCommandBuf(w, &buf); err != nil {
		return fmt.Errorf("failed to write string: %w", err)
	}
	return nil
}

// ReadBytes reads length-prefixed bytes from the connection safely.
func ReadBytes(r io.Reader) ([]byte, error) {
	var byteLen uint32
	if err := binary.Read(r, ByteOrder, &byteLen); err != nil {
		return nil, fmt.Errorf("failed to read bytes length: %w", err)
	}
	if byteLen > MaxBytesLen {
		return nil, fmt.Errorf("payload length (%d bytes) exceeds maximum allowed limit (%d bytes)", byteLen, MaxBytesLen)
	}
	byteData, err := readBoundedSlice(r, byteLen)
	if err != nil {
		return nil, fmt.Errorf("failed to read bytes: %w", err)
	}
	return byteData, nil
}

// WriteBytes writes length-prefixed bytes to the connection in a single buffered write.
func WriteBytes(w io.Writer, b []byte) error {
	var buf bytes.Buffer
	buf.Grow(4 + len(b))
	if err := writeBytesToBuf(&buf, b); err != nil {
		return err
	}
	if err := flushCommandBuf(w, &buf); err != nil {
		return fmt.Errorf("failed to write bytes: %w", err)
	}
	return nil
}

// WriteResponse sends a structured binary response over the connection in a single buffered write.
func WriteResponse(w io.Writer, status ResponseStatus, msg string, data []byte) error {
	msgLen, err := checkUint32Limit(len(msg), MaxStringLen, "response message")
	if err != nil {
		return err
	}
	dataLen, err := checkUint32Limit(len(data), MaxBytesLen, "response data")
	if err != nil {
		return err
	}

	bufferSize := 1 + 4 + len(msg) + 4 + len(data)
	buf := bytes.NewBuffer(make([]byte, 0, bufferSize))

	_ = buf.WriteByte(byte(status))
	var lenBytes [4]byte
	ByteOrder.PutUint32(lenBytes[:], msgLen)
	_, _ = buf.Write(lenBytes[:])
	_, _ = buf.WriteString(msg)

	ByteOrder.PutUint32(lenBytes[:], dataLen)
	_, _ = buf.Write(lenBytes[:])
	_, _ = buf.Write(data)

	if _, err := w.Write(buf.Bytes()); err != nil {
		return fmt.Errorf("failed to write buffered response to network: %w", err)
	}
	return nil
}

// WriteBeginCommand writes a BEGIN command.
func WriteBeginCommand(w io.Writer) error {
	if _, err := w.Write([]byte{byte(CmdBegin)}); err != nil {
		return fmt.Errorf("failed to write command type (begin): %w", err)
	}
	return nil
}

// WriteCommitCommand writes a COMMIT command.
func WriteCommitCommand(w io.Writer) error {
	if _, err := w.Write([]byte{byte(CmdCommit)}); err != nil {
		return fmt.Errorf("failed to write command type (commit): %w", err)
	}
	return nil
}

// WriteRollbackCommand writes a ROLLBACK command.
func WriteRollbackCommand(w io.Writer) error {
	if _, err := w.Write([]byte{byte(CmdRollback)}); err != nil {
		return fmt.Errorf("failed to write command type (rollback): %w", err)
	}
	return nil
}

// WriteBackupCommand writes a BACKUP command.
func WriteBackupCommand(w io.Writer) error {
	if _, err := w.Write([]byte{byte(CmdBackup)}); err != nil {
		return fmt.Errorf("failed to write command type (backup): %w", err)
	}
	return nil
}

// WriteRestoreCommand writes a RESTORE command.
func WriteRestoreCommand(w io.Writer, backupName string) error {
	var buf bytes.Buffer
	buf.Grow(1 + 4 + len(backupName))
	_ = buf.WriteByte(byte(CmdRestore))
	if err := writeStringToBuf(&buf, backupName); err != nil {
		return err
	}
	if err := flushCommandBuf(w, &buf); err != nil {
		return fmt.Errorf("failed to write restore command: %w", err)
	}
	return nil
}

// ReadRestoreCommand reads a RESTORE command.
func ReadRestoreCommand(r io.Reader) (string, error) {
	backupName, err := ReadString(r)
	if err != nil {
		return "", fmt.Errorf("failed to read backup name (restore): %w", err)
	}
	return backupName, nil
}

// WriteUserCreateCommand writes a USER_CREATE command.
func WriteUserCreateCommand(w io.Writer, username, password string, permissionsJSON []byte) error {
	var buf bytes.Buffer
	buf.Grow(1 + 12 + len(username) + len(password) + len(permissionsJSON))
	_ = buf.WriteByte(byte(CmdUserCreate))
	if err := writeStringToBuf(&buf, username); err != nil {
		return err
	}
	if err := writeStringToBuf(&buf, password); err != nil {
		return err
	}
	if err := writeBytesToBuf(&buf, permissionsJSON); err != nil {
		return err
	}
	if err := flushCommandBuf(w, &buf); err != nil {
		return fmt.Errorf("failed to write user create command: %w", err)
	}
	return nil
}

// ReadUserCreateCommand reads a USER_CREATE command.
func ReadUserCreateCommand(r io.Reader) (username, password string, permissionsJSON []byte, err error) {
	username, err = ReadStringWithMax(r, MaxAuthFieldLen)
	if err != nil {
		return "", "", nil, fmt.Errorf("failed to read username: %w", err)
	}
	password, err = ReadStringWithMax(r, MaxAuthFieldLen)
	if err != nil {
		return "", "", nil, fmt.Errorf("failed to read password: %w", err)
	}
	permissionsJSON, err = ReadBytes(r)
	if err != nil {
		return "", "", nil, fmt.Errorf("failed to read permissions: %w", err)
	}
	return username, password, permissionsJSON, nil
}

// WriteUserUpdateCommand writes a USER_UPDATE command.
func WriteUserUpdateCommand(w io.Writer, username string, permissionsJSON []byte) error {
	var buf bytes.Buffer
	buf.Grow(1 + 8 + len(username) + len(permissionsJSON))
	_ = buf.WriteByte(byte(CmdUserUpdate))
	if err := writeStringToBuf(&buf, username); err != nil {
		return err
	}
	if err := writeBytesToBuf(&buf, permissionsJSON); err != nil {
		return err
	}
	if err := flushCommandBuf(w, &buf); err != nil {
		return fmt.Errorf("failed to write user update command: %w", err)
	}
	return nil
}

// ReadUserUpdateCommand reads a USER_UPDATE command.
func ReadUserUpdateCommand(r io.Reader) (username string, permissionsJSON []byte, err error) {
	username, err = ReadStringWithMax(r, MaxAuthFieldLen)
	if err != nil {
		return "", nil, fmt.Errorf("failed to read username: %w", err)
	}
	permissionsJSON, err = ReadBytes(r)
	if err != nil {
		return "", nil, fmt.Errorf("failed to read permissions: %w", err)
	}
	return username, permissionsJSON, nil
}

// WriteUserDeleteCommand writes a USER_DELETE command.
func WriteUserDeleteCommand(w io.Writer, username string) error {
	var buf bytes.Buffer
	buf.Grow(1 + 4 + len(username))
	_ = buf.WriteByte(byte(CmdUserDelete))
	if err := writeStringToBuf(&buf, username); err != nil {
		return err
	}
	if err := flushCommandBuf(w, &buf); err != nil {
		return fmt.Errorf("failed to write user delete command: %w", err)
	}
	return nil
}

// ReadUserDeleteCommand reads a USER_DELETE command.
func ReadUserDeleteCommand(r io.Reader) (username string, err error) {
	username, err = ReadStringWithMax(r, MaxAuthFieldLen)
	if err != nil {
		return "", fmt.Errorf("failed to read username: %w", err)
	}
	return username, nil
}

// WriteCollectionCreateCommand writes a CREATE_COLLECTION command.
func WriteCollectionCreateCommand(w io.Writer, collectionName string) error {
	var buf bytes.Buffer
	buf.Grow(1 + 4 + len(collectionName))
	_ = buf.WriteByte(byte(CmdCollectionCreate))
	if err := writeStringToBuf(&buf, collectionName); err != nil {
		return err
	}
	if err := flushCommandBuf(w, &buf); err != nil {
		return fmt.Errorf("failed to write collection create command: %w", err)
	}
	return nil
}

// ReadCollectionCreateCommand reads a CREATE_COLLECTION command.
func ReadCollectionCreateCommand(r io.Reader) (collectionName string, err error) {
	collectionName, err = ReadString(r)
	if err != nil {
		return "", fmt.Errorf("failed to read collection name: %w", err)
	}
	return collectionName, nil
}

// WriteCollectionDeleteCommand writes a DELETE_COLLECTION command.
func WriteCollectionDeleteCommand(w io.Writer, collectionName string) error {
	var buf bytes.Buffer
	buf.Grow(1 + 4 + len(collectionName))
	_ = buf.WriteByte(byte(CmdCollectionDelete))
	if err := writeStringToBuf(&buf, collectionName); err != nil {
		return err
	}
	if err := flushCommandBuf(w, &buf); err != nil {
		return fmt.Errorf("failed to write collection delete command: %w", err)
	}
	return nil
}

// ReadCollectionDeleteCommand reads a DELETE_COLLECTION command.
func ReadCollectionDeleteCommand(r io.Reader) (collectionName string, err error) {
	collectionName, err = ReadString(r)
	if err != nil {
		return "", fmt.Errorf("failed to read collection name: %w", err)
	}
	return collectionName, nil
}

// WriteCollectionListCommand writes a LIST_COLLECTIONS command.
func WriteCollectionListCommand(w io.Writer) error {
	if _, err := w.Write([]byte{byte(CmdCollectionList)}); err != nil {
		return fmt.Errorf("failed to write command type: %w", err)
	}
	return nil
}

// WriteCollectionItemSetCommand writes a SET_COLLECTION_ITEM command.
func WriteCollectionItemSetCommand(w io.Writer, collectionName, key string, value []byte) error {
	var buf bytes.Buffer
	buf.Grow(1 + 12 + len(collectionName) + len(key) + len(value))
	_ = buf.WriteByte(byte(CmdCollectionItemSet))
	if err := writeStringToBuf(&buf, collectionName); err != nil {
		return err
	}
	if err := writeStringToBuf(&buf, key); err != nil {
		return err
	}
	if err := writeBytesToBuf(&buf, value); err != nil {
		return err
	}
	if err := flushCommandBuf(w, &buf); err != nil {
		return fmt.Errorf("failed to write item set command: %w", err)
	}
	return nil
}

// ReadCollectionItemSetCommand reads a SET_COLLECTION_ITEM command.
func ReadCollectionItemSetCommand(r io.Reader) (collectionName, key string, value []byte, err error) {
	collectionName, err = ReadString(r)
	if err != nil {
		return "", "", nil, fmt.Errorf("failed to read collection name: %w", err)
	}
	key, err = ReadString(r)
	if err != nil {
		return "", "", nil, fmt.Errorf("failed to read key: %w", err)
	}
	value, err = ReadBytes(r)
	if err != nil {
		return "", "", nil, fmt.Errorf("failed to read value: %w", err)
	}
	return collectionName, key, value, nil
}

// WriteCollectionItemUpdateCommand writes an UPDATE_COLLECTION_ITEM command.
func WriteCollectionItemUpdateCommand(w io.Writer, collectionName, key string, patchValue []byte) error {
	var buf bytes.Buffer
	buf.Grow(1 + 12 + len(collectionName) + len(key) + len(patchValue))
	_ = buf.WriteByte(byte(CmdCollectionItemUpdate))
	if err := writeStringToBuf(&buf, collectionName); err != nil {
		return err
	}
	if err := writeStringToBuf(&buf, key); err != nil {
		return err
	}
	if err := writeBytesToBuf(&buf, patchValue); err != nil {
		return err
	}
	if err := flushCommandBuf(w, &buf); err != nil {
		return fmt.Errorf("failed to write item update command: %w", err)
	}
	return nil
}

// ReadCollectionItemUpdateCommand reads an UPDATE_COLLECTION_ITEM command.
func ReadCollectionItemUpdateCommand(r io.Reader) (collectionName, key string, patchValue []byte, err error) {
	collectionName, err = ReadString(r)
	if err != nil {
		return "", "", nil, fmt.Errorf("failed to read collection name: %w", err)
	}
	key, err = ReadString(r)
	if err != nil {
		return "", "", nil, fmt.Errorf("failed to read key: %w", err)
	}
	patchValue, err = ReadBytes(r)
	if err != nil {
		return "", "", nil, fmt.Errorf("failed to read patch value: %w", err)
	}
	return collectionName, key, patchValue, nil
}

// WriteCollectionItemGetCommand writes a GET_COLLECTION_ITEM command.
func WriteCollectionItemGetCommand(w io.Writer, collectionName, key string) error {
	var buf bytes.Buffer
	buf.Grow(1 + 8 + len(collectionName) + len(key))
	_ = buf.WriteByte(byte(CmdCollectionItemGet))
	if err := writeStringToBuf(&buf, collectionName); err != nil {
		return err
	}
	if err := writeStringToBuf(&buf, key); err != nil {
		return err
	}
	if err := flushCommandBuf(w, &buf); err != nil {
		return fmt.Errorf("failed to write item get command: %w", err)
	}
	return nil
}

// ReadCollectionItemGetCommand reads a GET_COLLECTION_ITEM command.
func ReadCollectionItemGetCommand(r io.Reader) (collectionName, key string, err error) {
	collectionName, err = ReadString(r)
	if err != nil {
		return "", "", fmt.Errorf("failed to read collection name: %w", err)
	}
	key, err = ReadString(r)
	if err != nil {
		return "", "", fmt.Errorf("failed to read key: %w", err)
	}
	return collectionName, key, nil
}

// WriteCollectionItemDeleteCommand writes a DELETE_COLLECTION_ITEM command.
func WriteCollectionItemDeleteCommand(w io.Writer, collectionName, key string) error {
	var buf bytes.Buffer
	buf.Grow(1 + 8 + len(collectionName) + len(key))
	_ = buf.WriteByte(byte(CmdCollectionItemDelete))
	if err := writeStringToBuf(&buf, collectionName); err != nil {
		return err
	}
	if err := writeStringToBuf(&buf, key); err != nil {
		return err
	}
	if err := flushCommandBuf(w, &buf); err != nil {
		return fmt.Errorf("failed to write item delete command: %w", err)
	}
	return nil
}

// ReadCollectionItemDeleteCommand reads a DELETE_COLLECTION_ITEM command.
func ReadCollectionItemDeleteCommand(r io.Reader) (collectionName, key string, err error) {
	collectionName, err = ReadString(r)
	if err != nil {
		return "", "", fmt.Errorf("failed to read collection name: %w", err)
	}
	key, err = ReadString(r)
	if err != nil {
		return "", "", fmt.Errorf("failed to read key: %w", err)
	}
	return collectionName, key, nil
}

// WriteCollectionItemListCommand writes a LIST_COLLECTION_ITEMS command.
func WriteCollectionItemListCommand(w io.Writer, collectionName string) error {
	var buf bytes.Buffer
	buf.Grow(1 + 4 + len(collectionName))
	_ = buf.WriteByte(byte(CmdCollectionItemList))
	if err := writeStringToBuf(&buf, collectionName); err != nil {
		return err
	}
	if err := flushCommandBuf(w, &buf); err != nil {
		return fmt.Errorf("failed to write item list command: %w", err)
	}
	return nil
}

// ReadCollectionItemListCommand reads a LIST_COLLECTION_ITEMS command.
func ReadCollectionItemListCommand(r io.Reader) (collectionName string, err error) {
	collectionName, err = ReadString(r)
	if err != nil {
		return "", fmt.Errorf("failed to read collection name: %w", err)
	}
	return collectionName, nil
}

// WriteAuthenticateCommand writes an AUTH command.
func WriteAuthenticateCommand(w io.Writer, username, password string) error {
	var buf bytes.Buffer
	buf.Grow(1 + 8 + len(username) + len(password))
	_ = buf.WriteByte(byte(CmdAuthenticate))
	if err := writeStringToBuf(&buf, username); err != nil {
		return err
	}
	if err := writeStringToBuf(&buf, password); err != nil {
		return err
	}
	if err := flushCommandBuf(w, &buf); err != nil {
		return fmt.Errorf("failed to write authenticate command: %w", err)
	}
	return nil
}

// ReadAuthenticateCommand reads an AUTH command enforcing strict pre-auth field bounds.
func ReadAuthenticateCommand(r io.Reader) (username, password string, err error) {
	username, err = ReadStringWithMax(r, MaxAuthFieldLen)
	if err != nil {
		return "", "", fmt.Errorf("failed to read username (authenticate): %w", err)
	}
	password, err = ReadStringWithMax(r, MaxAuthFieldLen)
	if err != nil {
		return "", "", fmt.Errorf("failed to read password (authenticate): %w", err)
	}
	return username, password, nil
}

// WriteChangeUserPasswordCommand writes a CHANGE_USER_PASSWORD command.
func WriteChangeUserPasswordCommand(w io.Writer, targetUsername, newPassword string) error {
	var buf bytes.Buffer
	buf.Grow(1 + 8 + len(targetUsername) + len(newPassword))
	_ = buf.WriteByte(byte(CmdChangeUserPassword))
	if err := writeStringToBuf(&buf, targetUsername); err != nil {
		return err
	}
	if err := writeStringToBuf(&buf, newPassword); err != nil {
		return err
	}
	if err := flushCommandBuf(w, &buf); err != nil {
		return fmt.Errorf("failed to write change user password command: %w", err)
	}
	return nil
}

// ReadChangeUserPasswordCommand reads a CHANGE_USER_PASSWORD command.
func ReadChangeUserPasswordCommand(r io.Reader) (targetUsername, newPassword string, err error) {
	targetUsername, err = ReadStringWithMax(r, MaxAuthFieldLen)
	if err != nil {
		return "", "", fmt.Errorf("failed to read target username (change user password): %w", err)
	}
	newPassword, err = ReadStringWithMax(r, MaxAuthFieldLen)
	if err != nil {
		return "", "", fmt.Errorf("failed to read new password (change user password): %w", err)
	}
	return targetUsername, newPassword, nil
}

// WriteCollectionQueryCommand writes a QUERY_COLLECTION command.
func WriteCollectionQueryCommand(w io.Writer, collectionName string, queryBSON []byte) error {
	var buf bytes.Buffer
	buf.Grow(1 + 8 + len(collectionName) + len(queryBSON))
	_ = buf.WriteByte(byte(CmdCollectionQuery))
	if err := writeStringToBuf(&buf, collectionName); err != nil {
		return err
	}
	if err := writeBytesToBuf(&buf, queryBSON); err != nil {
		return err
	}
	if err := flushCommandBuf(w, &buf); err != nil {
		return fmt.Errorf("failed to write collection query command: %w", err)
	}
	return nil
}

// ReadCollectionQueryCommand reads a QUERY_COLLECTION command.
func ReadCollectionQueryCommand(r io.Reader) (collectionName string, queryBSON []byte, err error) {
	collectionName, err = ReadString(r)
	if err != nil {
		return "", nil, fmt.Errorf("failed to read collection name (collection query): %w", err)
	}
	queryBSON, err = ReadBytes(r)
	if err != nil {
		return "", nil, fmt.Errorf("failed to read query BSON (collection query): %w", err)
	}
	return collectionName, queryBSON, nil
}

// WriteCollectionItemSetManyCommand writes a SET_COLLECTION_ITEMS_MANY command.
func WriteCollectionItemSetManyCommand(w io.Writer, collectionName string, value []byte) error {
	var buf bytes.Buffer
	buf.Grow(1 + 8 + len(collectionName) + len(value))
	_ = buf.WriteByte(byte(CmdCollectionItemSetMany))
	if err := writeStringToBuf(&buf, collectionName); err != nil {
		return err
	}
	if err := writeBytesToBuf(&buf, value); err != nil {
		return err
	}
	if err := flushCommandBuf(w, &buf); err != nil {
		return fmt.Errorf("failed to write item set many command: %w", err)
	}
	return nil
}

// ReadCollectionItemSetManyCommand reads a SET_COLLECTION_ITEMS_MANY command.
func ReadCollectionItemSetManyCommand(r io.Reader) (collectionName string, value []byte, err error) {
	collectionName, err = ReadString(r)
	if err != nil {
		return "", nil, fmt.Errorf("failed to read collection name: %w", err)
	}
	value, err = ReadBytes(r)
	if err != nil {
		return "", nil, fmt.Errorf("failed to read value: %w", err)
	}
	return collectionName, value, nil
}

// WriteCollectionItemUpdateManyCommand writes an UPDATE_COLLECTION_ITEMS_MANY command.
func WriteCollectionItemUpdateManyCommand(w io.Writer, collectionName string, value []byte) error {
	var buf bytes.Buffer
	buf.Grow(1 + 8 + len(collectionName) + len(value))
	_ = buf.WriteByte(byte(CmdCollectionItemUpdateMany))
	if err := writeStringToBuf(&buf, collectionName); err != nil {
		return err
	}
	if err := writeBytesToBuf(&buf, value); err != nil {
		return err
	}
	if err := flushCommandBuf(w, &buf); err != nil {
		return fmt.Errorf("failed to write item update many command: %w", err)
	}
	return nil
}

// ReadCollectionItemUpdateManyCommand reads an UPDATE_COLLECTION_ITEMS_MANY command.
func ReadCollectionItemUpdateManyCommand(r io.Reader) (collectionName string, value []byte, err error) {
	collectionName, err = ReadString(r)
	if err != nil {
		return "", nil, fmt.Errorf("failed to read collection name: %w", err)
	}
	value, err = ReadBytes(r)
	if err != nil {
		return "", nil, fmt.Errorf("failed to read value: %w", err)
	}
	return collectionName, value, nil
}

// WriteCollectionItemDeleteManyCommand writes a DELETE_COLLECTION_ITEMS_MANY command.
func WriteCollectionItemDeleteManyCommand(w io.Writer, collectionName string, keys []string) error {
	keysCount, err := checkUint32Limit(len(keys), MaxDeleteKeysCount, "delete keys count")
	if err != nil {
		return err
	}

	var buf bytes.Buffer
	buf.Grow(1 + 8 + len(collectionName) + len(keys)*16)
	_ = buf.WriteByte(byte(CmdCollectionItemDeleteMany))
	if err := writeStringToBuf(&buf, collectionName); err != nil {
		return err
	}

	var countBytes [4]byte
	ByteOrder.PutUint32(countBytes[:], keysCount)
	_, _ = buf.Write(countBytes[:])

	for _, key := range keys {
		if err := writeStringToBuf(&buf, key); err != nil {
			return fmt.Errorf("failed to encode key '%s': %w", key, err)
		}
		if buf.Len() > MaxTotalPayloadLen {
			return fmt.Errorf("delete many payload exceeds maximum frame limit (%d bytes)", MaxTotalPayloadLen)
		}
	}

	if err := flushCommandBuf(w, &buf); err != nil {
		return fmt.Errorf("failed to write delete many command: %w", err)
	}
	return nil
}

// ReadCollectionItemDeleteManyCommand reads a DELETE_COLLECTION_ITEMS_MANY command safely without trusting keysCount for upfront allocation.
func ReadCollectionItemDeleteManyCommand(r io.Reader) (collectionName string, keys []string, err error) {
	collectionName, err = ReadString(r)
	if err != nil {
		return "", nil, fmt.Errorf("failed to read collection name: %w", err)
	}

	var keysCount uint32
	if err := binary.Read(r, ByteOrder, &keysCount); err != nil {
		return "", nil, fmt.Errorf("failed to read keys count: %w", err)
	}
	if keysCount > MaxDeleteKeysCount {
		return "", nil, fmt.Errorf("keys count (%d) exceeds maximum allowed limit (%d)", keysCount, MaxDeleteKeysCount)
	}

	initCap := int(keysCount)
	if initCap > 1024 {
		initCap = 1024
	}
	keys = make([]string, 0, initCap)
	totalKeyBytes := 0

	for i := 0; i < int(keysCount); i++ {
		key, err := ReadString(r)
		if err != nil {
			return "", nil, fmt.Errorf("failed to read key %d: %w", i, err)
		}
		totalKeyBytes += len(key)
		if totalKeyBytes > MaxTotalPayloadLen {
			return "", nil, fmt.Errorf("cumulative keys payload exceeds maximum frame limit (%d bytes)", MaxTotalPayloadLen)
		}
		keys = append(keys, key)
	}

	return collectionName, keys, nil
}

// WriteCollectionIndexCreateCommand writes a CREATE_COLLECTION_INDEX command.
func WriteCollectionIndexCreateCommand(w io.Writer, collectionName, fieldName string) error {
	var buf bytes.Buffer
	buf.Grow(1 + 8 + len(collectionName) + len(fieldName))
	_ = buf.WriteByte(byte(CmdCollectionIndexCreate))
	if err := writeStringToBuf(&buf, collectionName); err != nil {
		return err
	}
	if err := writeStringToBuf(&buf, fieldName); err != nil {
		return err
	}
	if err := flushCommandBuf(w, &buf); err != nil {
		return fmt.Errorf("failed to write index create command: %w", err)
	}
	return nil
}

// ReadCollectionIndexCreateCommand reads a CREATE_COLLECTION_INDEX command.
func ReadCollectionIndexCreateCommand(r io.Reader) (collectionName, fieldName string, err error) {
	collectionName, err = ReadString(r)
	if err != nil {
		return "", "", fmt.Errorf("failed to read collection name: %w", err)
	}
	fieldName, err = ReadString(r)
	if err != nil {
		return "", "", fmt.Errorf("failed to read field name: %w", err)
	}
	return collectionName, fieldName, nil
}

// WriteCollectionIndexDeleteCommand writes a DELETE_COLLECTION_INDEX command.
func WriteCollectionIndexDeleteCommand(w io.Writer, collectionName, fieldName string) error {
	var buf bytes.Buffer
	buf.Grow(1 + 8 + len(collectionName) + len(fieldName))
	_ = buf.WriteByte(byte(CmdCollectionIndexDelete))
	if err := writeStringToBuf(&buf, collectionName); err != nil {
		return err
	}
	if err := writeStringToBuf(&buf, fieldName); err != nil {
		return err
	}
	if err := flushCommandBuf(w, &buf); err != nil {
		return fmt.Errorf("failed to write index delete command: %w", err)
	}
	return nil
}

// ReadCollectionIndexDeleteCommand reads a DELETE_COLLECTION_INDEX command.
func ReadCollectionIndexDeleteCommand(r io.Reader) (collectionName, fieldName string, err error) {
	collectionName, err = ReadString(r)
	if err != nil {
		return "", "", fmt.Errorf("failed to read collection name: %w", err)
	}
	fieldName, err = ReadString(r)
	if err != nil {
		return "", "", fmt.Errorf("failed to read field name: %w", err)
	}
	return collectionName, fieldName, nil
}

// WriteCollectionIndexListCommand writes a LIST_COLLECTION_INDEXES command.
func WriteCollectionIndexListCommand(w io.Writer, collectionName string) error {
	var buf bytes.Buffer
	buf.Grow(1 + 4 + len(collectionName))
	_ = buf.WriteByte(byte(CmdCollectionIndexList))
	if err := writeStringToBuf(&buf, collectionName); err != nil {
		return err
	}
	if err := flushCommandBuf(w, &buf); err != nil {
		return fmt.Errorf("failed to write index list command: %w", err)
	}
	return nil
}

// ReadCollectionIndexListCommand reads a LIST_COLLECTION_INDEXES command.
func ReadCollectionIndexListCommand(r io.Reader) (collectionName string, err error) {
	collectionName, err = ReadString(r)
	if err != nil {
		return "", fmt.Errorf("failed to read collection name: %w", err)
	}
	return collectionName, nil
}

// ReadCommandPayload reads and validates the raw payload for a given command type enforcing frame bounds.
func ReadCommandPayload(r io.Reader, cmdType CommandType) ([]byte, error) {
	type payloadSpec struct {
		numStr, numBytes int
		hasKeys          bool
		authBounded      bool
	}
	var spec payloadSpec

	switch cmdType {
	case CmdCollectionCreate, CmdCollectionDelete, CmdCollectionIndexList, CmdCollectionItemList, CmdRestore:
		spec = payloadSpec{numStr: 1}
	case CmdCollectionList, CmdBackup, CmdBegin, CmdCommit, CmdRollback:
		spec = payloadSpec{}
	case CmdCollectionIndexCreate, CmdCollectionIndexDelete, CmdCollectionItemGet, CmdCollectionItemDelete:
		spec = payloadSpec{numStr: 2}
	case CmdAuthenticate, CmdChangeUserPassword:
		spec = payloadSpec{numStr: 2, authBounded: true}
	case CmdUserDelete:
		spec = payloadSpec{numStr: 1, authBounded: true}
	case CmdUserCreate:
		spec = payloadSpec{numStr: 2, numBytes: 1, authBounded: true}
	case CmdUserUpdate:
		spec = payloadSpec{numStr: 1, numBytes: 1, authBounded: true}
	case CmdCollectionItemSet, CmdCollectionItemUpdate:
		spec = payloadSpec{numStr: 2, numBytes: 1}
	case CmdCollectionItemSetMany, CmdCollectionQuery, CmdCollectionItemUpdateMany, CmdCollectionDeleteWhere:
		spec = payloadSpec{numStr: 1, numBytes: 1}
	case CmdCollectionItemDeleteMany:
		spec = payloadSpec{numStr: 1, hasKeys: true}
	case CmdCollectionUpdateWhere:
		spec = payloadSpec{numStr: 1, numBytes: 2}
	default:
		return nil, fmt.Errorf("unknown command type for payload reading: %d", cmdType)
	}

	var buf bytes.Buffer
	maxStr := MaxStringLen
	if spec.authBounded {
		maxStr = MaxAuthFieldLen
	}

	for i := 0; i < spec.numStr; i++ {
		s, err := ReadStringWithMax(r, maxStr)
		if err != nil {
			return nil, err
		}
		if err := writeStringToBuf(&buf, s); err != nil {
			return nil, err
		}
		if buf.Len() > MaxTotalPayloadLen {
			return nil, fmt.Errorf("frame payload exceeds maximum allowed limit (%d bytes)", MaxTotalPayloadLen)
		}
	}

	for i := 0; i < spec.numBytes; i++ {
		b, err := ReadBytes(r)
		if err != nil {
			return nil, err
		}
		if err := writeBytesToBuf(&buf, b); err != nil {
			return nil, err
		}
		if buf.Len() > MaxTotalPayloadLen {
			return nil, fmt.Errorf("frame payload exceeds maximum allowed limit (%d bytes)", MaxTotalPayloadLen)
		}
	}

	if spec.hasKeys {
		var keysCount uint32
		if err := binary.Read(r, ByteOrder, &keysCount); err != nil {
			return nil, err
		}
		if keysCount > MaxDeleteKeysCount {
			return nil, fmt.Errorf("keys count (%d) exceeds maximum allowed limit (%d)", keysCount, MaxDeleteKeysCount)
		}
		var countBytes [4]byte
		ByteOrder.PutUint32(countBytes[:], keysCount)
		_, _ = buf.Write(countBytes[:])

		for i := 0; i < int(keysCount); i++ {
			key, err := ReadString(r)
			if err != nil {
				return nil, err
			}
			if err := writeStringToBuf(&buf, key); err != nil {
				return nil, err
			}
			if buf.Len() > MaxTotalPayloadLen {
				return nil, fmt.Errorf("frame payload exceeds maximum allowed limit (%d bytes)", MaxTotalPayloadLen)
			}
		}
	}

	return buf.Bytes(), nil
}

// WriteCollectionUpdateWhereCommand writes an UPDATE_WHERE command.
func WriteCollectionUpdateWhereCommand(w io.Writer, collectionName string, queryBSON, patchBSON []byte) error {
	var buf bytes.Buffer
	buf.Grow(1 + 12 + len(collectionName) + len(queryBSON) + len(patchBSON))
	_ = buf.WriteByte(byte(CmdCollectionUpdateWhere))
	if err := writeStringToBuf(&buf, collectionName); err != nil {
		return err
	}
	if err := writeBytesToBuf(&buf, queryBSON); err != nil {
		return err
	}
	if err := writeBytesToBuf(&buf, patchBSON); err != nil {
		return err
	}
	if err := flushCommandBuf(w, &buf); err != nil {
		return fmt.Errorf("failed to write update where command: %w", err)
	}
	return nil
}

// ReadCollectionUpdateWhereCommand reads an UPDATE_WHERE command.
func ReadCollectionUpdateWhereCommand(r io.Reader) (collectionName string, queryBSON, patchBSON []byte, err error) {
	if collectionName, err = ReadString(r); err != nil {
		return "", nil, nil, err
	}
	if queryBSON, err = ReadBytes(r); err != nil {
		return "", nil, nil, err
	}
	if patchBSON, err = ReadBytes(r); err != nil {
		return "", nil, nil, err
	}
	return collectionName, queryBSON, patchBSON, nil
}

// WriteCollectionDeleteWhereCommand writes a DELETE_WHERE command.
func WriteCollectionDeleteWhereCommand(w io.Writer, collectionName string, queryBSON []byte) error {
	var buf bytes.Buffer
	buf.Grow(1 + 8 + len(collectionName) + len(queryBSON))
	_ = buf.WriteByte(byte(CmdCollectionDeleteWhere))
	if err := writeStringToBuf(&buf, collectionName); err != nil {
		return err
	}
	if err := writeBytesToBuf(&buf, queryBSON); err != nil {
		return err
	}
	if err := flushCommandBuf(w, &buf); err != nil {
		return fmt.Errorf("failed to write delete where command: %w", err)
	}
	return nil
}

// ReadCollectionDeleteWhereCommand reads a DELETE_WHERE command.
func ReadCollectionDeleteWhereCommand(r io.Reader) (collectionName string, queryBSON []byte, err error) {
	if collectionName, err = ReadString(r); err != nil {
		return "", nil, err
	}
	if queryBSON, err = ReadBytes(r); err != nil {
		return "", nil, err
	}
	return collectionName, queryBSON, nil
}
