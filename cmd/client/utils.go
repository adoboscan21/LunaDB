package main

import (
	"bytes"
	"encoding/base64"
	stdjson "encoding/json"
	"errors"
	"fmt"
	"io"
	"lunadb/internal/protocol"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/fatih/color"
	"github.com/olekukonko/tablewriter"
	"go.mongodb.org/mongo-driver/bson"
)

const defaultCertRelPath = "certificates/server.crt"

// Color definitions for the interface
var (
	colorOK     = color.New(color.FgGreen, color.Bold).SprintFunc()
	colorErr    = color.New(color.FgRed, color.Bold).SprintfFunc()
	colorPrompt = color.New(color.FgMagenta).SprintFunc()
	colorInfo   = color.New(color.FgBlue).SprintFunc()
)

func isRegularFile(path string) bool {
	info, err := os.Stat(path)
	return err == nil && !info.IsDir()
}

func isDirPath(path string) bool {
	info, err := os.Stat(path)
	return err == nil && info.IsDir()
}

// findProjectRoot camina hasta 5 niveles hacia arriba desde startDir buscando go.mod
// para permitir ejecutar el CLI desde subdirectorios del repositorio (cmd/, cmd/client/, bin/).
func findProjectRoot(startDir string) string {
	if startDir == "" {
		return ""
	}
	dir, err := filepath.Abs(startDir)
	if err != nil {
		return ""
	}
	for depth := 0; depth < 5; depth++ {
		if isRegularFile(filepath.Join(dir, "go.mod")) {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			break
		}
		dir = parent
	}
	return ""
}

// resolveCertPath determina la ruta del certificado TLS:
// 1. Si el usuario pasó -cert explícitamente, usa esa ruta exacta sin adivinar (fail-closed).
// 2. Si LUNADB_CERT está definido, usa su valor exacto.
// 3. Busca certificates/server.crt en el directorio actual, en la raíz del proyecto (go.mod) o junto al binario.
func resolveCertPath(certFlag string, flagExplicit bool) string {
	if flagExplicit {
		return certFlag
	}
	if envCert := strings.TrimSpace(os.Getenv("LUNADB_CERT")); envCert != "" {
		return envCert
	}
	relCert := filepath.FromSlash(certFlag)
	if isRegularFile(relCert) {
		return relCert
	}
	if wd, err := os.Getwd(); err == nil {
		if root := findProjectRoot(wd); root != "" {
			candidate := filepath.Join(root, relCert)
			if isRegularFile(candidate) {
				return candidate
			}
		}
	}
	if exePath, err := os.Executable(); err == nil {
		exeDir := filepath.Dir(exePath)
		candidate := filepath.Join(exeDir, relCert)
		if isRegularFile(candidate) {
			return candidate
		}
		if strings.EqualFold(filepath.Base(exeDir), "bin") {
			parentCandidate := filepath.Join(filepath.Dir(exeDir), relCert)
			if isRegularFile(parentCandidate) {
				return parentCandidate
			}
		}
	}
	return certFlag
}

// resolveJSONDir localiza el directorio json/ en el CWD, la raíz del repositorio (go.mod) o junto al ejecutable.
func resolveJSONDir() string {
	if isDirPath("json") {
		return "json"
	}
	if wd, err := os.Getwd(); err == nil {
		if root := findProjectRoot(wd); root != "" {
			candidate := filepath.Join(root, "json")
			if isDirPath(candidate) {
				return candidate
			}
		}
	}
	if exePath, err := os.Executable(); err == nil {
		exeDir := filepath.Dir(exePath)
		candidate := filepath.Join(exeDir, "json")
		if isDirPath(candidate) {
			return candidate
		}
		if strings.EqualFold(filepath.Base(exeDir), "bin") {
			parentCandidate := filepath.Join(filepath.Dir(exeDir), "json")
			if isDirPath(parentCandidate) {
				return parentCandidate
			}
		}
	}
	return "json"
}

// splitCLIArgs divide los argumentos respetando objetos/arreglos JSON balanceados con espacios internos
// y cadenas entrecomilladas ("..." o '...') para contraseñas o llaves con espacios (P2-15, P2-16).
func splitCLIArgs(input string) ([]string, error) {
	var args []string
	n := len(input)
	i := 0

	for i < n {
		for i < n && unicode.IsSpace(rune(input[i])) {
			i++
		}
		if i >= n {
			break
		}

		ch := input[i]

		// 1. Cadena entrecomillada ("..." o '...')
		if ch == '"' || ch == '\'' {
			quote := ch
			i++
			var sb strings.Builder
			closed := false
			for i < n {
				c := input[i]
				if c == '\\' && i+1 < n {
					i++
					sb.WriteByte(input[i])
					i++
					continue
				}
				if c == quote {
					closed = true
					i++
					break
				}
				sb.WriteByte(c)
				i++
			}
			if !closed {
				return nil, fmt.Errorf("unterminated quoted string starting with %c", quote)
			}
			args = append(args, sb.String())
			continue
		}

		// 2. Objeto o arreglo JSON inline ({...} o [...])
		if ch == '{' || ch == '[' {
			start := i
			depth := 0
			inStr := false
			escaped := false
			for i < n {
				c := input[i]
				if inStr {
					if escaped {
						escaped = false
					} else if c == '\\' {
						escaped = true
					} else if c == '"' {
						inStr = false
					}
					i++
					continue
				}
				switch c {
				case '"':
					inStr = true
				case '{', '[':
					depth++
				case '}', ']':
					depth--
					if depth < 0 {
						return nil, errors.New("unbalanced closing bracket in JSON argument")
					}
					if depth == 0 {
						i++
						goto jsonDone
					}
				}
				i++
			}
		jsonDone:
			if depth != 0 || inStr {
				return nil, errors.New("unterminated inline JSON argument")
			}
			args = append(args, input[start:i])
			continue
		}

		// 3. Token estándar separado por espacios
		start := i
		for i < n && !unicode.IsSpace(rune(input[i])) {
			i++
		}
		args = append(args, input[start:i])
	}

	return args, nil
}

// normalizeJSONNumbers convierte recursivamente json.Number a int64 exacto (si es entero) o float64 (P2-14).
func normalizeJSONNumbers(v any) (any, error) {
	switch val := v.(type) {
	case stdjson.Number:
		rawStr := val.String()
		if !strings.ContainsAny(rawStr, ".eE") {
			if i64, err := val.Int64(); err == nil {
				return i64, nil
			}
		}
		f64, err := val.Float64()
		if err != nil {
			return nil, fmt.Errorf("invalid JSON number '%s': %w", rawStr, err)
		}
		return f64, nil

	case map[string]any:
		out := make(map[string]any, len(val))
		for k, elem := range val {
			norm, err := normalizeJSONNumbers(elem)
			if err != nil {
				return nil, err
			}
			out[k] = norm
		}
		return out, nil

	case []any:
		out := make([]any, len(val))
		for i, elem := range val {
			norm, err := normalizeJSONNumbers(elem)
			if err != nil {
				return nil, err
			}
			out[i] = norm
		}
		return out, nil

	default:
		return v, nil
	}
}

func decodeJSONWithNumbers(jsonData []byte, target any) error {
	dec := stdjson.NewDecoder(bytes.NewReader(jsonData))
	dec.UseNumber()
	if err := dec.Decode(target); err != nil {
		return err
	}
	// Rechazar basura sobrante después del valor raíz JSON.
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return errors.New("unexpected trailing data after JSON value")
	}
	return nil
}

// jsonToBson convierte JSON a BSON preservando precisión exacta de int64 sin truncar a float64 (P2-14).
func jsonToBson(jsonData []byte) ([]byte, error) {
	jsonData = bytes.TrimSpace(jsonData)
	if len(jsonData) == 0 {
		return nil, errors.New("empty json")
	}

	if jsonData[0] == '[' {
		var arr []any
		if err := decodeJSONWithNumbers(jsonData, &arr); err != nil {
			return nil, fmt.Errorf("invalid json array: %w", err)
		}
		normArr, err := normalizeJSONNumbers(arr)
		if err != nil {
			return nil, err
		}
		return bson.Marshal(bson.M{"array": normArr})
	}

	var doc map[string]any
	if err := decodeJSONWithNumbers(jsonData, &doc); err != nil {
		return nil, fmt.Errorf("invalid json object: %w", err)
	}
	if doc == nil {
		return nil, errors.New("invalid json object: null")
	}
	normDoc, err := normalizeJSONNumbers(doc)
	if err != nil {
		return nil, err
	}
	return bson.Marshal(normDoc)
}

// bsonToJson convierte binario BSON del servidor a texto JSON formateado preservando enteros de 64 bits.
func bsonToJson(bsonData []byte) ([]byte, error) {
	if len(bsonData) == 0 {
		return []byte("{}"), nil
	}
	var doc map[string]any
	if err := bson.Unmarshal(bsonData, &doc); err != nil {
		return nil, fmt.Errorf("failed to unmarshal bson: %w", err)
	}
	return stdjson.MarshalIndent(doc, "  ", "  ")
}

// getCommandAndRawArgs parses user input into a command and its arguments,
// collapsing arbitrary whitespace between multi-word command tokens while preserving raw arguments verbatim.
func (c *cli) getCommandAndRawArgs(input string) (string, string) {
	trimmed := strings.TrimSpace(input)
	if trimmed == "" {
		return "", ""
	}
	for _, mwCmd := range c.multiWordCommands {
		mwTokens := strings.Fields(mwCmd)
		if len(mwTokens) == 0 {
			continue
		}
		rest := trimmed
		matched := true
		for i, tok := range mwTokens {
			rest = strings.TrimLeftFunc(rest, unicode.IsSpace)
			if !strings.HasPrefix(rest, tok) {
				matched = false
				break
			}
			after := rest[len(tok):]
			if after != "" {
				r, _ := utf8.DecodeRuneInString(after)
				if !unicode.IsSpace(r) {
					matched = false
					break
				}
			} else if i < len(mwTokens)-1 {
				matched = false
				break
			}
			rest = after
		}
		if matched {
			return mwCmd, strings.TrimSpace(rest)
		}
	}

	firstSpace := strings.IndexFunc(trimmed, unicode.IsSpace)
	if firstSpace < 0 {
		return trimmed, ""
	}
	return trimmed[:firstSpace], strings.TrimSpace(trimmed[firstSpace:])
}

// clearScreen clears the terminal screen.
func clearScreen() {
	var cmd *exec.Cmd
	switch runtime.GOOS {
	case "windows":
		cmd = exec.Command("cmd", "/c", "cls")
	default:
		cmd = exec.Command("clear")
	}
	cmd.Stdout = os.Stdout
	_ = cmd.Run()
}

// getStatusString converts a ResponseStatus to a human-readable string.
func getStatusString(s protocol.ResponseStatus) string {
	switch s {
	case protocol.StatusOk:
		return "OK"
	case protocol.StatusNotFound:
		return "NOT_FOUND"
	case protocol.StatusError:
		return "ERROR"
	case protocol.StatusBadCommand:
		return "BAD_COMMAND"
	case protocol.StatusUnauthorized:
		return "UNAUTHORIZED"
	case protocol.StatusBadRequest:
		return "BAD_REQUEST"
	default:
		return "UNKNOWN"
	}
}

// getRawFileOrString extrae los bytes crudos ya sea de un archivo JSON o de un string inline.
func (c *cli) getRawFileOrString(payload string) ([]byte, error) {
	if strings.HasSuffix(payload, ".json") {
		if data, err := os.ReadFile(payload); err == nil {
			return data, nil
		}
		if filepath.Base(payload) == payload && !strings.ContainsAny(payload, `/\`) {
			filePath := filepath.Join(resolveJSONDir(), payload)
			if data, err := os.ReadFile(filePath); err == nil {
				return data, nil
			}
		}
		return nil, fmt.Errorf("could not read JSON file '%s'", payload)
	}
	return []byte(payload), nil
}

// getJSONPayload reads JSON data (directly or file) and converts it to BSON payload.
func (c *cli) getJSONPayload(payload string) ([]byte, error) {
	raw, err := c.getRawFileOrString(payload)
	if err != nil {
		return nil, err
	}
	return jsonToBson(raw)
}

// sendAndReadRaw serializa, envía por red verificando todos los errores y lee la respuesta bajo connMutex.
func (c *cli) sendAndReadRaw(writeFn func(w io.Writer) error) (protocol.ResponseStatus, string, []byte, error) {
	var cmdBuf bytes.Buffer
	if err := writeFn(&cmdBuf); err != nil {
		return 0, "", nil, fmt.Errorf("failed to build command payload: %w", err)
	}

	c.connMutex.Lock()
	defer c.connMutex.Unlock()

	if _, err := c.conn.Write(cmdBuf.Bytes()); err != nil {
		return 0, "", nil, fmt.Errorf("failed to send command to server: %w", err)
	}

	return c.readRawResponseLocked()
}

// sendAndRead ejecuta un comando de red bajo connMutex y formatea la salida en consola.
func (c *cli) sendAndRead(cmdName string, writeFn func(w io.Writer) error) error {
	status, msg, dataBytes, err := c.sendAndReadRaw(writeFn)
	if err != nil {
		return err
	}
	c.renderResponse(cmdName, status, msg, dataBytes)
	return nil
}

func (c *cli) renderResponse(lastCmd string, status protocol.ResponseStatus, msg string, dataBytes []byte) {
	statusStr := getStatusString(status)
	if status == protocol.StatusOk {
		fmt.Printf("%s %s\n", colorOK("["+statusStr+"]"), msg)
	} else {
		fmt.Printf("%s %s\n", colorErr("[%s]", statusStr), msg)
	}

	if len(dataBytes) == 0 {
		fmt.Println("---")
		return
	}

	jsonBytes, err := bsonToJson(dataBytes)

	switch lastCmd {
	case "collection list", "collection index list", "collection item list", "collection query":
		if err == nil {
			if tblErr := printDynamicTable(jsonBytes); tblErr != nil {
				fmt.Printf("  %s\n%s\n", colorInfo("Data:"), string(jsonBytes))
			}
		} else {
			fmt.Println(colorErr("Could not decode BSON response."))
		}
	default:
		if err == nil {
			fmt.Printf("  %s\n%s\n", colorInfo("Data:"), string(jsonBytes))
		} else if utf8.Valid(dataBytes) && isPrintableUTF8(dataBytes) {
			fmt.Printf("  %s %s\n", colorInfo("Data:"), string(dataBytes))
		} else if s, ok := tryDecodeBase64(dataBytes); ok {
			fmt.Printf("  %s %s\n", colorInfo("Data (Decoded):"), s)
		} else {
			fmt.Printf("  %s (Raw BSON Output Hidden for Safety)\n", colorInfo("Data:"))
		}
	}
	fmt.Println("---")
}

func isPrintableUTF8(b []byte) bool {
	if len(b) == 0 || !utf8.Valid(b) {
		return false
	}
	for _, r := range string(b) {
		if r == utf8.RuneError {
			return false
		}
		if r < 0x20 && r != '\n' && r != '\r' && r != '\t' {
			return false
		}
	}
	return true
}

// tryDecodeBase64 evita falsos positivos exigiendo que tanto la entrada como la salida sean UTF-8 imprimible válido (P2-14).
func tryDecodeBase64(data []byte) (string, bool) {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) < 4 || len(trimmed)%4 != 0 || !utf8.Valid(trimmed) {
		return "", false
	}
	decoded, err := base64.StdEncoding.DecodeString(string(trimmed))
	if err != nil || len(decoded) == 0 || !isPrintableUTF8(decoded) {
		return "", false
	}
	var prettyJSON bytes.Buffer
	if stdjson.Indent(&prettyJSON, decoded, "  ", "  ") == nil {
		return prettyJSON.String(), true
	}
	return string(decoded), true
}

// printDynamicTable renderiza tanto arreglos de resultados/LOOKUPS 1-a-N como objetos escalares de COUNT({"count": N}) (P2-13).
func printDynamicTable(dataBytes []byte) error {
	return renderDynamicTableTo(os.Stdout, dataBytes)
}

func renderDynamicTableTo(out io.Writer, dataBytes []byte) error {
	var root map[string]any
	if err := decodeJSONWithNumbers(dataBytes, &root); err != nil {
		return errors.New("response is not a valid object")
	}

	var objectArrayResults []any
	foundContainer := false

	// Priorizar llaves conocidas "results" y "list" soportando tanto []any como objetos únicos (ej. {"results": {"count": 42}}).
	for _, preferredKey := range []string{"results", "list"} {
		if v, exists := root[preferredKey]; exists {
			switch typed := v.(type) {
			case []any:
				objectArrayResults = typed
				foundContainer = true
			case map[string]any:
				objectArrayResults = []any{typed}
				foundContainer = true
			case nil:
				objectArrayResults = nil
				foundContainer = true
			default:
				objectArrayResults = []any{map[string]any{preferredKey: typed}}
				foundContainer = true
			}
			break
		}
	}

	if !foundContainer {
		for _, v := range root {
			switch typed := v.(type) {
			case []any:
				objectArrayResults = typed
				foundContainer = true
			case map[string]any:
				objectArrayResults = []any{typed}
				foundContainer = true
			}
			if foundContainer {
				break
			}
		}
	}

	if !foundContainer {
		return errors.New("data does not contain a tabular result")
	}

	if len(objectArrayResults) == 0 {
		fmt.Fprintln(out, "(0 results)")
		return nil
	}

	headerSet := make(map[string]bool)
	var parsedDocs []map[string]any

	for _, docAny := range objectArrayResults {
		if doc, ok := docAny.(map[string]any); ok {
			parsedDocs = append(parsedDocs, doc)
			for key := range doc {
				headerSet[key] = true
			}
		} else {
			primitiveDoc := map[string]any{"Item": docAny}
			parsedDocs = append(parsedDocs, primitiveDoc)
			headerSet["Item"] = true
		}
	}

	headers := make([]string, 0, len(headerSet))
	for key := range headerSet {
		headers = append(headers, key)
	}
	sort.Strings(headers)

	table := tablewriter.NewWriter(out)
	table.Header(headers)

	for _, doc := range parsedDocs {
		row := make([]string, len(headers))
		for i, header := range headers {
			if val, ok := doc[header]; ok {
				var valStr string
				switch v := val.(type) {
				case map[string]any, []any:
					jsonVal, err := stdjson.Marshal(v)
					if err != nil {
						valStr = fmt.Sprintf("%v", v)
					} else {
						valStr = string(jsonVal)
					}
				case stdjson.Number:
					valStr = v.String()
				case nil:
					valStr = "(nil)"
				default:
					valStr = fmt.Sprintf("%v", v)
				}
				row[i] = valStr
			} else {
				row[i] = "(n/a)"
			}
		}
		table.Append(row)
	}
	table.Render()
	return nil
}

func (c *cli) readRawResponseLocked() (protocol.ResponseStatus, string, []byte, error) {
	var statusByte [1]byte
	if _, err := io.ReadFull(c.conn, statusByte[:]); err != nil {
		return 0, "", nil, fmt.Errorf("failed to read response status from server: %w", err)
	}
	status := protocol.ResponseStatus(statusByte[0])

	msg, err := protocol.ReadString(c.conn)
	if err != nil {
		return status, "", nil, fmt.Errorf("failed to read response message from server: %w", err)
	}

	dataBytes, err := protocol.ReadBytes(c.conn)
	if err != nil {
		return status, msg, nil, fmt.Errorf("failed to read response data from server: %w", err)
	}

	return status, msg, dataBytes, nil
}
