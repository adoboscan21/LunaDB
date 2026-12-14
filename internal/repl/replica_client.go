package repl

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/obs"
	"lunadb/internal/protocol"
	"lunadb/internal/storage"
	"lunadb/internal/store"
)

// ReplicaClientConfig configures a replica node's streaming connection to its primary.
type ReplicaClientConfig struct {
	PrimaryAddr        string
	Username           string
	Password           string
	ReplicaID          string
	CertPath           string
	CertPEM            string
	ServerName         string
	InsecureSkipVerify bool
	UsePlainTCP        bool // Only for local loopback unit/chaos tests without TLS
	OnAuthInvalidated  func()
}

// ReplicaClient pulls snapshots and live WAL records continuously from the primary node.
type ReplicaClient struct {
	cfg           ReplicaClientConfig
	cm            *store.CollectionManager
	appliedLSN    atomic.Uint64
	forceSnapshot atomic.Bool
	quit          chan struct{}
	stopOnce      sync.Once
	wg            sync.WaitGroup
	connMu        sync.Mutex
	activeConn    net.Conn
}

// NewReplicaClient creates a streaming WAL consumer for a read-only replica node.
func NewReplicaClient(cfg ReplicaClientConfig, cm *store.CollectionManager) *ReplicaClient {
	if cfg.ReplicaID == "" {
		host, _ := os.Hostname()
		cfg.ReplicaID = fmt.Sprintf("replica-%s-%d", host, time.Now().UnixNano()%100000)
	}
	rc := &ReplicaClient{
		cfg:  cfg,
		cm:   cm,
		quit: make(chan struct{}),
	}
	if eng := store.GetEngine(); eng != nil {
		rc.appliedLSN.Store(eng.LastLSN())
	}
	return rc
}

// AppliedLSN returns the latest LSN durably applied on this replica.
func (rc *ReplicaClient) AppliedLSN() uint64 {
	if rc == nil {
		return 0
	}
	return rc.appliedLSN.Load()
}

// Start begins the background reconnect + streaming pull loop.
func (rc *ReplicaClient) Start() {
	rc.wg.Add(1)
	go func() {
		defer rc.wg.Done()
		backoff := 200 * time.Millisecond
		for {
			select {
			case <-rc.quit:
				return
			default:
			}
			err := rc.runOnce()
			select {
			case <-rc.quit:
				return
			default:
			}
			if err != nil {
				if errors.Is(err, store.ErrReplDivergence) {
					backoff = 50 * time.Millisecond
				}
				slog.Warn("Replica WAL stream disconnected, retrying...", "primary", rc.cfg.PrimaryAddr, "error", err, "retry_in", backoff)
			}
			timer := time.NewTimer(backoff)
			select {
			case <-timer.C:
			case <-rc.quit:
				timer.Stop()
				return
			}
			backoff *= 2
			if backoff > 5*time.Second {
				backoff = 5 * time.Second
			}
		}
	}()
}

func (rc *ReplicaClient) dialPrimary() (net.Conn, error) {
	rc.connMu.Lock()
	cfg := rc.cfg
	rc.connMu.Unlock()

	dialer := &net.Dialer{Timeout: 10 * time.Second}
	network := "tcp"
	addr := strings.TrimSpace(cfg.PrimaryAddr)
	if strings.HasPrefix(addr, "unix://") {
		network = "unix"
		addr = strings.TrimPrefix(addr, "unix://")
	}
	if cfg.UsePlainTCP {
		return dialer.Dial(network, addr)
	}
	serverName := strings.TrimSpace(cfg.ServerName)
	if serverName == "" && network == "unix" {
		serverName = "localhost"
	}
	if serverName == "" {
		if h, _, sErr := net.SplitHostPort(addr); sErr == nil && h != "" {
			serverName = h
		} else {
			serverName = "localhost"
		}
	}
	tlsCfg := &tls.Config{
		MinVersion:         tls.VersionTLS12,
		ServerName:         serverName,
		InsecureSkipVerify: cfg.InsecureSkipVerify,
	}
	if !cfg.InsecureSkipVerify {
		var pemData []byte
		if strings.TrimSpace(cfg.CertPEM) != "" {
			pemData = []byte(cfg.CertPEM)
		} else if cfg.CertPath != "" {
			var err error
			pemData, err = os.ReadFile(cfg.CertPath)
			if err != nil {
				return nil, fmt.Errorf("failed to read replication CA cert %s: %w", cfg.CertPath, err)
			}
		}
		if len(pemData) > 0 {
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(pemData) {
				return nil, fmt.Errorf("invalid replication CA PEM certificate")
			}
			tlsCfg.RootCAs = pool
		}
	}
	rawConn, err := dialer.Dial(network, addr)
	if err != nil {
		return nil, err
	}
	if tc, ok := rawConn.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	tlsConn := tls.Client(rawConn, tlsCfg)
	_ = tlsConn.SetDeadline(time.Now().Add(10 * time.Second))
	if err := tlsConn.Handshake(); err != nil {
		_ = rawConn.Close()
		return nil, err
	}
	_ = tlsConn.SetDeadline(time.Time{})
	return tlsConn, nil
}

func (rc *ReplicaClient) runOnce() error {
	conn, err := rc.dialPrimary()
	if err != nil {
		return err
	}
	rc.connMu.Lock()
	rc.activeConn = conn
	rc.connMu.Unlock()
	defer func() {
		rc.connMu.Lock()
		if rc.activeConn == conn {
			rc.activeConn = nil
		}
		rc.connMu.Unlock()
		_ = conn.Close()
	}()

	// 0. Negotiate Protocol v2.1 CmdHello to verify primary timeline Term before replicating!
	var primaryTerm uint64
	helloPayload, _ := bson.Marshal(protocol.ClientHello{
		ProtocolVersion: 2,
		ClientName:      "lunadb-replica",
		ClientVersion:   "2.1.0",
		Capabilities:    protocol.ServerCapabilitiesV2,
	})
	if err := protocol.WriteHelloCommand(conn, helloPayload); err != nil {
		return fmt.Errorf("failed to send HELLO to primary: %w", err)
	}
	st, msg, helloData, err := protocol.ReadResponse(conn)
	if err != nil || st != protocol.StatusOk {
		return fmt.Errorf("primary HELLO rejected: status=%v msg=%q err=%v", st, msg, err)
	}
	if len(helloData) > 0 {
		var sh protocol.ServerHello
		if uErr := bson.Unmarshal(helloData, &sh); uErr == nil {
			primaryTerm = sh.Term
		}
	}

	// 1. Authenticate against primary
	if err := protocol.WriteAuthenticateCommand(conn, rc.cfg.Username, rc.cfg.Password); err != nil {
		return fmt.Errorf("failed to send AUTH to primary: %w", err)
	}
	st, msg, _, err = protocol.ReadResponse(conn)
	if err != nil || st != protocol.StatusOk {
		return fmt.Errorf("primary AUTH rejected: status=%v msg=%q err=%v", st, msg, err)
	}

	eng := store.GetEngine()
	if eng == nil {
		return store.ErrEngineClosed
	}
	localTerm := eng.Term()
	if primaryTerm > 0 && localTerm > primaryTerm {
		return fmt.Errorf("refusing to replicate from stale primary term %d < replica local term %d", primaryTerm, localTerm)
	}

	fromLSN := eng.LastLSN()
	rc.appliedLSN.Store(fromLSN)

	// Automatic timeline divergence resync: if primary is on a newer Term (e.g. an old primary rejoining after failover)
	// or a previous stream detected a PrevCRC32C/Term mismatch, force an immediate clean Checkpoint snapshot resync!
	if (primaryTerm > 0 && localTerm < primaryTerm) || rc.forceSnapshot.Swap(false) {
		slog.Warn("Timeline divergence detected; requesting full base snapshot resync from primary",
			"local_term", localTerm,
			"primary_term", primaryTerm,
			"local_lsn", fromLSN,
		)
		fromLSN = protocol.ReplForceSnapshotLSN
	}

	// 2. Enter CmdReplStream mode
	if err := protocol.WriteReplStreamCommand(conn, fromLSN, rc.cfg.ReplicaID); err != nil {
		return fmt.Errorf("failed to send REPL_STREAM: %w", err)
	}
	st, msg, _, err = protocol.ReadResponse(conn)
	if err != nil || st != protocol.StatusOk {
		return fmt.Errorf("primary REPL_STREAM rejected: status=%v msg=%q err=%v", st, msg, err)
	}
	slog.Info("Replica streaming WAL from primary", "primary", rc.cfg.PrimaryAddr, "from_lsn", fromLSN)

	br := bufio.NewReaderSize(conn, 64*1024)
	sendAck := func(lsn uint64) error {
		var ack [9]byte
		ack[0] = protocol.ReplAckApplied
		binary.LittleEndian.PutUint64(ack[1:9], lsn)
		_, wErr := conn.Write(ack[:])
		return wErr
	}

	for {
		frameType, err := br.ReadByte()
		if err != nil {
			return err
		}
		switch frameType {
		case protocol.ReplFrameSnapshot:
			var hdr [16]byte
			if _, err := io.ReadFull(br, hdr[:]); err != nil {
				return err
			}
			baseLSN := binary.LittleEndian.Uint64(hdr[0:8])
			archiveLen := int64(binary.LittleEndian.Uint64(hdr[8:16]))

			eng = store.GetEngine()
			if eng == nil {
				return store.ErrEngineClosed
			}
			tmpDir := filepath.Join(eng.DataDir(), "tmp")
			_ = os.MkdirAll(tmpDir, 0750)
			tmpSnap := filepath.Join(tmpDir, fmt.Sprintf("recv_snap_%d.tar.zst", time.Now().UnixNano()))
			f, err := os.OpenFile(tmpSnap, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0600)
			if err != nil {
				return err
			}
			_, copyErr := io.CopyN(f, br, archiveLen)
			closeErr := f.Close()
			if copyErr != nil || closeErr != nil {
				_ = os.Remove(tmpSnap)
				if copyErr != nil {
					return copyErr
				}
				return closeErr
			}
			// Atomically verify SHA-256 and swap Pebble data directory, preserving RoleReplica!
			restoreErr := store.RestoreBackup(tmpSnap, store.RestoreOptions{})
			_ = os.Remove(tmpSnap)
			if restoreErr != nil {
				return fmt.Errorf("replica snapshot restore failed: %w", restoreErr)
			}
			if newEng := store.GetEngine(); newEng != nil {
				newEng.SetRole(store.RoleReplica)
				rc.appliedLSN.Store(newEng.LastLSN())
			} else {
				rc.appliedLSN.Store(baseLSN)
			}
			if rc.cfg.OnAuthInvalidated != nil {
				rc.cfg.OnAuthInvalidated()
			}
			slog.Info("Replica applied base snapshot checkpoint cleanly", "base_lsn", baseLSN)
			if err := sendAck(rc.appliedLSN.Load()); err != nil {
				return err
			}

		case protocol.ReplFrameRecord:
			var hdr [12]byte
			if _, err := io.ReadFull(br, hdr[:]); err != nil {
				return err
			}
			lsn := binary.LittleEndian.Uint64(hdr[0:8])
			recLen := binary.LittleEndian.Uint32(hdr[8:12])
			recBytes := make([]byte, recLen)
			if _, err := io.ReadFull(br, recBytes); err != nil {
				return err
			}
			eng = store.GetEngine()
			if eng == nil {
				return store.ErrEngineClosed
			}
			rec, err := eng.ApplyReplRecord(context.Background(), recBytes)
			if err != nil {
				if errors.Is(err, store.ErrReplDivergence) {
					rc.forceSnapshot.Store(true)
				}
				return fmt.Errorf("failed to apply ReplRecord LSN %d: %w", lsn, err)
			}

			// Detect catalog mutations (NSMeta/MetaCatalog) and _system mutations (colID=0)
			touchedCatalog := false
			touchedSystem := false
			for _, op := range rec.Ops {
				if len(op.Key) >= 2 && op.Key[0] == storage.NSMeta && op.Key[1] == storage.MetaCatalog {
					touchedCatalog = true
				}
				if len(op.Key) >= 5 && op.Key[0] == storage.NSData {
					if binary.BigEndian.Uint32(op.Key[1:5]) == 0 {
						touchedSystem = true
					}
				}
			}
			if touchedCatalog && rc.cm != nil {
				_ = rc.cm.InitializeFromDisk()
			}
			if touchedSystem && rc.cfg.OnAuthInvalidated != nil {
				rc.cfg.OnAuthInvalidated()
			}
			rc.appliedLSN.Store(lsn)
			obs.Global.ReplRecordsApplied.Add(1)
			if err := sendAck(lsn); err != nil {
				return err
			}

		case protocol.ReplFrameHeartbeat:
			var lsnBuf [8]byte
			if _, err := io.ReadFull(br, lsnBuf[:]); err != nil {
				return err
			}
			if err := sendAck(rc.appliedLSN.Load()); err != nil {
				return err
			}

		default:
			return fmt.Errorf("unknown replication frame type 0x%02x", frameType)
		}
	}
}

// Close terminates the replica stream cleanly.
func (rc *ReplicaClient) Close() {
	if rc == nil {
		return
	}
	rc.stopOnce.Do(func() {
		close(rc.quit)
		rc.connMu.Lock()
		if rc.activeConn != nil {
			_ = rc.activeConn.Close()
		}
		rc.connMu.Unlock()
	})
	rc.wg.Wait()
}
