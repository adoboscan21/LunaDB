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
	"math/rand/v2"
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
	ServerName          string
	InsecureSkipVerify  bool
	UsePlainTCP         bool          // Only for local loopback unit/chaos tests without TLS
	MaxReconnectBackoff time.Duration // Bounded exponential backoff cap (default 5s; e.g. 15-30s for WAN)
	OnAuthInvalidated   func()
	OnSnapshotRestored  func(baseLSN uint64)
}

// ReplicaClient pulls snapshots and live WAL records continuously from the primary node.
type ReplicaClient struct {
	cfg             ReplicaClientConfig
	minTerm         uint64
	cm              *store.CollectionManager
	appliedLSN      atomic.Uint64
	primaryLSN      atomic.Uint64
	lastHeartbeatAt atomic.Int64
	forceSnapshot   atomic.Bool
	quit            chan struct{}
	wakeCh          chan struct{}
	stopOnce        sync.Once
	wg              sync.WaitGroup
	connMu          sync.Mutex
	activeConn      net.Conn
	dialCancel      context.CancelFunc
}

// NewReplicaClient creates a streaming WAL consumer for a read-only replica node.
func NewReplicaClient(cfg ReplicaClientConfig, cm *store.CollectionManager) *ReplicaClient {
	if cfg.ReplicaID == "" {
		host, _ := os.Hostname()
		cfg.ReplicaID = fmt.Sprintf("replica-%s-%d", host, time.Now().UnixNano()%100000)
	}
	rc := &ReplicaClient{
		cfg:    cfg,
		cm:     cm,
		quit:   make(chan struct{}),
		wakeCh: make(chan struct{}, 1),
	}
	if eng := store.GetEngine(); eng != nil {
		rc.appliedLSN.Store(eng.LastLSN())
	}
	return rc
}

const maxReplRecordBytes = 128 << 20 // 128 MiB hard limit for a single ReplRecord frame

func (rc *ReplicaClient) snapshotConfig() (ReplicaClientConfig, uint64) {
	rc.connMu.Lock()
	cfg := rc.cfg
	mt := rc.minTerm
	rc.connMu.Unlock()
	return cfg, mt
}

// SnapshotConfig returns a copy of the replica client's active configuration and minimum term.
func (rc *ReplicaClient) SnapshotConfig() (ReplicaClientConfig, uint64) {
	return rc.snapshotConfig()
}

// Repoint dynamically switches a running replica's upstream primary target (address, CA PEM, SNI, minimum Term)
// without restarting the process, interrupting the current stream so it reconnects immediately.
func (rc *ReplicaClient) Repoint(primaryAddr, certPEM, serverName string, minTerm uint64) error {
	if rc == nil {
		return errors.New("replica client is nil")
	}
	addr := strings.TrimSpace(primaryAddr)
	if addr == "" {
		return errors.New("primary_addr is required for repoint")
	}
	rc.connMu.Lock()
	addrChanged := rc.cfg.PrimaryAddr != addr
	rc.cfg.PrimaryAddr = addr
	if strings.TrimSpace(certPEM) != "" {
		rc.cfg.CertPEM = certPEM
	}
	trimmedSNI := strings.TrimSpace(serverName)
	if addrChanged || trimmedSNI != "" {
		rc.cfg.ServerName = trimmedSNI
	}
	if minTerm > rc.minTerm {
		rc.minTerm = minTerm
	}
	conn := rc.activeConn
	dCancel := rc.dialCancel
	rc.connMu.Unlock()

	if dCancel != nil {
		dCancel()
	}
	if conn != nil {
		_ = conn.Close()
	}
	select {
	case rc.wakeCh <- struct{}{}:
	default:
	}
	return nil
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
		const baseBackoff = 200 * time.Millisecond
		backoff := baseBackoff
		for {
			select {
			case <-rc.quit:
				return
			default:
			}
			curCfg, _ := rc.snapshotConfig()
			maxBackoff := curCfg.MaxReconnectBackoff
			if maxBackoff <= 0 {
				maxBackoff = 5 * time.Second
			}
			if maxBackoff < baseBackoff {
				maxBackoff = baseBackoff
			}

			healthy, err := rc.runOnce()
			select {
			case <-rc.quit:
				return
			default:
			}
			if healthy {
				backoff = baseBackoff
			}
			if err != nil {
				if errors.Is(err, store.ErrReplDivergence) {
					backoff = 50 * time.Millisecond
				}
				slog.Warn("Replica WAL stream disconnected, retrying...", "primary", curCfg.PrimaryAddr, "error", err, "retry_in", backoff)
			}
			wait := backoff
			if jitterMax := int64(wait / 5); jitterMax > 0 {
				wait += time.Duration(rand.Int64N(2*jitterMax) - jitterMax)
			}
			timer := time.NewTimer(wait)
			select {
			case <-timer.C:
			case <-rc.wakeCh:
				timer.Stop()
				backoff = 50 * time.Millisecond
				continue
			case <-rc.quit:
				timer.Stop()
				return
			}
			backoff *= 2
			if backoff > maxBackoff {
				backoff = maxBackoff
			}
		}
	}()
}

func (rc *ReplicaClient) dialPrimary(ctx context.Context) (net.Conn, error) {
	rc.connMu.Lock()
	cfg := rc.cfg
	rc.connMu.Unlock()

	dialCtx, dialCancel := context.WithTimeout(ctx, 10*time.Second)
	defer dialCancel()

	dialer := &net.Dialer{Timeout: 10 * time.Second}
	network := "tcp"
	addr := strings.TrimSpace(cfg.PrimaryAddr)
	if strings.HasPrefix(addr, "unix://") {
		network = "unix"
		addr = strings.TrimPrefix(addr, "unix://")
	}
	if cfg.UsePlainTCP {
		return dialer.DialContext(dialCtx, network, addr)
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
	rawConn, err := dialer.DialContext(dialCtx, network, addr)
	if err != nil {
		return nil, err
	}
	if tc, ok := rawConn.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	tlsConn := tls.Client(rawConn, tlsCfg)
	hsCtx, hsCancel := context.WithTimeout(ctx, 10*time.Second)
	defer hsCancel()
	if err := tlsConn.HandshakeContext(hsCtx); err != nil {
		_ = rawConn.Close()
		return nil, err
	}
	_ = tlsConn.SetDeadline(time.Time{})
	return tlsConn, nil
}

func (rc *ReplicaClient) runOnce() (bool, error) {
	cfg, minTerm := rc.snapshotConfig()
	dialCtx, dialCancel := context.WithCancel(context.Background())
	rc.connMu.Lock()
	select {
	case <-rc.quit:
		rc.connMu.Unlock()
		dialCancel()
		return false, nil
	default:
	}
	rc.dialCancel = dialCancel
	rc.connMu.Unlock()

	conn, err := rc.dialPrimary(dialCtx)
	dialCancel()
	rc.connMu.Lock()
	rc.dialCancel = nil
	if err != nil {
		rc.connMu.Unlock()
		return false, err
	}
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

	// 0. Negotiate mandatory Protocol v3 CmdHello to verify primary timeline Term and ClusterID before replicating.
	_ = conn.SetDeadline(time.Now().Add(replReadTimeout))
	var primaryTerm uint64
	var primaryClusterID string
	helloPayload, _ := bson.Marshal(protocol.ClientHello{
		ProtocolVersion: 3,
		ClientName:      "lunadb-replica",
		ClientVersion:   "3.3.0",
		Capabilities:    protocol.ServerCapabilitiesV3,
	})
	if err := protocol.WriteHelloCommand(conn, helloPayload); err != nil {
		return false, fmt.Errorf("failed to send HELLO to primary: %w", err)
	}
	st, msg, helloData, err := protocol.ReadResponse(conn)
	if err != nil || st != protocol.StatusOk {
		return false, fmt.Errorf("primary HELLO rejected: status=%v msg=%q err=%v", st, msg, err)
	}
	if len(helloData) > 0 {
		var sh protocol.ServerHello
		if uErr := bson.Unmarshal(helloData, &sh); uErr == nil {
			primaryTerm = sh.Term
			primaryClusterID = strings.TrimSpace(sh.ClusterID)
		}
	}

	// 1. Authenticate against primary
	_ = conn.SetDeadline(time.Now().Add(replReadTimeout))
	if err := protocol.WriteAuthenticateCommand(conn, cfg.Username, cfg.Password); err != nil {
		return false, fmt.Errorf("failed to send AUTH to primary: %w", err)
	}
	st, msg, _, err = protocol.ReadResponse(conn)
	if err != nil || st != protocol.StatusOk {
		return false, fmt.Errorf("primary AUTH rejected: status=%v msg=%q err=%v", st, msg, err)
	}

	eng := store.GetEngine()
	if eng == nil {
		return false, store.ErrEngineClosed
	}
	localTerm := eng.Term()
	if primaryTerm > 0 && (localTerm > primaryTerm || (minTerm > 0 && primaryTerm < minTerm)) {
		return false, fmt.Errorf("refusing to replicate from stale primary term %d (replica local_term=%d min_term=%d)", primaryTerm, localTerm, minTerm)
	}

	fromLSN := eng.LastLSN()
	rc.appliedLSN.Store(fromLSN)

	// Automatic timeline / cluster_id divergence resync: if primary is on a newer Term, has a different ClusterID
	// (e.g. fresh empty replica bootstrapping against a primary), or a previous stream detected a PrevCRC32C/Term mismatch,
	// force an immediate clean Checkpoint snapshot resync!
	localClusterID := strings.TrimSpace(eng.ClusterID())
	if (primaryTerm > 0 && localTerm < primaryTerm) ||
		(primaryClusterID != "" && localClusterID != primaryClusterID) ||
		rc.forceSnapshot.Swap(false) {
		slog.Warn("Timeline or cluster_id divergence detected; requesting full base snapshot resync from primary",
			"local_term", localTerm,
			"primary_term", primaryTerm,
			"local_cluster_id", localClusterID,
			"primary_cluster_id", primaryClusterID,
			"local_lsn", fromLSN,
		)
		fromLSN = protocol.ReplForceSnapshotLSN
	}

	// 2. Enter CmdReplStream mode
	_ = conn.SetDeadline(time.Now().Add(replReadTimeout))
	if err := protocol.WriteReplStreamCommand(conn, fromLSN, cfg.ReplicaID); err != nil {
		return false, fmt.Errorf("failed to send REPL_STREAM: %w", err)
	}
	st, msg, _, err = protocol.ReadResponse(conn)
	if err != nil || st != protocol.StatusOk {
		return false, fmt.Errorf("primary REPL_STREAM rejected: status=%v msg=%q err=%v", st, msg, err)
	}
	_ = conn.SetDeadline(time.Time{})
	slog.Info("Replica streaming WAL from primary", "primary", cfg.PrimaryAddr, "from_lsn", fromLSN)

	healthy := false
	cErr := rc.consumeStream(conn, func() { healthy = true })
	return healthy, cErr
}

func (rc *ReplicaClient) consumeStream(conn net.Conn, onHealthy func()) error {
	var readTimeout atomic.Int64
	readTimeout.Store(int64(replSnapshotBootstrapTimeout))
	awaitingFirstFrame := true

	br := bufio.NewReaderSize(replDynamicDeadlineReader{conn: conn, timeout: &readTimeout}, 64*1024)
	sendAck := func(lsn uint64) error {
		var ack [9]byte
		ack[0] = protocol.ReplAckApplied
		binary.LittleEndian.PutUint64(ack[1:9], lsn)
		_ = conn.SetWriteDeadline(time.Now().Add(replWriteTimeout))
		_, wErr := conn.Write(ack[:])
		return wErr
	}

	for {
		frameType, err := br.ReadByte()
		if err != nil {
			return err
		}
		if awaitingFirstFrame {
			awaitingFirstFrame = false
			if onHealthy != nil {
				onHealthy()
			}
			if frameType == protocol.ReplFrameSnapshot {
				readTimeout.Store(int64(replSnapshotChunkTimeout))
			} else {
				readTimeout.Store(int64(replReadTimeout))
			}
		}
		switch frameType {
		case protocol.ReplFrameSnapshot:
			// Refresh a per-chunk read deadline during snapshot streaming so large transfers
			// never hit a total-duration timeout while stalled links still fail cleanly.
			readTimeout.Store(int64(replSnapshotChunkTimeout))
			var hdr [16]byte
			if _, err := io.ReadFull(br, hdr[:]); err != nil {
				return err
			}
			baseLSN := binary.LittleEndian.Uint64(hdr[0:8])
			archiveLen := int64(binary.LittleEndian.Uint64(hdr[8:16]))

			eng := store.GetEngine()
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
			if rc.cfg.OnSnapshotRestored != nil {
				rc.cfg.OnSnapshotRestored(rc.appliedLSN.Load())
			}
			if rc.cm != nil {
				_ = rc.cm.InitializeFromDisk()
			}
			if rc.cfg.OnAuthInvalidated != nil {
				rc.cfg.OnAuthInvalidated()
			}
			slog.Info("Replica applied base snapshot checkpoint cleanly", "base_lsn", baseLSN)
			if err := sendAck(rc.appliedLSN.Load()); err != nil {
				return err
			}
			readTimeout.Store(int64(replReadTimeout))

		case protocol.ReplFrameRecord:
			const maxBatchRecords = 128
			const maxBatchBytes = 4 << 20
			readRecordFrame := func() (uint64, []byte, error) {
				var hdr [12]byte
				if _, err := io.ReadFull(br, hdr[:]); err != nil {
					return 0, nil, err
				}
				lsn := binary.LittleEndian.Uint64(hdr[0:8])
				recLen := binary.LittleEndian.Uint32(hdr[8:12])
				if uint64(recLen) > maxReplRecordBytes {
					return 0, nil, fmt.Errorf("replication record frame too large: %d bytes (max %d)", recLen, maxReplRecordBytes)
				}
				recBytes := make([]byte, recLen)
				if _, err := io.ReadFull(br, recBytes); err != nil {
					return 0, nil, err
				}
				return lsn, recBytes, nil
			}

			lsn, recBytes, err := readRecordFrame()
			if err != nil {
				return err
			}
			batchLSNs := make([]uint64, 1, 16)
			batchRaw := make([][]byte, 1, 16)
			batchLSNs[0] = lsn
			batchRaw[0] = recBytes
			batchBytes := len(recBytes)

			// Greedily coalesce additional ReplFrameRecord frames already buffered in br
			// (zero added latency when idle, up to 128x fewer fsyncs under primary group-commit bursts).
			for len(batchRaw) < maxBatchRecords && batchBytes < maxBatchBytes && br.Buffered() > 0 {
				peek, pErr := br.Peek(1)
				if pErr != nil || peek[0] != protocol.ReplFrameRecord {
					break
				}
				_, _ = br.ReadByte()
				nextLSN, nextRaw, rErr := readRecordFrame()
				if rErr != nil {
					return rErr
				}
				batchLSNs = append(batchLSNs, nextLSN)
				batchRaw = append(batchRaw, nextRaw)
				batchBytes += len(nextRaw)
			}

			eng := store.GetEngine()
			if eng == nil {
				return store.ErrEngineClosed
			}
			recs, err := eng.ApplyReplRecordsBatch(context.Background(), batchRaw)
			if err != nil {
				if errors.Is(err, store.ErrReplDivergence) {
					rc.forceSnapshot.Store(true)
				}
				return fmt.Errorf("failed to apply ReplRecord batch [%d..%d]: %w", batchLSNs[0], batchLSNs[len(batchLSNs)-1], err)
			}

			// Detect catalog mutations (NSMeta/MetaCatalog) and _system mutations (colID=0)
			touchedCatalog := false
			touchedSystem := false
			for _, rec := range recs {
				for _, op := range rec.Ops {
					if len(op.Key) >= 2 && op.Key[0] == storage.NSMeta && op.Key[1] == storage.MetaCatalog {
						touchedCatalog = true
					}
					if len(op.Key) >= 2 && op.Key[0] == storage.NSMeta && op.Key[1] == storage.MetaSequence {
						touchedSystem = true
					}
					if len(op.Key) >= 5 && op.Key[0] == storage.NSData {
						if binary.BigEndian.Uint32(op.Key[1:5]) == 0 {
							touchedSystem = true
						}
					}
				}
			}
			if touchedCatalog && rc.cm != nil {
				_ = rc.cm.InitializeFromDisk()
			}
			if touchedSystem && rc.cfg.OnAuthInvalidated != nil {
				rc.cfg.OnAuthInvalidated()
			}
			lastLSN := batchLSNs[len(batchLSNs)-1]
			rc.appliedLSN.Store(lastLSN)
			obs.Global.ReplRecordsApplied.Add(uint64(len(recs)))
			if err := sendAck(lastLSN); err != nil {
				return err
			}

		case protocol.ReplFrameHeartbeat:
			var lsnBuf [8]byte
			if _, err := io.ReadFull(br, lsnBuf[:]); err != nil {
				return err
			}
			rc.primaryLSN.Store(binary.LittleEndian.Uint64(lsnBuf[:]))
			rc.lastHeartbeatAt.Store(time.Now().UTC().UnixNano())
			if err := sendAck(rc.appliedLSN.Load()); err != nil {
				return err
			}

		default:
			return fmt.Errorf("unknown replication frame type 0x%02x", frameType)
		}
	}
}

// ReplicaSelfLag returns the replica's locally observed primary LSN, applied LSN, LSN delta, and heartbeat staleness in ms.
func (rc *ReplicaClient) ReplicaSelfLag() (primaryLSN, appliedLSN, lagLSN uint64, lagMs float64) {
	if rc == nil {
		return 0, 0, 0, 0
	}
	appliedLSN = rc.appliedLSN.Load()
	primaryLSN = rc.primaryLSN.Load()
	if primaryLSN > appliedLSN {
		lagLSN = primaryLSN - appliedLSN
	}
	lastHB := rc.lastHeartbeatAt.Load()
	if lagLSN > 0 && lastHB > 0 {
		diff := time.Now().UTC().UnixNano() - lastHB
		if diff > 0 {
			lagMs = float64(diff) / float64(time.Millisecond)
		}
	}
	return primaryLSN, appliedLSN, lagLSN, lagMs
}

// Close terminates the replica stream cleanly.
func (rc *ReplicaClient) Close() {
	if rc == nil {
		return
	}
	rc.stopOnce.Do(func() {
		close(rc.quit)
		rc.connMu.Lock()
		if rc.dialCancel != nil {
			rc.dialCancel()
		}
		if rc.activeConn != nil {
			_ = rc.activeConn.Close()
		}
		rc.connMu.Unlock()
	})
	rc.wg.Wait()
}
