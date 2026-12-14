package cdc

import (
	"fmt"
	"strconv"
	"strings"
)

// TailOpIdx marks a resume token positioned after all operations of a given LSN
// (used for initial stream handshake tokens and periodic heartbeat advancements).
const TailOpIdx uint16 = 0xFFFF

// ResumeToken represents a parsed deterministic LunaDB Change Stream coordinate:
// "v1:<cluster12>:<term16hex>:<lsn16hex>:<op_idx4hex>".
type ResumeToken struct {
	Version       string
	ClusterPrefix string
	Term          uint64
	LSN           uint64
	OpIdx         uint16
}

// ClusterIDPrefix derives the canonical 12-character lowercase alphanumeric prefix of clusterID.
func ClusterIDPrefix(clusterID string) string {
	var b strings.Builder
	b.Grow(12)
	for i := 0; i < len(clusterID) && b.Len() < 12; i++ {
		ch := clusterID[i]
		switch {
		case ch >= '0' && ch <= '9':
			b.WriteByte(ch)
		case ch >= 'a' && ch <= 'z':
			b.WriteByte(ch)
		case ch >= 'A' && ch <= 'Z':
			b.WriteByte(ch + ('a' - 'A'))
		}
	}
	for b.Len() < 12 {
		b.WriteByte('0')
	}
	return b.String()
}

// FormatResumeToken builds "v1:<cluster12>:<term16hex>:<lsn16hex>:<op_idx4hex>".
func FormatResumeToken(clusterID string, term, lsn uint64, opIdx uint16) string {
	if term == 0 {
		term = 1
	}
	return fmt.Sprintf("v1:%s:%016x:%016x:%04x", ClusterIDPrefix(clusterID), term, lsn, opIdx)
}

// ParseResumeToken validates and parses a Change Stream resume token.
func ParseResumeToken(raw string) (ResumeToken, error) {
	parts := strings.Split(strings.TrimSpace(raw), ":")
	if len(parts) != 5 || parts[0] != "v1" {
		return ResumeToken{}, fmt.Errorf("invalid resume_token format (expected v1:<cluster12>:<term16hex>:<lsn16hex>:<op4hex>)")
	}
	if len(parts[1]) != 12 {
		return ResumeToken{}, fmt.Errorf("invalid resume_token cluster prefix length (%d != 12)", len(parts[1]))
	}
	for i := 0; i < 12; i++ {
		c := parts[1][i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'z')) {
			return ResumeToken{}, fmt.Errorf("invalid resume_token cluster prefix character")
		}
	}
	if len(parts[2]) != 16 || len(parts[3]) != 16 || len(parts[4]) != 4 {
		return ResumeToken{}, fmt.Errorf("invalid resume_token hex segment widths")
	}
	term, err := strconv.ParseUint(parts[2], 16, 64)
	if err != nil || term == 0 {
		return ResumeToken{}, fmt.Errorf("invalid resume_token term")
	}
	lsn, err := strconv.ParseUint(parts[3], 16, 64)
	if err != nil {
		return ResumeToken{}, fmt.Errorf("invalid resume_token lsn")
	}
	opIdx64, err := strconv.ParseUint(parts[4], 16, 16)
	if err != nil {
		return ResumeToken{}, fmt.Errorf("invalid resume_token op_idx")
	}
	return ResumeToken{
		Version:       "v1",
		ClusterPrefix: parts[1],
		Term:          term,
		LSN:           lsn,
		OpIdx:         uint16(opIdx64),
	}, nil
}
