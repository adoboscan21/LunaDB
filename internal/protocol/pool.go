package protocol

import "sync"

const (
	maxPooledWireBufCap = 256 * 1024 // 256 KiB retention cap prevents heap inflation on outlier frames
	maxPooledReadBufCap = 64 * 1024  // 64 KiB retention cap for length-prefixed string/frame reads
)

var wireBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, 4096)
		return &b
	},
}

var readBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, 1024)
		return &b
	},
}

func acquireWireBuf(minCap int) *[]byte {
	bp := wireBufPool.Get().(*[]byte)
	b := *bp
	if cap(b) < minCap {
		b = make([]byte, 0, minCap)
	} else {
		b = b[:0]
	}
	*bp = b
	return bp
}

func releaseWireBuf(bp *[]byte) {
	if bp == nil {
		return
	}
	if cap(*bp) > maxPooledWireBufCap {
		return
	}
	*bp = (*bp)[:0]
	wireBufPool.Put(bp)
}

func acquireReadBuf(size int) *[]byte {
	bp := readBufPool.Get().(*[]byte)
	b := *bp
	if cap(b) < size {
		b = make([]byte, size)
	} else {
		b = b[:size]
	}
	*bp = b
	return bp
}

func releaseReadBuf(bp *[]byte) {
	if bp == nil {
		return
	}
	if cap(*bp) > maxPooledReadBufCap {
		return
	}
	*bp = (*bp)[:0]
	readBufPool.Put(bp)
}
