// Package runtime2 launches and observes version 2 supervised children.
// Process identity inspection is domain-independent and reused from the
// native runtime; the launch record, log keys and child environment carry the
// fully qualified domain ref instead of a bare service name.
package runtime2

import (
	"errors"
	"slices"
	"sync"

	"procanchorage/graph2"
)

const (
	LogBytes     = 16 << 10
	LogRetention = 48
)

type LogKey struct {
	Service    graph2.Ref `json:"service"`
	Generation uint64     `json:"generation"`
}

type LogPage struct {
	LogKey
	First uint64 `json:"first"`
	Next  uint64 `json:"next"`
	Lost  bool   `json:"lost"`
	Data  []byte `json:"data"`
}

type LogBuffer struct {
	mu    sync.Mutex
	key   LogKey
	data  []byte
	start uint64
	next  uint64
}

func (log *LogBuffer) Write(data []byte) (int, error) {
	log.mu.Lock()
	defer log.mu.Unlock()
	length := len(data)
	log.next += uint64(length)
	if length >= LogBytes {
		log.data = append(log.data[:0], data[length-LogBytes:]...)
	} else {
		over := max(0, len(log.data)+length-LogBytes)
		log.data = append(log.data[:copy(log.data, log.data[over:])], data...)
	}
	log.start = log.next - uint64(len(log.data))
	return length, nil
}

func (log *LogBuffer) Page(after uint64) LogPage {
	log.mu.Lock()
	defer log.mu.Unlock()
	offset := min(max(after, log.start), log.next)
	page := LogPage{
		LogKey: log.key, First: log.start, Next: log.next, Lost: after < log.start,
		Data: slices.Clone(log.data[offset-log.start:]),
	}
	if page.Data == nil {
		page.Data = []byte{}
	}
	return page
}

type Logs struct {
	byGen map[uint64]*LogBuffer
	order []uint64
}

func NewLogs() *Logs { return &Logs{byGen: make(map[uint64]*LogBuffer)} }

func (logs *Logs) Allocate(ref graph2.Ref, generation uint64) *LogBuffer {
	buffer := &LogBuffer{key: LogKey{Service: ref, Generation: generation}}
	logs.byGen[generation] = buffer
	logs.order = append(logs.order, generation)
	return buffer
}

func (logs *Logs) Prune(active map[uint64]bool) {
	excess := len(logs.order) - LogRetention
	if excess <= 0 {
		return
	}
	logs.order = slices.DeleteFunc(logs.order, func(generation uint64) bool {
		if !active[generation] && excess > 0 {
			delete(logs.byGen, generation)
			excess--
			return true
		}
		return false
	})
}

var ErrNoLog = errors.New("no child output buffer for that service generation")

func (logs *Logs) Page(ref graph2.Ref, generation, after uint64) (LogPage, error) {
	if generation == 0 {
		for i := len(logs.order) - 1; i >= 0; i-- {
			entry := logs.byGen[logs.order[i]]
			if entry.key.Service == ref {
				return entry.Page(after), nil
			}
		}
	} else if entry := logs.byGen[generation]; entry != nil && entry.key.Service == ref {
		return entry.Page(after), nil
	}
	return LogPage{}, ErrNoLog
}
