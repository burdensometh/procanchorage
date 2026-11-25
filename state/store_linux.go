package state

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"syscall"

	"procanchorage/graph/jsondoc"
)

const (
	Filename     = "state.v1.json"
	MaxStateSize = 24 << 20
)

var ErrLocked = errors.New("another supervisor is writing this state directory")
var ErrClosed = errors.New("state writer is closed")

type Store struct {
	directory string
	lock      *os.File
	snapshot  Snapshot
}

func OpenWriter(directory string) (*Store, error) {
	path, err := filepath.Abs(directory)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(path, 0700); err != nil {
		return nil, fmt.Errorf("create state directory: %w", err)
	}
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return nil, errors.New("state directory must be a private directory (mode 0700)")
	}
	lock, err := os.OpenFile(filepath.Join(path, ".writer.lock"), os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0600)
	if err != nil {
		return nil, fmt.Errorf("open state writer lock: %w", err)
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		lock.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, ErrLocked
		}
		return nil, fmt.Errorf("lock state writer: %w", err)
	}
	snapshot, err := Read(path)
	if errors.Is(err, os.ErrNotExist) {
		snapshot, err = Empty(), nil
	}
	if err != nil {
		lock.Close()
		return nil, err
	}
	return &Store{directory: path, lock: lock, snapshot: snapshot}, nil
}

func (store *Store) Close() error {
	if store.lock == nil {
		return nil
	}
	lock := store.lock
	store.lock = nil
	return lock.Close()
}

func (store *Store) Snapshot() Snapshot { return store.snapshot.Clone() }

func (store *Store) Save(next Snapshot) error {
	if store.lock == nil {
		return ErrClosed
	}
	if err := next.Validate(); err != nil {
		return fmt.Errorf("state invariant: %w", err)
	}
	installed, err := saveAtomic(store.directory, next)
	if installed {
		store.snapshot = next.Clone()
	}
	return err
}

func Read(directory string) (Snapshot, error) {
	file, err := os.OpenFile(filepath.Join(directory, Filename), os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return Snapshot{}, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return Snapshot{}, err
	}
	if !info.Mode().IsRegular() || info.Size() > MaxStateSize {
		return Snapshot{}, errors.New("state file must be regular and within its size limit")
	}
	return Decode(file)
}

func Decode(reader io.Reader) (Snapshot, error) {
	var snapshot Snapshot
	if err := jsondoc.Decode(reader, MaxStateSize, &snapshot); err != nil {
		return Snapshot{}, fmt.Errorf("decode v1 state: %w", err)
	}
	if err := snapshot.Validate(); err != nil {
		return Snapshot{}, fmt.Errorf("validate v1 state: %w", err)
	}
	return snapshot, nil
}

func saveAtomic(directory string, snapshot Snapshot) (bool, error) {
	temp, err := os.CreateTemp(directory, ".state-v1-*")
	if err != nil {
		return false, fmt.Errorf("prepare state file: %w", err)
	}
	defer os.Remove(temp.Name())
	buffer := bufio.NewWriterSize(temp, 64<<10)
	encoder := json.NewEncoder(buffer)
	encoder.SetIndent("", "  ")
	writeErr := encoder.Encode(snapshot)
	if writeErr == nil {
		writeErr = buffer.Flush()
	}
	if writeErr == nil {
		info, err := temp.Stat()
		switch {
		case err != nil:
			writeErr = err
		case info.Size() > MaxStateSize:
			writeErr = errors.New("v1 state exceeds size limit")
		default:
			writeErr = temp.Sync()
		}
	}
	if err := errors.Join(writeErr, temp.Close()); err != nil {
		return false, fmt.Errorf("write state file: %w", err)
	}
	dir, err := os.Open(directory)
	if err != nil {
		return false, fmt.Errorf("open state directory for sync: %w", err)
	}
	defer dir.Close()
	if err := os.Rename(temp.Name(), filepath.Join(directory, Filename)); err != nil {
		return false, fmt.Errorf("replace state file: %w", err)
	}
	if err := dir.Sync(); err != nil {
		return true, fmt.Errorf("state replaced but directory sync failed: %w", err)
	}
	return true, nil
}
