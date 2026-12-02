package local2

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"syscall"
	"time"
)

// SocketName is distinct from the native control socket so a version 1 and
// version 2 supervisor can be told apart on disk.
const SocketName = "control.v2.sock"

func SocketPath(directory string) (string, error) {
	if directory == "" {
		return "", errors.New("state directory is required")
	}
	path, err := filepath.Abs(filepath.Join(directory, SocketName))
	if err != nil {
		return "", err
	}
	if len(path) > 107 {
		return "", errors.New("state directory path is too long for a Linux Unix control socket")
	}
	return path, nil
}

func listen(directory string) (*net.UnixListener, error) {
	path, err := SocketPath(directory)
	if err != nil {
		return nil, err
	}
	info, err := os.Lstat(path)
	switch {
	case errors.Is(err, os.ErrNotExist):
	case err != nil:
		return nil, err
	case info.Mode()&os.ModeSocket == 0:
		return nil, errors.New("control path exists and is not a Unix socket")
	default:
		if err := removeStale(path); err != nil {
			return nil, err
		}
	}
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		return nil, fmt.Errorf("listen on control socket: %w", err)
	}
	if err := os.Chmod(path, 0600); err != nil {
		listener.Close()
		return nil, fmt.Errorf("set control socket permissions: %w", err)
	}
	return listener, nil
}

func removeStale(path string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, "unix", path)
	switch {
	case err == nil:
		conn.Close()
		return errors.New("a server is already listening on the control socket")
	case errors.Is(err, syscall.ECONNREFUSED):
		return os.Remove(path)
	case errors.Is(err, os.ErrNotExist):
		return nil
	default:
		return fmt.Errorf("cannot verify a stale control socket: %w", err)
	}
}
