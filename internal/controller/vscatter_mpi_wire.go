package controller

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"syscall"
)

// One local SOCK_SEQPACKET request. No command, environment or credential
// comes from a Pod. The one-shot adapter must independently check every pin.
type mpiPeer struct {
	Name, UID, RV, Worker, NodeUID, IP, Container string
}
type mpiRequest struct {
	Allocation, ClaimRV, Job string
	Session                  int
	Pair                     [2]mpiPeer
	Layout                   string `json:",omitempty"`
}

const (
	mpiLayout4 = "vscatter-2x2x1"
	mpiOK4     = "MPI 4 ranks verified, exit 0"
	mpiRank73  = "MPI rank 1 failed, exit 73"
	mpiUnknown = "MPI outcome unknown"
	mpiOK      = "MPI 2 ranks verified, exit 0"
)

func mpiSend(ctx context.Context, r mpiRequest) string {
	return mpiExchange(ctx, r.socketPath(), 0, r)
}

// A legacy one-shot adapter must never receive a four-rank request.
func (r mpiRequest) socketPath() string {
	switch r.Layout {
	case "":
		return "/run/pbs-next-mpi/" + r.Allocation + ".sock"
	case mpiLayout4:
		return "/run/pbs-next-mpi/" + r.Allocation + "-4.sock"
	default:
		return ""
	}
}

func mpiExchange(ctx context.Context, path string, wantUID uint32, r mpiRequest) string {
	until, ok := ctx.Deadline()
	if !ok || ctx.Err() != nil {
		return mpiUnknown
	}
	dir, err := os.Lstat(filepath.Dir(path))
	if err != nil || !dir.IsDir() || dir.Mode().Perm() != 0700 || dir.Sys().(*syscall.Stat_t).Uid != wantUID {
		return mpiUnknown
	}
	s, err := os.Lstat(path)
	if err != nil || s.Mode()&os.ModeSocket == 0 || s.Mode().Perm() != 0600 || s.Sys().(*syscall.Stat_t).Uid != wantUID {
		return mpiUnknown
	}
	raw, err := (&net.Dialer{}).DialContext(ctx, "unixpacket", path)
	if err != nil {
		return mpiUnknown
	}
	defer raw.Close()
	c := raw.(*net.UnixConn)
	fd, err := c.SyscallConn()
	if err != nil {
		return mpiUnknown
	}
	var cred *syscall.Ucred
	if fd.Control(func(f uintptr) { cred, _ = syscall.GetsockoptUcred(int(f), syscall.SOL_SOCKET, syscall.SO_PEERCRED) }) != nil ||
		cred == nil || cred.Uid != wantUID || c.SetDeadline(until) != nil {
		return mpiUnknown
	}
	return mpiPacket(ctx, c, r)
}

func mpiPacket(ctx context.Context, c net.Conn, r mpiRequest) string {
	stop := context.AfterFunc(ctx, func() { c.Close() })
	defer stop()
	if r.Layout != "" && r.Layout != mpiLayout4 {
		return mpiUnknown
	}
	body, err := json.Marshal(r)
	if err != nil || len(body) > 4096 || ctx.Err() != nil {
		return mpiUnknown
	}
	if n, err := c.Write(body); err != nil || n != len(body) {
		return mpiUnknown
	}
	// Responses are bound to the entire immutable launch request.
	var buf [96]byte
	n, err := c.Read(buf[:])
	if err != nil || ctx.Err() != nil || n == len(buf) {
		return mpiUnknown
	}
	// Accept only complete frames for the selected layout and this request.
	// Neither EOF nor an exec transport error is a rank exit.
	const size = sha256.Size * 2
	if n <= size {
		return mpiUnknown
	}
	var outcome string
	switch string(buf[:n-size]) {
	case "MPI2 OK 4 ":
		if r.Layout != mpiLayout4 {
			return mpiUnknown
		}
		outcome = mpiOK4
	case "MPI1 OK ":
		if r.Layout != "" {
			return mpiUnknown
		}
		outcome = mpiOK
	case "MPI1 FAIL 1 73 ":
		if r.Layout != "" {
			return mpiUnknown
		}
		outcome = mpiRank73
	default:
		return mpiUnknown
	}
	sum := sha256.Sum256(body)
	var digest [size]byte
	hex.Encode(digest[:], sum[:])
	if string(buf[n-size:n]) != string(digest[:]) {
		return mpiUnknown
	}
	return outcome
}
