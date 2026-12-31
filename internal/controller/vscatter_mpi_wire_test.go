package controller

import (
	"context"
	"crypto/sha256"
	"fmt"
	"net"
	"os"
	"testing"
	"time"
)

func TestP3E1Peer(t *testing.T) {
	for _, test := range []string{"ok", "no_reply", "stale_reply", "permission", "wrong_uid", "cancel", "no_deadline"} {
		t.Run(test, func(t *testing.T) {
			dir, err := os.MkdirTemp("/tmp", "mpi1-")
			if err != nil {
				t.Fatal(err)
			}
			defer os.RemoveAll(dir)
			path := dir + "/s"
			l, err := net.ListenUnix("unixpacket", &net.UnixAddr{Name: path, Net: "unixpacket"})
			if err != nil {
				t.Fatal(err)
			}
			defer l.Close()
			if err := os.Chmod(path, 0600); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			uid := uint32(os.Getuid())
			if test == "permission" {
				if err := os.Chmod(path, 0660); err != nil {
					t.Fatal(err)
				}
			}
			if test == "wrong_uid" {
				uid++
			}
			if test == "no_deadline" {
				ctx = context.Background()
			}
			done := make(chan bool, 1)
			if test == "permission" || test == "wrong_uid" || test == "no_deadline" {
				done <- true
			} else {
				go func() {
					c, err := l.AcceptUnix()
					if err != nil {
						done <- false
						return
					}
					defer c.Close()
					c.SetDeadline(time.Now().Add(3 * time.Second))
					var buf [4096]byte
					n, err := c.Read(buf[:])
					if err != nil || n == 0 {
						done <- false
						return
					}
					switch test {
					case "cancel":
						cancel()
						_, err = c.Read(buf[:])
						done <- err != nil
						return
					case "no_reply":
						done <- true
						return
					case "stale_reply":
						buf[0] ^= 1
					}
					_, err = fmt.Fprintf(c, "MPI1 OK %x", sha256.Sum256(buf[:n]))
					done <- err == nil
				}()
			}
			want := mpiUnknown
			if test == "ok" {
				want = mpiOK
			}
			if got := mpiExchange(ctx, path, uid, mpiRequest{Session: 23}); got != want {
				t.Fatalf("wrong receipt %s", got)
			}
			select {
			case ok := <-done:
				if !ok {
					t.Fatal("peer failed")
				}
			case <-time.After(4 * time.Second):
				t.Fatal("peer blocked")
			}
		})
	}
}

func TestP3E1Packet(t *testing.T) {
	for _, kind := range []string{"verified", "rank73", "stale73", "wrong_rank", "wrong_code", "trailing", "foreign", "partial", "closed", "cancelled", "oversized"} {
		t.Run(kind, func(t *testing.T) {
			a, b := net.Pipe()
			defer a.Close()
			defer b.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			req := mpiRequest{Allocation: "group", ClaimRV: "234", Session: 123}
			if kind == "oversized" {
				req.Job = string(make([]byte, 4097))
			}
			go func() {
				defer b.Close()
				var buf [4096]byte
				n, err := b.Read(buf[:])
				if err != nil {
					return
				}
				switch kind {
				case "rank73", "stale73", "wrong_rank", "wrong_code", "trailing":
					if kind == "stale73" {
						buf[1] ^= 1
					}
					rank, code, suffix := 1, 73, ""
					if kind == "wrong_rank" {
						rank = 0
					}
					if kind == "wrong_code" {
						code = 74
					}
					if kind == "trailing" {
						suffix = "!"
					}
					fmt.Fprintf(b, "MPI1 FAIL %d %d %x%s", rank, code, sha256.Sum256(buf[:n]), suffix)
					return
				case "cancelled":
					cancel()
					return
				case "closed":
					return
				case "foreign":
					buf[1] ^= 1
				case "partial":
					b.Write([]byte("MPI1 OK"))
					return
				}
				fmt.Fprintf(b, "MPI1 OK %x", sha256.Sum256(buf[:n]))
			}()
			want := mpiUnknown
			if kind == "rank73" {
				want = mpiRank73
			}
			if kind == "verified" {
				want = mpiOK
			}
			if got := mpiPacket(ctx, a, req); got != want {
				t.Fatal(got)
			}
		})
	}
}
