package claude

import (
	"bufio"
	"context"
	"errors"
	"net"
	"os"
	"testing"
	"time"
)

func listen(t *testing.T) (string, Listener) {
	t.Helper()
	t.Setenv("XDG_RUNTIME_DIR", "")
	// Not t.TempDir: a Unix socket's path is limited to about 100 bytes.
	dir, err := os.MkdirTemp("", "cc")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	path := ReceiptPath(dir)
	ln, err := Listen(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	return path, ln
}

func TestSocketCarriesLinesBothWays(t *testing.T) {
	path, ln := listen(t)
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				line, _ := bufio.NewReader(conn).ReadString('\n')
				conn.Write([]byte("got " + line))
			}()
		}
	}()
	// More than one at a time, the first opened answered last.
	var conns []Conn
	for range 3 {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		c, err := Dial(ctx, path)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		c.SetDeadline(time.Now().Add(5 * time.Second))
		conns = append([]Conn{c}, conns...)
	}
	for _, c := range conns {
		if _, err := c.Write([]byte("hi\n")); err != nil {
			t.Fatal(err)
		}
		if got, err := bufio.NewReader(c).ReadString('\n'); got != "got hi\n" {
			t.Fatalf("read %q, %v", got, err)
		}
	}
}

func TestSocketReadTakesADeadline(t *testing.T) {
	path, ln := listen(t)
	go ln.Accept()
	c, err := Dial(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	c.SetDeadline(time.Now().Add(50 * time.Millisecond))
	if _, err := c.Read(make([]byte, 1)); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("read past the deadline: %v", err)
	}
}

func TestCloseEndsAccept(t *testing.T) {
	path, ln := listen(t)
	done := make(chan error, 1)
	go func() {
		_, err := ln.Accept()
		done <- err
	}()
	time.Sleep(50 * time.Millisecond)
	ln.Close()
	select {
	case err := <-done:
		if !errors.Is(err, net.ErrClosed) {
			t.Errorf("Accept after Close: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Close left Accept waiting")
	}
	if c, err := Dial(context.Background(), path); err == nil {
		c.Close()
		t.Error("a closed socket still takes connections")
	}
}
