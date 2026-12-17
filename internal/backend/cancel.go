package backend

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"time"
)

// cancelRequestCode is the protocol version a CancelRequest carries in place
// of a real one.
const cancelRequestCode = 80877102

// CancelKey returns the process id and secret key the server sent in
// BackendKeyData, which a CancelRequest for this connection has to carry.
func (c *Conn) CancelKey() (pid, key uint32) { return c.pid, c.key }

// Cancel asks the server at addr to cancel whatever the backend process pid
// is running, the way libpq does: it opens a new connection (over TLS when
// backend_tls says so), sends a CancelRequest and waits for the server to
// close the connection. Postgres closes it once it has signalled the backend,
// or decided not to, and never answers.
//
// ctx bounds the whole exchange. pending reports whether the request might
// still land: it went out (or may have) and the server never closed the
// connection to say it was done. It's false on success, and when the dial
// failed so nothing was sent.
func (d *Dialer) Cancel(ctx context.Context, addr string, pid, key uint32) (pending bool, err error) {
	conn, err := d.Connect(ctx, addr)
	if err != nil {
		return false, err
	}
	defer func() { _ = conn.Close() }()
	// Connect left ctx's deadline on conn. This covers a ctx that's
	// cancelled before then.
	stop := context.AfterFunc(ctx, func() { _ = conn.SetDeadline(time.Now()) })
	defer stop()

	var req [16]byte
	binary.BigEndian.PutUint32(req[0:4], 16)
	binary.BigEndian.PutUint32(req[4:8], cancelRequestCode)
	binary.BigEndian.PutUint32(req[8:12], pid)
	binary.BigEndian.PutUint32(req[12:16], key)
	if _, err := conn.Write(req[:]); err != nil {
		return true, fmt.Errorf("backend: send CancelRequest to %s: %w", addr, err)
	}

	// The server sends nothing back. Anything other than a timeout means it
	// closed the connection (EOF, or a reset), so it's done with the request.
	_, err = io.Copy(io.Discard, conn)
	if errors.Is(err, os.ErrDeadlineExceeded) {
		if cerr := ctx.Err(); cerr != nil {
			err = cerr
		}
		return true, fmt.Errorf("backend: %s didn't close the cancel connection: %w", addr, err)
	}
	return false, nil
}
