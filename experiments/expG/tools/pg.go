// A client for the simple query protocol of PostgreSQL with no password, which
// is all two of the stores need. Values arrive as text.
package main

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"strings"
	"time"
)

type pg struct {
	addr, database string
	c              net.Conn
	r              *bufio.Reader
	// broken: the last statement got no whole reply. The next one is sent on a new
	// connection, so that it neither fails with it nor reads a late reply to it.
	broken bool
}

func dialPG(addr, database string) (*pg, error) {
	c, err := net.DialTimeout("tcp", addr, 10*time.Second)
	if err != nil {
		return nil, err
	}
	p := &pg{addr: addr, database: database, c: c, r: bufio.NewReaderSize(c, 1<<16)}
	body := binary.BigEndian.AppendUint32(nil, 3<<16)
	body = append(body, "user\x00bench\x00database\x00"+database+"\x00\x00"...)
	if _, err := c.Write(append(binary.BigEndian.AppendUint32(nil, uint32(len(body)+4)), body...)); err != nil {
		return nil, err
	}
	_, err = p.until()
	return p, err
}

// query returns the rows as column name to text; NULL is left out. n is the
// number of bytes received and wire the time from sending the statement to the
// last byte of the reply, which is read whole before any of it is taken apart.
func (p *pg) query(sql string) (rows []map[string]string, n int, wire time.Duration, err error) {
	if p.broken {
		p.c.Close()
		again, err := dialPG(p.addr, p.database)
		if err != nil {
			return nil, 0, 0, err
		}
		*p = *again
	}
	p.broken = true
	p.c.SetDeadline(time.Now().Add(15 * time.Minute))
	m := append(binary.BigEndian.AppendUint32([]byte{'Q'}, uint32(len(sql)+5)), sql...)
	start := time.Now()
	if _, err := p.c.Write(append(m, 0)); err != nil {
		return nil, 0, 0, err
	}
	reply, err := p.until()
	wire = time.Since(start)
	if err != nil {
		return nil, 0, wire, err
	}
	p.broken = false
	var names []string
	for _, x := range reply {
		b := x.body
		n += 5 + len(b)
		switch x.kind {
		case 'T':
			names = names[:0]
			count := int(binary.BigEndian.Uint16(b))
			b = b[2:]
			for range count {
				name, rest, _ := strings.Cut(string(b), "\x00")
				names = append(names, name)
				b = []byte(rest[18:])
			}
		case 'D':
			row := make(map[string]string, len(names))
			b = b[2:]
			for _, name := range names {
				l := int32(binary.BigEndian.Uint32(b))
				b = b[4:]
				if l >= 0 {
					row[name] = string(b[:l])
					b = b[l:]
				}
			}
			rows = append(rows, row)
		case 'E':
			var code, text string
			for _, f := range strings.Split(string(b), "\x00") {
				if s, ok := strings.CutPrefix(f, "C"); ok {
					code = s
				}
				if s, ok := strings.CutPrefix(f, "M"); ok {
					text = s
				}
			}
			err = fmt.Errorf("%s (code %s)", text, code)
		}
	}
	return rows, n, wire, err
}

type message struct {
	kind byte
	body []byte
}

// until reads messages up to ReadyForQuery.
func (p *pg) until() (l []message, err error) {
	for {
		var h [5]byte
		if _, err := io.ReadFull(p.r, h[:]); err != nil {
			return nil, err
		}
		b := make([]byte, binary.BigEndian.Uint32(h[1:])-4)
		if _, err := io.ReadFull(p.r, b); err != nil {
			return nil, err
		}
		if h[0] == 'R' {
			if code := binary.BigEndian.Uint32(b); code != 0 {
				return nil, fmt.Errorf("the server asks for authentication (code %d)", code)
			}
		}
		l = append(l, message{h[0], b})
		if h[0] == 'Z' {
			return l, nil
		}
	}
}
