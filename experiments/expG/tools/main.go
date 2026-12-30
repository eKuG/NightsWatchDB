// expg is the tool of experiment G: it replays generated OTLP request files
// into a store (or into a sink that only acknowledges), computes the expected
// answers from the same files, and runs and checks the queries.
package main

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"log"
	"os"
)

func main() {
	log.SetFlags(0)
	if len(os.Args) < 2 {
		log.Fatal("usage: expg replay|sink|ref|query [flags]")
	}
	cmd, args := os.Args[1], os.Args[2:]
	var err error
	switch cmd {
	case "replay":
		err = replay(args)
	case "sink":
		err = sink(args)
	case "ref":
		err = ref(args)
	case "query":
		err = query(args)
	default:
		err = fmt.Errorf("unknown command %q", cmd)
	}
	if err != nil {
		log.Fatal("expg "+cmd+": ", err)
	}
}

// frames calls f for every record of a length-prefixed request file (4 bytes of
// big-endian length, then that many bytes). The slice is f's to keep.
func frames(path string, f func([]byte) error) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	r := bufio.NewReaderSize(file, 1<<20)
	for {
		var n [4]byte
		if _, err := io.ReadFull(r, n[:]); err == io.EOF {
			return nil
		} else if err != nil {
			return err
		}
		b := make([]byte, binary.BigEndian.Uint32(n[:]))
		if _, err := io.ReadFull(r, b); err != nil {
			return err
		}
		if err := f(b); err != nil {
			return err
		}
	}
}
