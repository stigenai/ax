// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package substratetest

import (
	"bufio"
	"io"
	"net"
	"net/http"
	"sync/atomic"
	"testing"
)

// RefuseStreams serves l as a peer that accepts the first ok requests and
// refuses the rest. It refuses an HTTP/2 stream with REFUSED_STREAM, which a
// client can send again by itself. It refuses an HTTP/1.1 request by closing
// the connection. It returns the count of requests received.
func RefuseStreams(t testing.TB, l net.Listener, ok int32) *atomic.Int32 {
	t.Cleanup(func() { _ = l.Close() })
	got := new(atomic.Int32)
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go refuseStreams(c, ok, got)
		}
	}()
	return got
}

func refuseStreams(c net.Conn, ok int32, got *atomic.Int32) {
	defer func() { _ = c.Close() }()
	br := bufio.NewReader(c)
	start, err := br.Peek(3)
	if err != nil {
		return
	}
	if string(start) != "PRI" {
		req, err := http.ReadRequest(br)
		if err != nil {
			return
		}
		_, _ = io.Copy(io.Discard, req.Body)
		if got.Add(1) <= ok {
			_, _ = io.WriteString(c, "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
		}
		return
	}
	// Skip the client preface, and send an empty SETTINGS frame.
	if _, err := br.Discard(24); err != nil {
		return
	}
	_, _ = c.Write([]byte{0, 0, 0, 4, 0, 0, 0, 0, 0})
	for {
		var h [9]byte // length (3), type, flags, stream (4)
		if _, err := io.ReadFull(br, h[:]); err != nil {
			return
		}
		if _, err := br.Discard(int(h[0])<<16 | int(h[1])<<8 | int(h[2])); err != nil {
			return
		}
		if h[3] != 1 { // HEADERS
			continue
		}
		if got.Add(1) <= ok {
			// HEADERS that ends the stream: ":status: 200".
			_, _ = c.Write([]byte{0, 0, 1, 1, 5, h[5], h[6], h[7], h[8], 0x88})
		} else {
			// RST_STREAM with REFUSED_STREAM.
			_, _ = c.Write([]byte{0, 0, 4, 3, 0, h[5], h[6], h[7], h[8], 0, 0, 0, 7})
		}
	}
}
