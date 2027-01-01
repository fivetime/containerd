/*
   Copyright The containerd Authors.

   Licensed under the Apache License, Version 2.0 (the "License");
   you may not use this file except in compliance with the License.
   You may obtain a copy of the License at

       http://www.apache.org/licenses/LICENSE-2.0

   Unless required by applicable law or agreed to in writing, software
   distributed under the License is distributed on an "AS IS" BASIS,
   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
   See the License for the specific language governing permissions and
   limitations under the License.
*/

package server

import (
	"context"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParsePortForwardEndpoint(t *testing.T) {
	for _, test := range []struct {
		address  string
		expected portForwardEndpoint
	}{
		{"vsock://3:1028", portForwardEndpoint{cid: 3, port: 1028}},
		{"hvsock:///run/kata/sb/root/kata.hvsock:1028", portForwardEndpoint{path: "/run/kata/sb/root/kata.hvsock", port: 1028}},
		{"hvsock:///run/kata/s:b/root/kata.hvsock:1028", portForwardEndpoint{path: "/run/kata/s:b/root/kata.hvsock", port: 1028}},
	} {
		ep, err := parsePortForwardEndpoint(test.address)
		require.NoError(t, err, test.address)
		assert.Equal(t, test.expected, ep, test.address)
	}
	for _, address := range []string{
		"",
		"/run/kata/sb/root/kata.hvsock:1028",
		"tcp://127.0.0.1:1028",
		"vsock://3",
		"vsock://3:0",
		"vsock://3:port",
		"vsock://guest:1028",
		"vsock://3:4294967296",
		"hvsock://kata.hvsock:1028",
		"hvsock:///run/kata/sb/root/kata.hvsock",
	} {
		_, err := parsePortForwardEndpoint(address)
		assert.Error(t, err, address)
	}
}

// fakePortForwardRuntime is a hypervisor's hybrid vsock socket with a runtime
// behind it, and the file that says so. It returns the file.
func fakePortForwardRuntime(t *testing.T, serve func(conn net.Conn)) string {
	// A short path: that of a socket is limited, and the test's name is long.
	dir, err := os.MkdirTemp("", "pf")
	require.NoError(t, err)
	t.Cleanup(func() { os.RemoveAll(dir) })
	socket := filepath.Join(dir, "hv.sock")
	listener, err := net.Listen("unix", socket)
	require.NoError(t, err)
	t.Cleanup(func() { listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				serve(conn)
			}()
		}
	}()
	file := filepath.Join(dir, "port-forward")
	require.NoError(t, os.WriteFile(file, []byte("hvsock://"+socket+":1028\n"), 0o600))
	return file
}

// readLine reads up to the end of a line and no further.
func readLine(conn net.Conn) string {
	var line []byte
	b := make([]byte, 1)
	for len(line) < 64 {
		if _, err := io.ReadFull(conn, b); err != nil {
			break
		}
		line = append(line, b[0])
		if b[0] == '\n' {
			break
		}
	}
	return string(line)
}

// acceptPortForward is the hypervisor connecting to the runtime's port, and
// the runtime reading the request. It returns the request.
func acceptPortForward(conn net.Conn) []byte {
	if readLine(conn) != "CONNECT 1028\n" {
		return nil
	}
	if _, err := conn.Write([]byte("OK 1073741824\n")); err != nil {
		return nil
	}
	request := make([]byte, 8)
	if _, err := io.ReadFull(conn, request); err != nil {
		return nil
	}
	return request
}

// forwardPort forwards one end of a pipe and returns the other, with where
// the result comes.
func forwardPort(t *testing.T, file string) (net.Conn, chan error) {
	client, stream := net.Pipe()
	t.Cleanup(func() { client.Close() })
	done := make(chan error, 1)
	go func() {
		done <- portForwardThroughRuntime(context.Background(), file, "sb", 8443, stream)
	}()
	return client, done
}

func waitPortForward(t *testing.T, done chan error) error {
	select {
	case err := <-done:
		return err
	case <-time.After(10 * time.Second):
		t.Fatal("the forwarding did not end")
		return nil
	}
}

func TestPortForwardThroughRuntime(t *testing.T) {
	requests := make(chan []byte, 1)
	file := fakePortForwardRuntime(t, func(conn net.Conn) {
		request := acceptPortForward(conn)
		requests <- request
		if request == nil {
			return
		}
		conn.Write([]byte{'K', 'P', 'F', portForwardConnected})
		io.Copy(conn, conn)
	})
	client, done := forwardPort(t, file)

	_, err := client.Write([]byte("ping"))
	require.NoError(t, err)
	echoed := make([]byte, 4)
	_, err = io.ReadFull(client, echoed)
	require.NoError(t, err)
	assert.Equal(t, "ping", string(echoed))
	// 8443 is 0x20fb.
	assert.Equal(t, []byte{'K', 'P', 'F', '1', 0x20, 0xfb, 0, 0}, <-requests)

	client.Close()
	assert.NoError(t, waitPortForward(t, done))
}

func TestPortForwardThroughRuntimeFails(t *testing.T) {
	answer := func(answer string) func(net.Conn) {
		return func(conn net.Conn) {
			if acceptPortForward(conn) != nil {
				conn.Write([]byte(answer))
				// The runtime's side stays open: the answer alone ends it.
				io.Copy(io.Discard, conn)
			}
		}
	}
	// The hypervisor takes the request and closes, as for a port of the VM
	// on which nothing listens.
	noPort := func(conn net.Conn) {
		readLine(conn)
	}
	noLine := func(conn net.Conn) {
		conn.Write(make([]byte, 4096))
		io.Copy(io.Discard, conn)
	}
	for desc, test := range map[string]struct {
		serve    func(net.Conn)
		expected string
	}{
		"the port of the pod is closed": {
			serve:    answer("KPF\x02"),
			expected: "failed to connect to localhost:8443 inside the pod",
		},
		"the pod forwards too many connections": {
			serve:    answer("KPF\x03"),
			expected: "as many connections as it may",
		},
		"the runtime answers an unknown status": {
			serve:    answer("KPF\xff"),
			expected: "the runtime answered status 255",
		},
		"the runtime answers something else": {
			serve:    answer("HTTP/1.1 400 Bad Request\r\n\r\n"),
			expected: `the runtime answered "HTTP"`,
		},
		"the hypervisor does not connect": {
			serve:    noPort,
			expected: "the hypervisor did not connect to port 1028",
		},
		"the hypervisor answers no line": {
			serve:    noLine,
			expected: "the hypervisor answered",
		},
	} {
		t.Run(desc, func(t *testing.T) {
			client, done := forwardPort(t, fakePortForwardRuntime(t, test.serve))
			err := waitPortForward(t, done)
			require.Error(t, err)
			assert.Contains(t, err.Error(), test.expected)
			// The stream of the client is closed with it.
			_, err = client.Read(make([]byte, 1))
			assert.ErrorIs(t, err, io.EOF)
		})
	}
}

func TestPortForwardThroughRuntimeThatDoesNotAnswer(t *testing.T) {
	timeout := portForwardHandshakeTimeout
	portForwardHandshakeTimeout = 200 * time.Millisecond
	t.Cleanup(func() { portForwardHandshakeTimeout = timeout })

	file := fakePortForwardRuntime(t, func(conn net.Conn) {
		acceptPortForward(conn)
		io.Copy(io.Discard, conn)
	})
	_, done := forwardPort(t, file)
	err := waitPortForward(t, done)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "the runtime did not answer for port 8443")
}

// A runtime that does not forward ports writes no file: the pod of a shim
// that is older than this option fails at once, and says why.
func TestPortForwardThroughRuntimeThatDoesNotForward(t *testing.T) {
	file := filepath.Join(t.TempDir(), "port-forward")
	_, done := forwardPort(t, file)
	err := waitPortForward(t, done)
	require.Error(t, err)
	assert.Contains(t, err.Error(), `the runtime of sandbox "sb" does not forward ports`)

	require.NoError(t, os.WriteFile(file, make([]byte, 2*portForwardEndpointMaxSize), 0o600))
	_, done = forwardPort(t, file)
	err = waitPortForward(t, done)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "is longer than an address")
}
