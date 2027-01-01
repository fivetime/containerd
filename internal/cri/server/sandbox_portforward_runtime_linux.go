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
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/containerd/log"
	"github.com/mdlayher/vsock"
)

// A runtime whose pods run in a VM forwards a port itself: it listens on a
// vsock port of the VM, and says where in a file. containerd connects there
// once for each forwarded connection, and names the port of the pod:
//
//	containerd: "KPF1", the port in network byte order, two bytes of zero
//	runtime:    "KPF", a status
//
// The bytes of the connection follow a status of zero. What the runtime
// answers comes out of a VM, and is not trusted: it is read with a length and
// a time limit.

const (
	portForwardSchemeVsock       = "vsock://"
	portForwardSchemeHybridVsock = "hvsock://"

	// portForwardEndpointMaxSize is more than any address the runtime writes.
	portForwardEndpointMaxSize = 4096
	// hybridVsockAckMaxSize is more than "OK <port>\n" of the hypervisor.
	hybridVsockAckMaxSize = 32

	portForwardConnected  = 0
	portForwardBadRequest = 1
	portForwardRefused    = 2
	portForwardBusy       = 3
)

// portForwardHandshakeTimeout is for the runtime to take the connection and
// to answer. A test shortens it.
var portForwardHandshakeTimeout = 10 * time.Second

// portForwardEndpoint is where a runtime forwards the ports of a sandbox.
type portForwardEndpoint struct {
	// cid is the VM, for a vsock.
	cid uint32
	// path is the hypervisor's socket, for a hybrid vsock.
	path string
	port uint32
}

func parsePortForwardEndpoint(address string) (portForwardEndpoint, error) {
	var (
		ep   portForwardEndpoint
		rest string
	)
	hybrid := strings.HasPrefix(address, portForwardSchemeHybridVsock)
	switch {
	case hybrid:
		rest = strings.TrimPrefix(address, portForwardSchemeHybridVsock)
	case strings.HasPrefix(address, portForwardSchemeVsock):
		rest = strings.TrimPrefix(address, portForwardSchemeVsock)
	default:
		return ep, fmt.Errorf("%q is neither a vsock nor a hybrid vsock address", address)
	}
	at := strings.LastIndex(rest, ":")
	if at < 0 {
		return ep, fmt.Errorf("%q has no port", address)
	}
	port, err := strconv.ParseUint(rest[at+1:], 10, 32)
	if err != nil || port == 0 {
		return ep, fmt.Errorf("%q has no valid port", address)
	}
	ep.port = uint32(port)
	if hybrid {
		ep.path = rest[:at]
		if !strings.HasPrefix(ep.path, "/") {
			return ep, fmt.Errorf("%q has no absolute path", address)
		}
		return ep, nil
	}
	cid, err := strconv.ParseUint(rest[:at], 10, 32)
	if err != nil {
		return ep, fmt.Errorf("%q has no valid context ID", address)
	}
	ep.cid = uint32(cid)
	return ep, nil
}

// readPortForwardEndpoint reads where the runtime of a sandbox forwards ports.
func readPortForwardEndpoint(file, id string) (portForwardEndpoint, error) {
	f, err := os.Open(file)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return portForwardEndpoint{}, fmt.Errorf("the runtime of sandbox %q does not forward ports: it wrote no %s", id, file)
		}
		return portForwardEndpoint{}, err
	}
	defer f.Close()
	address, err := io.ReadAll(io.LimitReader(f, portForwardEndpointMaxSize+1))
	if err != nil {
		return portForwardEndpoint{}, err
	}
	if len(address) > portForwardEndpointMaxSize {
		return portForwardEndpoint{}, fmt.Errorf("%s is longer than an address", file)
	}
	return parsePortForwardEndpoint(strings.TrimSpace(string(address)))
}

// dial connects to the runtime's port. The connection has a deadline, which
// the caller lifts once the runtime has answered.
func (ep portForwardEndpoint) dial(ctx context.Context) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(ctx, portForwardHandshakeTimeout)
	defer cancel()
	deadline := time.Now().Add(portForwardHandshakeTimeout)

	if ep.path == "" {
		conn, err := vsock.DialContext(ctx, ep.cid, ep.port, nil)
		if err != nil {
			return nil, err
		}
		if err := conn.SetDeadline(deadline); err != nil {
			conn.Close()
			return nil, err
		}
		return conn, nil
	}

	// The hypervisor listens on a socket of the host, and connects to the port
	// of the VM that the first line names.
	conn, err := (&net.Dialer{}).DialContext(ctx, "unix", ep.path)
	if err != nil {
		return nil, err
	}
	if err := conn.SetDeadline(deadline); err != nil {
		conn.Close()
		return nil, err
	}
	if _, err := fmt.Fprintf(conn, "CONNECT %d\n", ep.port); err != nil {
		conn.Close()
		return nil, fmt.Errorf("failed to ask the hypervisor for port %d: %w", ep.port, err)
	}
	// One byte at a time: what follows the line is the runtime's.
	ack := make([]byte, 0, hybridVsockAckMaxSize)
	b := make([]byte, 1)
	for len(ack) == 0 || ack[len(ack)-1] != '\n' {
		if len(ack) == hybridVsockAckMaxSize {
			conn.Close()
			return nil, fmt.Errorf("the hypervisor answered %q for port %d", ack, ep.port)
		}
		if _, err := io.ReadFull(conn, b); err != nil {
			conn.Close()
			return nil, fmt.Errorf("the hypervisor did not connect to port %d: %w", ep.port, err)
		}
		ack = append(ack, b[0])
	}
	if !strings.HasPrefix(string(ack), "OK ") {
		conn.Close()
		return nil, fmt.Errorf("the hypervisor answered %q for port %d", ack, ep.port)
	}
	return conn, nil
}

// requestPortForward asks the runtime for a port of the pod.
func requestPortForward(conn net.Conn, port int32) error {
	request := []byte{'K', 'P', 'F', '1', byte(port >> 8), byte(port), 0, 0}
	if _, err := conn.Write(request); err != nil {
		return fmt.Errorf("failed to ask the runtime for port %d: %w", port, err)
	}
	answer := make([]byte, 4)
	if _, err := io.ReadFull(conn, answer); err != nil {
		return fmt.Errorf("the runtime did not answer for port %d: %w", port, err)
	}
	if string(answer[:3]) != "KPF" {
		return fmt.Errorf("the runtime answered %q for port %d", answer, port)
	}
	switch answer[3] {
	case portForwardConnected:
		return nil
	case portForwardBadRequest:
		return fmt.Errorf("the runtime did not understand the request for port %d", port)
	case portForwardRefused:
		return fmt.Errorf("failed to connect to localhost:%d inside the pod", port)
	case portForwardBusy:
		return errors.New("the pod forwards as many connections as it may already")
	default:
		return fmt.Errorf("the runtime answered status %d for port %d", answer[3], port)
	}
}

// portForwardThroughRuntime forwards a stream to a port of the pod where its
// runtime says. It keeps forwarding until either side is done.
func portForwardThroughRuntime(ctx context.Context, file, id string, port int32, stream io.ReadWriteCloser) error {
	defer stream.Close()
	if port <= 0 || port > 65535 {
		return fmt.Errorf("invalid port %d", port)
	}
	ep, err := readPortForwardEndpoint(file, id)
	if err != nil {
		return fmt.Errorf("failed to execute portforward for sandbox %q: %w", id, err)
	}
	log.G(ctx).Infof("Executing port forwarding through the runtime of sandbox %q", id)
	conn, err := ep.dial(ctx)
	if err != nil {
		return fmt.Errorf("failed to execute portforward for sandbox %q: failed to connect to its runtime: %w", id, err)
	}
	defer conn.Close()
	if err := requestPortForward(conn, port); err != nil {
		return fmt.Errorf("failed to execute portforward for sandbox %q: %w", id, err)
	}
	if err := conn.SetDeadline(time.Time{}); err != nil {
		return fmt.Errorf("failed to execute portforward for sandbox %q: %w", id, err)
	}

	errCh := make(chan error, 2)
	go func() {
		_, err := io.Copy(stream, conn)
		errCh <- err
	}()
	go func() {
		_, err := io.Copy(conn, stream)
		// The client has said all it has to say. A vsock tells the pod so,
		// which then does not wait for more. A hybrid vsock cannot: its
		// hypervisor closes both ways when one is closed.
		if hc, ok := conn.(interface{ CloseWrite() error }); ok && ep.path == "" {
			hc.CloseWrite()
		}
		errCh <- err
	}()

	// As in the network namespace: the first side that is done ends the
	// forwarding, and the other has a second to finish.
	var errFwd error
	select {
	case errFwd = <-errCh:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case e := <-errCh:
		if errFwd == nil {
			errFwd = e
		}
	case <-time.After(time.Second):
	case <-ctx.Done():
		errFwd = ctx.Err()
	}
	if errFwd != nil {
		return fmt.Errorf("failed to execute portforward for sandbox %q: %w", id, errFwd)
	}
	log.G(ctx).Infof("Finish port forwarding for %q port %d", id, port)
	return nil
}
