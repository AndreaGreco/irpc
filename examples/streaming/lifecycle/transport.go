package lifecycle

import (
	"fmt"
	"io"
	"net"

	"github.com/marben/irpc"
)

// Transports are the media the demos run on:
//   - tcp: a loopback TCP connection, buffered by the kernel;
//   - pipe: net.Pipe, in memory and unbuffered: every write waits for the other side to read it.
var Transports = []string{"tcp", "pipe"}

// Conn is a client connected to an Impl served on its own endpoint.
type Conn struct {
	Client *StreamLifecycleServiceIrpcClient

	// Raw is the client side of the medium: closing it simulates a network failure.
	Raw io.Closer

	clientEp *irpc.Endpoint
	serverEp *irpc.Endpoint
}

// Close closes both endpoints and waits for them to finish.
func (c *Conn) Close() {
	c.clientEp.Close()
	c.serverEp.Close()

	<-c.clientEp.Context().Done()
	<-c.serverEp.Context().Done()
}

// Connect serves impl on one end of a new connection over transport, and returns a client on the other end.
func Connect(transport string, impl *Impl) (*Conn, error) {
	clientConn, serverConn, err := dial(transport)
	if err != nil {
		return nil, err
	}

	serverEp := irpc.NewEndpoint(serverConn, irpc.WithEndpointServices(NewStreamLifecycleServiceIrpcService(impl)))
	clientEp := irpc.NewEndpoint(clientConn)

	client, err := NewStreamLifecycleServiceIrpcClient(clientEp)
	if err != nil {
		clientEp.Close()
		serverEp.Close()

		return nil, err
	}

	return &Conn{Client: client, Raw: clientConn, clientEp: clientEp, serverEp: serverEp}, nil
}

func dial(transport string) (client, server net.Conn, err error) {
	switch transport {
	case "pipe":
		client, server = net.Pipe()

		return client, server, nil

	case "tcp":
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return nil, nil, err
		}
		defer l.Close()

		accepted := make(chan net.Conn, 1)
		go func() {
			c, _ := l.Accept()
			accepted <- c
		}()

		client, err = net.Dial("tcp", l.Addr().String())
		if err != nil {
			l.Close() // unblocks Accept

			return nil, nil, err
		}

		server = <-accepted
		if server == nil {
			client.Close()

			return nil, nil, fmt.Errorf("accept failed")
		}

		return client, server, nil
	}

	return nil, nil, fmt.Errorf("unknown transport %q, use one of %v", transport, Transports)
}
