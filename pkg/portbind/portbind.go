// Package portbind binds the TCP ports a component listens on.
//
// A component binds every port it listens on before it opens any outgoing
// connection. Linux gives an outgoing connection a local port from
// 32768–60999, the range the gRPC ports lie in, so a connection opened first
// can hold the port the component then fails to bind. A bound port is never
// handed to an outgoing connection. TestComponentsListenBeforeTheyDial in
// pkg/streams holds every component's main to that order.
package portbind

import (
	"fmt"
	"net"
)

// Listen binds port on every interface, since other containers and pods
// reach the component at its own address. name says what the port is for
// ("gRPC", "health"), and the error names it with the port. Port 0 picks a
// free port.
func Listen(port int, name string) (net.Listener, error) {
	ln, err := net.Listen("tcp", fmt.Sprintf(":%d", port))
	if err != nil {
		return nil, fmt.Errorf("listen on %s port %d: %w", name, port, err)
	}
	return ln, nil
}
