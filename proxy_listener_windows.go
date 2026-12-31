//go:build windows

package main

import (
	"errors"
	"net"
)

func listenProxySocket(_ string) (net.Listener, error) {
	return nil, errors.New("LUNADB_PROXY_SOCKET Unix domain sockets are not supported on Windows")
}

func removeSocketIfUnixSocket(_ string) {}
