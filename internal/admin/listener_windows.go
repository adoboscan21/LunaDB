//go:build windows

package admin

import (
	"errors"
	"net"
)

var ErrAdminSocketUnsupported = errors.New("admin: Unix Domain Socket control plane (LUNADB_ADMIN_SOCKET) is only supported on Unix platforms")

func listenAdminSocket(_ string) (net.Listener, error) {
	return nil, ErrAdminSocketUnsupported
}
