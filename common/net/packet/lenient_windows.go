//go:build windows

package packet

import "golang.org/x/sys/windows"

var outageErrors = [...]error{
	windows.WSAEADDRNOTAVAIL,
	windows.WSAENETDOWN,
	windows.WSAENETUNREACH,
	windows.WSAEHOSTDOWN,
	windows.WSAEHOSTUNREACH,
	windows.WSAENOBUFS,
}

const errMessageTooLong = windows.WSAEMSGSIZE
