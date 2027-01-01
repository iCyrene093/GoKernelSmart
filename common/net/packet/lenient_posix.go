//go:build !windows

package packet

import "syscall"

var outageErrors = [...]error{
	syscall.EADDRNOTAVAIL, // macOS, without an address
	syscall.ENETDOWN,
	syscall.ENETUNREACH,
	syscall.EHOSTDOWN,
	syscall.EHOSTUNREACH,
	syscall.ENOBUFS,
	syscall.EPERM, // from the firewall of Linux, for example while its table is full
}

const errMessageTooLong = syscall.EMSGSIZE
