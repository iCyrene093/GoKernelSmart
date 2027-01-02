//go:build linux

package tproxy

import (
	"syscall"

	"golang.org/x/sys/unix"
)

func setsockopt(rc syscall.RawConn, _ string) (err error) {
	controlErr := rc.Control(func(fd uintptr) {
		// The address doesn't tell: for the unspecified one it is an IPv4 socket when the
		// system has no IPv6, and that one knows no options of IPv6.
		domain, _ := unix.GetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_DOMAIN)
		isIPv6 := domain != unix.AF_INET

		err = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_REUSEADDR, 1)

		if err == nil {
			err = syscall.SetsockoptInt(int(fd), syscall.SOL_IP, syscall.IP_TRANSPARENT, 1)
		}
		if err == nil && isIPv6 {
			err = syscall.SetsockoptInt(int(fd), syscall.SOL_IPV6, IPV6_TRANSPARENT, 1)
		}

		if err == nil {
			err = syscall.SetsockoptInt(int(fd), syscall.SOL_IP, syscall.IP_RECVORIGDSTADDR, 1)
		}
		if err == nil && isIPv6 {
			err = syscall.SetsockoptInt(int(fd), syscall.SOL_IPV6, IPV6_RECVORIGDSTADDR, 1)
		}

		if err == nil {
			_ = setDSCPsockopt(fd, isIPv6)
		}
	})
	if controlErr != nil {
		return controlErr
	}
	return err
}

func setDSCPsockopt(fd uintptr, isIPv6 bool) (err error) {
	if err == nil {
		err = syscall.SetsockoptInt(int(fd), syscall.SOL_IP, syscall.IP_RECVTOS, 1)
	}

	if err == nil && isIPv6 {
		err = syscall.SetsockoptInt(int(fd), syscall.SOL_IPV6, syscall.IPV6_RECVTCLASS, 1)
	}

	return
}
