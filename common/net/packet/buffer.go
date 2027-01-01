package packet

const socketBufferSize = 4 << 20

// GrowSocketBuffers leaves room for bursts on a socket that carries many connections. The
// default of most systems is enough for about a hundred packets, and a protocol that gets
// them over UDP has to wait for the repetition of all that didn't fit. It does nothing for
// a conn that isn't a socket.
func GrowSocketBuffers(conn any) {
	grow := func(set func(int) error) {
		for size := socketBufferSize; size >= 256<<10; size /= 2 { // some systems refuse too much
			if set(size) == nil {
				break
			}
		}
	}
	if c, ok := conn.(interface{ SetReadBuffer(int) error }); ok {
		grow(c.SetReadBuffer)
	}
	if c, ok := conn.(interface{ SetWriteBuffer(int) error }); ok {
		grow(c.SetWriteBuffer)
	}
}
