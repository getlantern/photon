//go:build !linux && !darwin

package transport

// raiseSocketBuffers can't read a buffer's size here, so it leaves the
// socket to the setters.
func raiseSocketBuffers(socketController) bool { return false }
