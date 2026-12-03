//go:build !linux && !darwin

package transport

func raiseSocketBuffers(socketController) {}
