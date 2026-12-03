//go:build !linux

package transport

func forceSocketBuffers(socketController) {}
