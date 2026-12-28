package transport

import "golang.org/x/sys/windows"

// errNetworkGone is what a write fails with here when there is no route.
const errNetworkGone = windows.WSAENETUNREACH
