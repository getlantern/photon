//go:build linux

package transport

import (
	"os"
	"regexp"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"
)

// Kernels before 6.9 merged UDP datagrams without checking that their ECN
// marks match, so one mark could be reported for all of them. Upstream commit
// 5babae777c61 ("net: gro: add flush check in udp_gro_receive_segment") fixed
// that, and the stable series below took it in these releases. A series not
// listed, 6.7 among them, never did.
var groFixedIn = map[[2]int]int{
	{5, 10}: 217,
	{5, 15}: 159,
	{6, 1}:  91,
	{6, 6}:  31,
	{6, 8}:  10,
}

// groKernelSafe reports whether the running kernel is known to have the fix.
func groKernelSafe() bool {
	var name unix.Utsname
	if unix.Uname(&name) != nil {
		return false
	}
	signature, _ := os.ReadFile("/proc/version_signature") // Ubuntu only
	return groFixed(upstreamKernel(unix.ByteSliceToString(name.Release[:]), unix.ByteSliceToString(name.Version[:]), string(signature)))
}

// upstreamKernel returns the upstream version a kernel is built from. Ubuntu's
// and Debian's own releases don't say (6.8.0-155-generic, 6.1.0-37-amd64), but
// Ubuntu's version_signature ends with it ("Ubuntu 6.8.0-155.155-generic
// 6.8.12") and Debian's build string has it ("... Debian 6.1.140-1 (...)").
func upstreamKernel(release, build, signature string) string {
	if f := strings.Fields(signature); len(f) == 3 && f[0] == "Ubuntu" {
		return f[2]
	}
	if _, after, ok := strings.Cut(build, " Debian "); ok {
		version, _, _ := strings.Cut(after, " ")
		return version
	}
	return release
}

// releaseCandidate matches "6.9-rc6", Fedora's "6.9.0-0.rc6" and Debian's
// "6.9~rc5", but not Arch's "6.9.7-arch1".
var releaseCandidate = regexp.MustCompile(`[^a-z]rc[0-9]`)

// groFixed reports whether an upstream version has the fix. A version it can't
// read, or a series it doesn't know, doesn't count as fixed.
func groFixed(version string) bool {
	// 6.9's candidates before rc7 came before the fix.
	if strings.HasPrefix(version, "6.9") && releaseCandidate.MatchString(version) {
		return false
	}
	var n [3]int
	for i := range n {
		end := strings.IndexFunc(version, func(r rune) bool { return r < '0' || r > '9' })
		if end < 0 {
			end = len(version)
		}
		v, err := strconv.Atoi(version[:end])
		if err != nil {
			return false
		}
		n[i] = v
		if version = version[end:]; !strings.HasPrefix(version, ".") {
			if i == 0 {
				return false
			}
			break // no patch number, as in 6.12-rc3: zero
		}
		version = version[1:]
	}
	if n[0] > 6 || n[0] == 6 && n[1] >= 9 {
		return true
	}
	patch, ok := groFixedIn[[2]int{n[0], n[1]}]
	return ok && n[2] >= patch
}
