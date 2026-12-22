//go:build linux

package transport

import "testing"

func TestGROKernelVersions(t *testing.T) {
	const generic = "#1 SMP PREEMPT_DYNAMIC Wed Dec  2 12:32:28 UTC 2026"
	for _, tc := range []struct {
		name, release, build, signature string
		want                            bool
	}{
		{"ubuntu 24.04", "6.8.0-155-generic", "#155-Ubuntu SMP", "Ubuntu 6.8.0-155.155-generic 6.8.12\n", true},
		{"ubuntu before the fix", "6.8.0-31-generic", "#31-Ubuntu SMP", "Ubuntu 6.8.0-31.31-generic 6.8.1\n", false},
		{"ubuntu 22.04", "5.15.0-160-generic", "#170-Ubuntu SMP", "Ubuntu 5.15.0-160.170-generic 5.15.189\n", true},
		{"ubuntu without a signature", "6.8.0-155-generic", "#155-Ubuntu SMP", "", false},
		{"debian 12", "6.1.0-37-amd64", "#1 SMP PREEMPT_DYNAMIC Debian 6.1.140-1 (2025-05-22)", "", true},
		{"debian 12 before the fix", "6.1.0-20-amd64", "#1 SMP PREEMPT_DYNAMIC Debian 6.1.85-1 (2024-04-11)", "", false},
		{"red hat 9", "5.14.0-503.11.1.el9_5.x86_64", generic, "", false},
		{"5.10 last without", "5.10.216", generic, "", false},
		{"5.10 first with", "5.10.217", generic, "", true},
		{"5.15 last without", "5.15.158", generic, "", false},
		{"5.15 first with", "5.15.159", generic, "", true},
		{"6.1 last without", "6.1.90", generic, "", false},
		{"6.1 first with, amazon", "6.1.91-99.172.amzn2023.x86_64", generic, "", true},
		{"6.6 last without", "6.6.30", generic, "", false},
		{"6.6 first with, wsl", "6.6.31.1-microsoft-standard-WSL2", generic, "", true},
		{"6.7 never", "6.7.12", generic, "", false},
		{"6.8 last without", "6.8.9", generic, "", false},
		{"6.8 first with", "6.8.10", generic, "", true},
		{"6.9.0", "6.9.0", generic, "", false},
		{"6.9.1", "6.9.1", generic, "", true},
		{"6.10.0", "6.10.0", generic, "", true},
		{"6.9 candidate, unmarked, manjaro", "6.9.0-1-MANJARO", generic, "", false},
		{"6.9 on arch", "6.9.7-arch1-1", generic, "", true},
		{"6.9 candidate", "6.9-rc6", generic, "", false},
		{"6.9.0 candidate", "6.9.0-rc6", generic, "", false},
		{"6.9 candidate, fedora", "6.9.0-0.rc6.52.fc41.x86_64", generic, "", false},
		{"6.9 candidate, debian", "6.9-rc5-amd64", "#1 SMP PREEMPT_DYNAMIC Debian 6.9~rc5-1~exp1 (2024-04-22)", "", false},
		{"no patch number", "6.12-rc3", generic, "", true},
		{"7.0", "7.0.1", generic, "", true},
		{"old", "4.19.300", generic, "", false},
		{"major only", "6", generic, "", false},
		{"nonsense", "custom", generic, "", false},
		{"empty", "", "", "", false},
	} {
		if got := groFixed(upstreamKernel(tc.release, tc.build, tc.signature)); got != tc.want {
			t.Errorf("%s: %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestGROSetting(t *testing.T) {
	for _, tc := range []struct {
		name          string
		force, off    string
		safe, enabled bool
	}{
		{"safe kernel", "", "", true, true},
		{"unknown kernel", "", "", false, false},
		{"forced on an unknown kernel", "1", "", false, true},
		{"off on a safe kernel", "", "1", true, false},
		{"off beats forced", "1", "1", true, false},
	} {
		env := map[string]string{"PHOTON_GRO": tc.force, "PHOTON_DISABLE_GRO": tc.off}
		if got := groSetting(func(k string) string { return env[k] }, func() bool { return tc.safe }); got != tc.enabled {
			t.Errorf("%s: %v, want %v", tc.name, got, tc.enabled)
		}
	}
}
