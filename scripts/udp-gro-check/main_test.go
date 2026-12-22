//go:build linux

package main

import "testing"

func TestJudge(t *testing.T) {
	merged, apart := outcome{datagrams, datagrams / 32, 0}, outcome{datagrams, datagrams, 0}
	for _, tc := range []struct {
		name      string
		same, mix outcome
		want      int
	}{
		{"safe", merged, apart, 0},
		{"marks merged", merged, outcome{datagrams, datagrams / 32, datagrams / 2}, 1},
		{"one wrong mark", merged, outcome{datagrams, datagrams, 1}, 1},
		{"nothing merged", apart, apart, 2},
		{"empty control", outcome{}, apart, 2},
		{"nearly empty control", outcome{64, 2, 0}, apart, 2},
		{"empty mixed run", merged, outcome{}, 2},
	} {
		if got, verdict := judge(tc.same, tc.mix); got != tc.want {
			t.Errorf("%s: %d (%s), want %d", tc.name, got, verdict, tc.want)
		}
	}
}
