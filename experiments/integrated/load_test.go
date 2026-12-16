package main

import (
	"math/rand"
	"testing"
)

func TestRotationAndSchedule(t *testing.T) {
	for _, scenario := range []string{"uniform", "skew", "rotate", "hot"} {
		d := driver{scenario: scenario, active: 50, seconds: 10}
		a, b := rand.New(rand.NewSource(19)), rand.New(rand.NewSource(19))
		for second := range d.seconds {
			hits := 0
			start := 0
			if scenario == "rotate" && second >= 5 {
				start = 10
			}
			for range 10000 {
				id := d.object(a, second)
				if id < 0 || id >= 50 || id != d.object(b, second) {
					t.Fatalf("%s: unstable or invalid ID %d", scenario, id)
				}
				if id >= start && id < start+10 {
					hits++
				}
			}
			expected := 8000
			if scenario == "uniform" {
				expected = 2000
			}
			if scenario == "hot" {
				expected = 10000
			}
			if hits < expected-200 || hits > expected+200 {
				t.Fatalf("%s, second %d: %d hits", scenario, second, hits)
			}
		}
	}
}
