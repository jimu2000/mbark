package main

import "testing"

func TestRateLimited(t *testing.T) {
	rateBuckets = map[string]*rateBucket{}
	for i := 0; i < 3; i++ {
		if rateLimited("test:1.2.3.4", 3) {
			t.Fatalf("request %d should pass", i+1)
		}
	}
	if !rateLimited("test:1.2.3.4", 3) {
		t.Fatal("4th request should be limited")
	}
	if rateLimited("test:5.6.7.8", 0) {
		t.Fatal("limit 0 disables")
	}
}
