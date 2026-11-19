// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package logging

import (
	"bytes"
	"flag"
	"strings"
	"sync"
	"testing"
	"time"

	klog "k8s.io/klog/v2"
	clock "k8s.io/utils/clock/testing"
)

func init() {
	klog.InitFlags(nil)
	_ = flag.Set("v", "6")
}

func TestLogRateLimiter_BasicLimit(t *testing.T) {
	t.Parallel()
	limit := 5
	window := 100 * time.Millisecond
	// QPS = 5 / 0.1s = 50
	fakeClock := clock.NewFakeClock(time.Now())
	l := newLogRateLimiterWithClock(limit, window, fakeClock)

	// Log 5 times, these should all be allowed
	for i := 0; i < limit; i++ {
		l.Logf(1, "allowed %d", i)
	}

	// Check that no drops have occurred yet
	if l.dropped.Load() != 0 {
		t.Fatalf("expected 0 drops, got %d", l.dropped.Load())
	}

	// Next log should be dropped
	l.Logf(1, "dropped")
	if l.dropped.Load() != 1 {
		t.Fatalf("expected 1 drop, got %d", l.dropped.Load())
	}
}

func TestLogRateLimiter_ResetAfterWindow(t *testing.T) {
	t.Parallel()
	limit := 3
	window := 50 * time.Millisecond
	// QPS = 3 / 0.05s = 60
	fakeClock := clock.NewFakeClock(time.Now())
	l := newLogRateLimiterWithClock(limit, window, fakeClock)

	// Log 3 times, consuming the limit
	for i := 0; i < limit; i++ {
		l.Logf(1, "window1 log %d", i)
	}
	if l.dropped.Load() != 0 {
		t.Fatalf("expected 0 drops in window 1, got %d", l.dropped.Load())
	}

	// Advance the clock 1.1s.
	// The bucket will refill 1.1s * 60/s = 66 tokens.
	// It's capped at the burst size of 3.
	fakeClock.Step(1100 * time.Millisecond)

	// Log 3 more times. These should be allowed by the refilled bucket.
	for i := 0; i < limit; i++ {
		l.Logf(1, "window2 log %d", i)
	}

	// The drop count should still be 0
	if l.dropped.Load() != 0 {
		t.Fatalf("expected 0 total drops, got %d", l.dropped.Load())
	}

	// This one should be dropped
	l.Logf(1, "window2 drop")
	if l.dropped.Load() != 1 {
		t.Fatalf("expected 1 total drop, got %d", l.dropped.Load())
	}
}

func TestLogRateLimiter_ReportDrops(t *testing.T) {
	t.Parallel()
	fakeClock := clock.NewFakeClock(time.Now())
	l := newLogRateLimiterWithClock(1, 100*time.Millisecond, fakeClock)

	l.Logf(1, "ok")
	l.Logf(1, "should be dropped")

	d := l.ReportDrops()
	if d != 1 {
		t.Fatalf("expected dropped=1, got %d", d)
	}

	if l.dropped.Load() != 0 {
		t.Fatalf("expected dropped counter reset to 0, got %d", l.dropped.Load())
	}
}

func TestLogRateLimiter_Concurrent(t *testing.T) {
	t.Parallel()
	limit := 100
	window := 100 * time.Millisecond
	// QPS = 100 / 0.1s = 1000
	fakeClock := clock.NewFakeClock(time.Now())
	l := newLogRateLimiterWithClock(limit, window, fakeClock)

	var wg sync.WaitGroup
	const goroutines = 500
	wg.Add(goroutines)

	for i := 0; i < goroutines; i++ {
		go func(i int) {
			defer wg.Done()
			l.Logf(1, "concurrent log %d", i)
		}(i)
	}

	wg.Wait()

	// 500 concurrent logs hit a bucket at the same time.
	// The first 100 get the burst. The rest are dropped.
	// No refilling happens, because the clock is frozen.
	expectedDrops := uint64(goroutines - limit)
	if l.dropped.Load() != expectedDrops {
		t.Fatalf("expected %d drops, got %d", expectedDrops, l.dropped.Load())
	}
}

func TestLogRateLimiter_ConcurrentRefill(t *testing.T) {
	t.Parallel()
	limit := 50
	window := 100 * time.Millisecond
	// QPS = 50 / 0.1s = 500
	fakeClock := clock.NewFakeClock(time.Now())
	l := newLogRateLimiterWithClock(limit, window, fakeClock)

	var wg sync.WaitGroup

	for r := 0; r < 3; r++ {
		// Sleep long enough for the bucket to fully refill
		// to its burst capacity of 50.
		fakeClock.Step(1100 * time.Millisecond)

		const goroutines = 500
		wg.Add(goroutines)
		for i := 0; i < goroutines; i++ {
			go func() {
				defer wg.Done()
				l.Logf(1, "race log")
			}()
		}
		wg.Wait()

		// 500 goroutines hit at the same time.
		// The first 50 take the refilled burst.
		// The other 450 are dropped. The clock doesn't advance
		// during the Wait(), so no extra tokens are added.
		expectedDrops := uint64(goroutines - limit)

		drops := l.dropped.Swap(0)

		if drops != expectedDrops {
			t.Fatalf("round %d: expected %d drops, got %d", r, expectedDrops, drops)
		}
		t.Logf("Round %d: OK (Dropped: %d)", r, drops)
	}
}

// captureKlog sends klog output to the returned buffer until the test ends.
func captureKlog(t *testing.T) *bytes.Buffer {
	t.Cleanup(klog.CaptureState().Restore)
	var buf bytes.Buffer
	klog.LogToStderr(false)
	klog.SetOutput(&buf)
	return &buf
}

// The log header should name the caller of Logf, Warningf and ReportDrops,
// not LogRateLimiter.
func TestLogRateLimiter_HeaderNamesCaller(t *testing.T) {
	testCases := []struct {
		name string
		log  func(*LogRateLimiter)
	}{
		{
			name: "Logf",
			log:  func(l *LogRateLimiter) { l.Logf(1, "message") },
		},
		{
			name: "Warningf",
			log:  func(l *LogRateLimiter) { l.Warningf(1, "message") },
		},
		{
			name: "ReportDrops",
			log:  func(l *LogRateLimiter) { l.dropped.Store(1); l.ReportDrops() },
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			buf := captureKlog(t)
			tc.log(newLogRateLimiterWithClock(1, time.Minute, clock.NewFakeClock(time.Now())))
			got := buf.String()
			if caller := "log_rate_limiter_test.go:"; !strings.Contains(got, caller) {
				t.Errorf("%s logged %q, want a header naming the caller %q", tc.name, got, caller)
			}
			if wrapper := "log_rate_limiter.go:"; strings.Contains(got, wrapper) {
				t.Errorf("%s logged %q, want no header naming the wrapper %q", tc.name, got, wrapper)
			}
		})
	}
}

// A -vmodule entry for the calling file, not for log_rate_limiter.go, should
// decide whether a LogRateLimiter call logs.
func TestLogRateLimiter_VModuleAppliesToCallerFile(t *testing.T) {
	testCases := []struct {
		name       string
		vmodule    string
		log        func(*LogRateLimiter)
		wantLogged bool
	}{
		{
			name:       "Logf matches caller file",
			vmodule:    "log_rate_limiter_test=1",
			log:        func(l *LogRateLimiter) { l.Logf(1, "message") },
			wantLogged: true,
		},
		{
			name:       "Warningf matches caller file",
			vmodule:    "log_rate_limiter_test=1",
			log:        func(l *LogRateLimiter) { l.Warningf(1, "message") },
			wantLogged: true,
		},
		{
			name:       "ReportDrops matches caller file",
			vmodule:    "log_rate_limiter_test=1",
			log:        func(l *LogRateLimiter) { l.dropped.Store(1); l.ReportDrops() },
			wantLogged: true,
		},
		{
			name:       "Logf ignores wrapper file",
			vmodule:    "log_rate_limiter=1",
			log:        func(l *LogRateLimiter) { l.Logf(1, "message") },
			wantLogged: false,
		},
		{
			name:       "Warningf ignores wrapper file",
			vmodule:    "log_rate_limiter=1",
			log:        func(l *LogRateLimiter) { l.Warningf(1, "message") },
			wantLogged: false,
		},
		{
			name:       "ReportDrops ignores wrapper file",
			vmodule:    "log_rate_limiter=1",
			log:        func(l *LogRateLimiter) { l.dropped.Store(1); l.ReportDrops() },
			wantLogged: false,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			buf := captureKlog(t)
			// init() sets -v=6 for the whole file.
			if err := flag.Set("v", "0"); err != nil {
				t.Fatalf("flag.Set(%q, %q) failed: %v", "v", "0", err)
			}
			if err := flag.Set("vmodule", tc.vmodule); err != nil {
				t.Fatalf("flag.Set(%q, %q) failed: %v", "vmodule", tc.vmodule, err)
			}
			tc.log(newLogRateLimiterWithClock(1, time.Minute, clock.NewFakeClock(time.Now())))
			if got := buf.Len() > 0; got != tc.wantLogged {
				t.Errorf("%s (-vmodule=%s): logged = %t, want %t (klog output: %q)", tc.name, tc.vmodule, got, tc.wantLogged, buf.String())
			}
		})
	}
}
