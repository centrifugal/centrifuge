package centrifuge

import "testing"

// addCleanup registers fn like tb.Cleanup does, and drops fn once it ran.
//
// The testing package keeps a test's cleanup functions, and so everything they
// capture, as long as it keeps the test: a finished parallel subtest until its
// parent ends, a finished top-level parallel test until the whole run ends. A
// node captured that way is a few MB, many times that under -race, so
// tb.Cleanup with a node, broker or client in it kept gigabytes in memory by
// the end of the run. Use addCleanup in tests instead of tb.Cleanup.
func addCleanup(tb testing.TB, fn func()) {
	tb.Helper()
	tb.Cleanup(func() {
		f := fn
		fn = nil
		f()
	})
}
