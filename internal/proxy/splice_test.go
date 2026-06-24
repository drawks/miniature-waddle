package proxy

import "testing"

func TestDecideIntentPipelinedRESPReadonly(t *testing.T) {
	payload := []byte("*2\r\n$4\r\nAUTH\r\n$6\r\nsecret\r\n*2\r\n$5\r\nHELLO\r\n$1\r\n3\r\n*1\r\n$8\r\nREADONLY\r\n")
	if got := decideIntent(payload); got != intentRead {
		t.Fatalf("expected read intent, got %d", got)
	}
}

func BenchmarkPeekAndRoute(b *testing.B) {
	payload := []byte("*2\r\n$4\r\nAUTH\r\n$6\r\nsecret\r\n*1\r\n$8\r\nREADONLY\r\n")
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if decideIntent(payload) != intentRead {
			b.Fatal("unexpected routing intent")
		}
	}
}
