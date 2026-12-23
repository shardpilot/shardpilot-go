package shardpilot

import (
	"errors"
	"testing"
)

func TestARepeatingCloseReportsItsFirstTerminalLoss(t *testing.T) {
	client := &Client{}
	first := &HTTPStatusError{StatusCode: 400}
	client.noteTerminalLoss(first)
	if err := client.closeDiscardVerdict(nil); err != nil {
		t.Fatalf("the client's own Close = %v, want its verdict unchanged", err)
	}

	client.closeRepeats.Store(true)
	client.noteTerminalLoss(first)
	client.noteTerminalLoss(&HTTPStatusError{StatusCode: 401})
	last := errors.New("the last attempt")
	err := client.closeDiscardVerdict(last)
	var statusErr *HTTPStatusError
	if !errors.As(err, &statusErr) || statusErr != first || !errors.Is(err, last) {
		t.Fatalf("verdict = %v, want the first loss and the last failure", err)
	}
	if again := client.closeDiscardVerdict(err); again != err {
		t.Fatalf("folded twice: %v", again)
	}
}
