package cluster

import (
	"errors"
	"testing"
)

func TestWrapUnsupported(t *testing.T) {
	if got := wrapUnsupported(nil, "grant privileges"); got != nil {
		t.Fatalf("nil error must stay nil, got %v", got)
	}
	for _, in := range []error{errors.New("Not Found"), errors.New("Not Found\n"), errors.New("request failed: 404 page not found")} {
		got := wrapUnsupported(in, "grant privileges")
		want := "grant privileges is not supported by this CelerData backend yet; the backend needs to be upgraded"
		if got == nil || got.Error() != want {
			t.Fatalf("wrapUnsupported(%q) = %v, want %q", in, got, want)
		}
	}
	for _, other := range []error{errors.New("access denied for user"), errors.New("for accountId: a, cluster[c-404] not found")} {
		if got := wrapUnsupported(other, "grant privileges"); got != other {
			t.Fatalf("other errors must pass through unchanged, got %v", got)
		}
	}
}
