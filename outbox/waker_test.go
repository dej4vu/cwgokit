package outbox_test

import (
	"testing"
	"time"

	"github.com/dej4vu/cwgokit/outbox"
)

func TestWakerWakeDoesNotBlock(t *testing.T) {
	w := outbox.NewWaker()
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 1000; i++ {
			w.Wake()
		}
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Wake blocked when channel was full")
	}
}

func TestWakerCoalescesSignals(t *testing.T) {
	w := outbox.NewWaker()
	w.Wake()
	w.Wake()
	w.Wake()

	select {
	case <-w.C():
	default:
		t.Fatal("expected one signal")
	}
	select {
	case <-w.C():
		t.Fatal("expected signals to be coalesced into one")
	default:
	}
}

func TestWakerWakeAfterConsume(t *testing.T) {
	w := outbox.NewWaker()
	w.Wake()
	<-w.C()
	w.Wake()
	select {
	case <-w.C():
	default:
		t.Fatal("expected signal after consume")
	}
}
