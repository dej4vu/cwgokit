package kq

import (
	"testing"
	"time"
)

func TestQueueTracksLastCommittedOffsetPerPartition(t *testing.T) {
	q := newTestQueue(t, testConsumerCfg(""), newFakeReader(), failHandler{})
	defer q.Stop()

	for _, msg := range []struct {
		partition int
		offset    int64
	}{
		{partition: 0, offset: 1},
		{partition: 0, offset: 2},
		{partition: 1, offset: 7},
		{partition: 0, offset: 1},
	} {
		q.commit(buildTestKafkaMessage("t", msg.partition, msg.offset, "k", "v", time.Now()), 0)
	}

	got := q.lastCommitted()
	want := map[commitOffsetKey]int64{
		{topic: "t", partition: 0}: 2,
		{topic: "t", partition: 1}: 7,
	}
	if len(got) != len(want) {
		t.Fatalf("lastCommitted = %v, want %v", got, want)
	}
	for key, offset := range want {
		if got[key] != offset {
			t.Errorf("lastCommitted[%+v] = %d, want %d", key, got[key], offset)
		}
	}
	if formatted := formatCommitted(got); formatted != "t/0=2,t/1=7" {
		t.Errorf("formatCommitted = %q, want stable partition order", formatted)
	}
}

func TestFormatCommitted_Empty(t *testing.T) {
	if got := formatCommitted(nil); got != "none" {
		t.Errorf("formatCommitted(nil) = %q, want none", got)
	}
}
