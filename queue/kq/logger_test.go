package kq

import (
	"fmt"
	"strings"
	"testing"

	"github.com/dej4vu/cwgokit/logx"
)

type captureLogger struct {
	logx.Logger
	info   string
	err    string
	infof  int
	errorf int
}

func (l *captureLogger) Infof(format string, args ...any) {
	l.infof++
	l.info = fmt.Sprintf(format, args...)
}

func (l *captureLogger) Errorf(format string, args ...any) {
	l.errorf++
	l.err = fmt.Sprintf(format, args...)
}

func TestKafkaLoggersKeepMessageOnOneLine(t *testing.T) {
	previous := logx.DefaultLogger
	capture := &captureLogger{}
	logx.SetDefault(capture)
	t.Cleanup(func() { logx.SetDefault(previous) })

	kafkaInfoLogger.Printf("committed offsets for group %s: \n%s",
		"tuban-queue-v1", "\ttopic: tuban.user.registered_test\n\t\tpartition 0: 18")
	kafkaErrorLogger.Printf("write failed: %v\nretry later", "broker unavailable")

	tests := []struct {
		name  string
		got   string
		calls int
		want  string
	}{
		{
			name:  "info",
			got:   capture.info,
			calls: capture.infof,
			want:  "[kq] committed offsets for group tuban-queue-v1: topic: tuban.user.registered_test partition 0: 18",
		},
		{
			name:  "error",
			got:   capture.err,
			calls: capture.errorf,
			want:  "[kq] write failed: broker unavailable retry later",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.calls != 1 {
				t.Fatalf("logger calls = %d, want 1", tt.calls)
			}
			if strings.ContainsAny(tt.got, "\r\n") {
				t.Fatalf("message contains newline: %q", tt.got)
			}
			if tt.got != tt.want {
				t.Fatalf("message = %q, want %q", tt.got, tt.want)
			}
		})
	}
}
