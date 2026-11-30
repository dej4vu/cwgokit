package logx

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"testing"

	"github.com/cloudwego/kitex/pkg/klog"
)

var klogCallerPattern = regexp.MustCompile(`(\w+\.go):(\d+):`)

func captureKlogOutput(t *testing.T) *bytes.Buffer {
	t.Helper()
	buf := &bytes.Buffer{}
	klog.SetOutput(buf)
	klog.SetLevel(klog.LevelInfo)
	t.Cleanup(func() {
		klog.SetOutput(os.Stderr)
		klog.SetLevel(klog.LevelInfo)
	})
	return buf
}

func assertKlogCaller(t *testing.T, buf *bytes.Buffer, wantFile string, wantLine int) {
	t.Helper()
	matches := klogCallerPattern.FindStringSubmatch(buf.String())
	if matches == nil {
		t.Fatalf("no caller info in klog output: %q", buf.String())
	}
	gotLine, err := strconv.Atoi(matches[2])
	if err != nil {
		t.Fatalf("parse caller line from %q: %v", buf.String(), err)
	}
	if matches[1] != wantFile || gotLine != wantLine {
		t.Fatalf("caller = %s:%d, want %s:%d (output: %q)",
			matches[1], gotLine, wantFile, wantLine, buf.String())
	}
}

func TestKlogBridgeReportsCaller(t *testing.T) {
	buf := captureKlogOutput(t)
	_, _, wantLine, _ := runtime.Caller(0)
	Infof("caller-probe")
	assertKlogCaller(t, buf, "logger_test.go", wantLine+1)
}

func TestKlogBridgeDefaultLoggerReportsCaller(t *testing.T) {
	buf := captureKlogOutput(t)
	_, _, wantLine, _ := runtime.Caller(0)
	DefaultLogger.Infof("caller-probe")
	assertKlogCaller(t, buf, "logger_test.go", wantLine+1)
}

func TestKlogBridgeCtxReportsCaller(t *testing.T) {
	buf := captureKlogOutput(t)
	_, _, wantLine, _ := runtime.Caller(0)
	CtxInfof(context.Background(), "caller-probe")
	assertKlogCaller(t, buf, "logger_test.go", wantLine+1)
}

type callerRecordingLogger struct {
	klog.FullLogger
	file string
	line int
}

func (l *callerRecordingLogger) Infof(format string, v ...any) {
	_, l.file, l.line, _ = runtime.Caller(2)
}

func TestKlogBridgeMatchesDirectKlogCallDepth(t *testing.T) {
	previous := klog.DefaultLogger()
	recorder := &callerRecordingLogger{}
	klog.SetLogger(recorder)
	t.Cleanup(func() { klog.SetLogger(previous) })

	_, _, wantLine, _ := runtime.Caller(0)
	Infof("caller-probe")
	if filepath.Base(recorder.file) != "logger_test.go" || recorder.line != wantLine+1 {
		t.Fatalf("caller = %s:%d, want logger_test.go:%d",
			recorder.file, recorder.line, wantLine+1)
	}
}

type spyLogger struct {
	Logger
	infofCalls    int
	ctxInfofCalls int
}

func (s *spyLogger) Infof(string, ...any)                     { s.infofCalls++ }
func (s *spyLogger) CtxInfof(context.Context, string, ...any) { s.ctxInfofCalls++ }

func TestSetDefaultRoutesToCustomLogger(t *testing.T) {
	previous := DefaultLogger
	spy := &spyLogger{}
	SetDefault(spy)
	t.Cleanup(func() { DefaultLogger = previous })

	Infof("plain")
	CtxInfof(context.Background(), "ctx")
	if spy.infofCalls != 1 || spy.ctxInfofCalls != 1 {
		t.Fatalf("custom logger calls = Infof(%d) CtxInfof(%d), want 1 and 1",
			spy.infofCalls, spy.ctxInfofCalls)
	}
}
