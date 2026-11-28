package logx

import (
	"log"
)

// FormatLogger is a logger interface that output logs with a format.
type FormatLogger interface {
	Tracef(format string, v ...any)
	Debugf(format string, v ...any)
	Infof(format string, v ...any)
	Noticef(format string, v ...any)
	Warnf(format string, v ...any)
	Errorf(format string, v ...any)
	Fatalf(format string, v ...any)
}

var DefaultLogger FormatLogger

type defaultLogger struct{}

func (l *defaultLogger) Tracef(format string, v ...any) {
	log.Printf(format, v...)
}
func (l *defaultLogger) Debugf(format string, v ...any) {
	log.Printf(format, v...)
}
func (l *defaultLogger) Infof(format string, v ...any) {
	log.Printf(format, v...)
}
func (l *defaultLogger) Noticef(format string, v ...any) {
	log.Printf(format, v...)
}
func (l *defaultLogger) Warnf(format string, v ...any) {
	log.Printf(format, v...)
}
func (l *defaultLogger) Errorf(format string, v ...any) {
	log.Printf(format, v...)
}
func (l *defaultLogger) Fatalf(format string, v ...any) {
	log.Fatalf(format, v...)
}
func init() {
	DefaultLogger = &defaultLogger{}
}
