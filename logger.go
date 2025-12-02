package dist_lock

import (
	"fmt"
	"os"
)

type Logger interface {
	Debugf(msg string, args ...interface{})
	Infof(msg string, args ...interface{})
	Errorf(msg string, args ...interface{})
	Warnf(msg string, args ...interface{})
	Fatalf(msg string, args ...interface{})
}

// 默认空实现，防止nil
var global Logger = &NoopLogger{}

func SetLogger(l Logger) {
	if l != nil {
		global = l
	}
}

// 返回全局logger
func L() Logger {
	return global
}

// 空实现
type NoopLogger struct{}

func (n *NoopLogger) Debugf(msg string, args ...interface{}) {}
func (n *NoopLogger) Infof(msg string, args ...interface{})  {}
func (n *NoopLogger) Errorf(msg string, args ...interface{}) {}
func (n *NoopLogger) Warnf(msg string, args ...interface{})  {}
func (n *NoopLogger) Fatalf(msg string, args ...interface{}) {
	os.Exit(1)
}

// 控制台实现
type ConsoleLogger struct{}

func (n *ConsoleLogger) Debugf(msg string, args ...interface{}) {
	fmt.Print("DEBUG ")
	fmt.Printf(msg, args...)
	fmt.Print("\n")
}
func (n *ConsoleLogger) Infof(msg string, args ...interface{}) {
	fmt.Print("INFO ")
	fmt.Printf(msg, args...)
	fmt.Print("\n")
}
func (n *ConsoleLogger) Errorf(msg string, args ...interface{}) {
	fmt.Print("ERROR ")
	fmt.Printf(msg, args...)
	fmt.Print("\n")
}
func (n *ConsoleLogger) Warnf(msg string, args ...interface{}) {
	fmt.Print("WARN ")
	fmt.Printf(msg, args...)
	fmt.Print("\n")
}
func (n *ConsoleLogger) Fatalf(msg string, args ...interface{}) {
	fmt.Print("FATAL ")
	fmt.Printf(msg, args...)
	fmt.Print("\n")
	os.Exit(1)
}
