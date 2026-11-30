package kq

import (
	"fmt"
	"strings"

	"github.com/dej4vu/cwgokit/logx"
	"github.com/segmentio/kafka-go"
)

// kafka-go 的 Reader/Writer 内部通过 Logger / ErrorLogger 上报底层事件,
// 不设置这两个字段时事件全部被静默。这里桥接到 logx,使下列信息可见:
//
//   - 消费端:分区订阅(rebalance 分配)、offset seek、broker 读取失败(网络重连)、
//     分区 reader 重建、消费组协调错误、offset 越界。
//   - 生产端:写入失败重试、写退避(backoff)。
//
// 注入点见 config.go(toReaderConfig) 与 pusher.go(NewPusher)。
var (
	kafkaInfoLogger = kafka.LoggerFunc(func(format string, args ...any) {
		msg := kafkaLogMessage(format, args...)
		// kafka-go 长轮询空闲心跳:分区在 MaxWait 内无新消息时 broker 返回空(协议 code 7),
		// 属正常现象,但每 MaxWait 每分区一条会刷屏,降级到 DEBUG。其余 INFO 事件(rebalance
		// 订阅/seek、消费组 loop 等)与 ErrorLogger 不受影响。
		if strings.HasPrefix(format, "no messages received from kafka within the allocated time") {
			logx.Debugf("[kq] %s", msg)
			return
		}
		logx.Infof("[kq] %s", msg)
	})
	kafkaErrorLogger = kafka.LoggerFunc(func(format string, args ...any) {
		logx.Errorf("[kq] %s", kafkaLogMessage(format, args...))
	})
)

// kafkaLogMessage 把 kafka-go 的多行内部事件压成一行。kafka-go 的部分消息
// (例如 committed offsets 的 topic/partition 列表)用 "\n" 和 "\t" 排版,
// 直接落日志会被拆成多条,也不利于日志采集按行解析。
func kafkaLogMessage(format string, args ...any) string {
	return strings.Join(strings.Fields(fmt.Sprintf(format, args...)), " ")
}
