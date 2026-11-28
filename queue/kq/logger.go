package kq

import (
	"fmt"
	"strings"

	"github.com/cloudwego/kitex/pkg/klog"
	"github.com/segmentio/kafka-go"
)

// kafka-go 的 Reader/Writer 内部通过 Logger / ErrorLogger 上报底层事件,
// 不设置这两个字段时事件全部被静默。这里桥接到 klog,使下列信息可见:
//
//   - 消费端:分区订阅(rebalance 分配)、offset seek、broker 读取失败(网络重连)、
//     分区 reader 重建、消费组协调错误、offset 越界。
//   - 生产端:写入失败重试、写退避(backoff)。
//
// 注入点见 config.go(toReaderConfig) 与 pusher.go(NewPusher)。
var (
	kafkaInfoLogger = kafka.LoggerFunc(func(format string, args ...any) {
		msg := strings.TrimRight(fmt.Sprintf(format, args...), "\n\r ") // 部分 kafka-go 格式串以 "\n" 结尾
		// kafka-go 长轮询空闲心跳:分区在 MaxWait 内无新消息时 broker 返回空(协议 code 7),
		// 属正常现象,但每 MaxWait 每分区一条会刷屏,降级到 DEBUG。其余 INFO 事件(rebalance
		// 订阅/seek、消费组 loop 等)与 ErrorLogger 不受影响。
		if strings.HasPrefix(format, "no messages received from kafka within the allocated time") {
			klog.Debugf("[kq] %s", msg)
			return
		}
		klog.Infof("[kq] %s", msg)
	})
	kafkaErrorLogger = kafka.LoggerFunc(func(format string, args ...any) {
		klog.Errorf("[kq] %s", strings.TrimRight(fmt.Sprintf(format, args...), "\n\r "))
	})
)
