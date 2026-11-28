package responsex

import (
	"sync"

	"github.com/dej4vu/cwgokit/hertz/pbjson"

	"github.com/cloudwego/hertz/pkg/app/server/binding"
	hjson "github.com/cloudwego/hertz/pkg/common/json"
	"google.golang.org/protobuf/proto"
)

var bindConfigOnce sync.Once

// bindConfig 是进程级的绑定配置：UseThirdPartyJSONUnmarshaler 替换的是 hertz
// 的包级 JSON 解码器，天然是全局生效，因此这里只安装一次并复用同一个实例。
var bindConfig *binding.BindConfig

// BindConfig 返回网关的请求绑定配置，作为 server.New 的 option 传入：
//
//	server.New(utils.BindConfig(), server.WithHostPorts(...))
//
// JSON body 的 proto 消息走 protojson：64 位整数同时接受字符串与数字；
// 非 proto 目标仍回退到 hertz 原有的 sonic/encoding/json。
//
// 影响范围是 c.BindAndValidate 的 JSON body 绑定；c.BindJSON 走 hjson.NewDecoder，
// 不在覆盖范围内，网关请求统一用 BindAndValidate。
func BindConfig() *binding.BindConfig {
	bindConfigOnce.Do(func() {
		fallback := hjson.Unmarshal
		bindConfig = binding.NewBindConfig()
		bindConfig.UseThirdPartyJSONUnmarshaler(func(data []byte, v any) error {
			if m, ok := v.(proto.Message); ok {
				return pbjson.UnmarshalProto(data, m)
			}
			return fallback(data, v)
		})
	})
	return bindConfig
}
