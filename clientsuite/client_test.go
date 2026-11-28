package clientsuite

import (
	"reflect"
	"testing"
	"time"

	"github.com/cloudwego/kitex/client"
	"github.com/cloudwego/kitex/pkg/rpcinfo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCommonGrpcClientSuiteOptions(t *testing.T) {
	suite := CommonGrpcClientSuite{
		CurrentServiceName: "svc",
		RegistryAddr:       "127.0.0.1:2379",
	}
	opts, err := suite.Options()
	require.NoError(t, err)
	require.NotEmpty(t, opts)

	applied := applyOptions(t, opts)
	assert.Equal(t, 30*time.Second, applied.Configs.RPCTimeout())
	assert.Equal(t, 5*time.Second, applied.Configs.ConnectTimeout())
}

// applyOptions 初始化 Kitex Options 的必要字段，再应用 suite 返回的选项。
// Options.Locks 的类型未导出，这里通过反射分配零值。
func applyOptions(t *testing.T, opts []client.Option) *client.Options {
	t.Helper()
	target := &client.Options{Configs: rpcinfo.NewRPCConfig()}
	locks := reflect.ValueOf(target).Elem().FieldByName("Locks")
	require.True(t, locks.IsValid())
	require.True(t, locks.CanSet())
	locks.Set(reflect.New(locks.Type().Elem()))
	target.Apply(opts)
	return target
}
