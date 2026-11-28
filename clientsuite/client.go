package clientsuite

import (
	"fmt"
	"strings"
	"time"

	"github.com/cloudwego/kitex/client"
	"github.com/cloudwego/kitex/pkg/rpcinfo"
	"github.com/cloudwego/kitex/pkg/transmeta"
	"github.com/cloudwego/kitex/transport"
	"github.com/kitex-contrib/obs-opentelemetry/tracing"
	registryEtcd "github.com/kitex-contrib/registry-etcd"
)

type CommonGrpcClientSuite struct {
	CurrentServiceName string
	RegistryAddr       string
}

func (s CommonGrpcClientSuite) Options() ([]client.Option, error) {
	resolver, err := registryEtcd.NewEtcdResolver(strings.Split(s.RegistryAddr, ","))
	if err != nil {
		return nil, fmt.Errorf("create etcd resolver: %w", err)
	}

	return []client.Option{
		client.WithResolver(resolver),
		client.WithMetaHandler(transmeta.ClientHTTP2Handler),
		client.WithTransportProtocol(transport.GRPC),
		client.WithRPCTimeout(30 * time.Second),
		client.WithConnectTimeout(5 * time.Second),
		client.WithClientBasicInfo(&rpcinfo.EndpointBasicInfo{
			ServiceName: s.CurrentServiceName,
		}),
		client.WithSuite(tracing.NewClientSuite()),
	}, nil
}
