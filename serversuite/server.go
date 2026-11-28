// Copyright 2024 CloudWeGo Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package serversuite

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/cloudwego/kitex/pkg/endpoint"
	"github.com/cloudwego/kitex/pkg/klog"
	"github.com/cloudwego/kitex/pkg/rpcinfo"
	"github.com/cloudwego/kitex/pkg/streaming"
	"github.com/cloudwego/kitex/pkg/transmeta"
	"github.com/cloudwego/kitex/pkg/utils/kitexutil"
	"github.com/cloudwego/kitex/server"

	"github.com/kitex-contrib/config-etcd/etcd"
	"github.com/kitex-contrib/registry-etcd/retry"

	etcdServer "github.com/kitex-contrib/config-etcd/server"
	"github.com/kitex-contrib/obs-opentelemetry/tracing"
	registryEtcd "github.com/kitex-contrib/registry-etcd"

	"github.com/dej4vu/cwgokit/logx"
)

type CommonServerSuite struct {
	CurrentServiceName string
	RegistryAddr       string
	// ConfigCenterNodes 为配置中心 etcd 节点；为空时不启用配置中心。
	ConfigCenterNodes []string
}

func (s CommonServerSuite) Options() ([]server.Option, error) {
	opts := []server.Option{
		server.WithMetaHandler(transmeta.ServerHTTP2Handler),
	}

	retryConf := retry.NewRetryConfig(
		retry.WithMaxAttemptTimes(0), // 0 表示无限次尝试
		retry.WithObserveDelay(30*time.Second),
		retry.WithRetryDelay(10*time.Second),
	)

	r, err := registryEtcd.NewEtcdRegistryWithRetry(strings.Split(s.RegistryAddr, ","), retryConf)
	if err != nil {
		return nil, fmt.Errorf("create etcd registry: %w", err)
	}

	opts = append(opts, server.WithRegistry(r))

	if len(s.ConfigCenterNodes) > 0 {
		etcdClient, err := etcd.NewClient(etcd.Options{Node: s.ConfigCenterNodes})
		if err != nil {
			return nil, fmt.Errorf("create config center client: %w", err)
		}
		opts = append(opts, server.WithSuite(etcdServer.NewSuite(s.CurrentServiceName, etcdClient)))
	}

	opts = append(opts,
		server.WithCompatibleMiddlewareForUnary(),
		server.WithMiddleware(LoggingMiddleware),
		//nolint:staticcheck // streamx 会改变 stream API；当前镜像仍使用兼容模式
		server.WithRecvMiddleware(logStreamRecvMiddleware),
		//nolint:staticcheck // streamx 会改变 stream API；当前镜像仍使用兼容模式
		server.WithSendMiddleware(logStreamSendMiddleware),
	)

	opts = append(opts,
		server.WithServerBasicInfo(&rpcinfo.EndpointBasicInfo{
			ServiceName: s.CurrentServiceName,
		}),
		server.WithSuite(tracing.NewServerSuite()),
	)

	return opts, nil
}

// LoggingMiddleware logs unary request/response payloads and streaming lifecycle.
func LoggingMiddleware(next endpoint.Endpoint) endpoint.Endpoint {
	return func(ctx context.Context, req, resp any) (err error) {
		method := rpcMethodName(ctx)
		startTime := time.Now()

		if _, streamingReq := req.(*streaming.Args); streamingReq {
			klog.CtxInfof(ctx,
				"[Kitex-Server-Trace] RPC method: %s, request: <streaming request; logged by RecvMsg middleware>",
				method)
		} else {
			// A Kitex middleware receives XXXArgs/XXXResult wrappers rather than
			// the business payload itself. Unwrap them before formatting the log.
			realReq := kitexutil.GetRealReqFromKitexArgs(req)
			if realReq == nil {
				realReq = req
			}
			klog.CtxInfof(ctx, "[Kitex-Server-Trace] RPC method: %s, request: %s",
				method, logx.FormatRPCPayload(realReq))
		}

		err = next(ctx, req, resp)

		if _, streamingReq := req.(*streaming.Args); streamingReq {
			klog.CtxInfof(ctx,
				"[Kitex-Server-Trace] RPC method: %s, duration: %.3fs, response: <streaming response; logged by SendMsg middleware>, error: %v",
				method, time.Since(startTime).Seconds(), err)
		} else {
			realResp := kitexutil.GetRealRespFromKitexResult(resp)
			if realResp == nil {
				realResp = resp
			}
			klog.CtxInfof(ctx, "[Kitex-Server-Trace] RPC method: %s, duration: %.3fs, response: %s, error: %v",
				method, time.Since(startTime).Seconds(), logx.FormatRPCPayload(realResp), err)
		}
		return err
	}
}

func logStreamRecvMiddleware(next endpoint.RecvEndpoint) endpoint.RecvEndpoint {
	return func(stream streaming.Stream, message any) error {
		ctx := streamContext(stream)
		err := next(stream, message)
		if errors.Is(err, io.EOF) {
			return err
		}

		klog.CtxInfof(ctx,
			"[Kitex-Server-Trace] RPC method: %s, stream request: %s, error: %v",
			rpcMethodName(ctx), logx.FormatRPCPayload(message), err)
		return err
	}
}

func logStreamSendMiddleware(next endpoint.SendEndpoint) endpoint.SendEndpoint {
	return func(stream streaming.Stream, message any) error {
		ctx := streamContext(stream)
		err := next(stream, message)
		klog.CtxInfof(ctx,
			"[Kitex-Server-Trace] RPC method: %s, stream response: %s, error: %v",
			rpcMethodName(ctx), logx.FormatRPCPayload(message), err)
		return err
	}
}

func streamContext(stream streaming.Stream) context.Context {
	if stream == nil {
		return context.Background()
	}
	if ctx := stream.Context(); ctx != nil {
		return ctx
	}
	return context.Background()
}

func rpcMethodName(ctx context.Context) string {
	if ri := rpcinfo.GetRPCInfo(ctx); ri != nil && ri.Invocation() != nil {
		return ri.Invocation().MethodName()
	}
	return "unknown"
}
