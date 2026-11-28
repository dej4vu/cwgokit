package serversuite

import (
	"context"
	"io"
	"testing"

	"github.com/cloudwego/kitex/pkg/remote/trans/nphttp2/metadata"
	"github.com/cloudwego/kitex/pkg/streaming"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const testRegistryAddr = "127.0.0.1:2379"

func TestCommonServerSuiteOptions(t *testing.T) {
	base := CommonServerSuite{CurrentServiceName: "svc", RegistryAddr: testRegistryAddr}
	opts, err := base.Options()
	require.NoError(t, err)
	require.NotEmpty(t, opts)

	withConfigCenter := CommonServerSuite{
		CurrentServiceName: "svc",
		RegistryAddr:       testRegistryAddr,
		ConfigCenterNodes:  []string{testRegistryAddr},
	}
	ccOpts, err := withConfigCenter.Options()
	require.NoError(t, err)
	assert.Len(t, ccOpts, len(opts)+1)
}

func TestCommonServerSuiteIgnoresEnv(t *testing.T) {
	t.Setenv("CONFIG_CENTER_ENABLED", "true")
	t.Setenv("CONFIG_CENTER_NODES", "10.0.0.1:2379")

	suite := CommonServerSuite{CurrentServiceName: "svc", RegistryAddr: testRegistryAddr}
	opts, err := suite.Options()
	require.NoError(t, err)
	assert.NotEmpty(t, opts)
}

func TestLoggingMiddlewareUnary(t *testing.T) {
	called := false
	next := func(ctx context.Context, req, resp any) error {
		called = true
		return nil
	}
	mw := LoggingMiddleware(next)
	require.NoError(t, mw(context.Background(), struct{}{}, struct{}{}))
	assert.True(t, called)
}

func TestLoggingMiddlewareStreamingRequest(t *testing.T) {
	called := false
	next := func(ctx context.Context, req, resp any) error {
		called = true
		return io.EOF
	}
	mw := LoggingMiddleware(next)
	err := mw(context.Background(), &streaming.Args{}, struct{}{})
	require.ErrorIs(t, err, io.EOF)
	assert.True(t, called)
}

func TestStreamMiddlewares(t *testing.T) {
	stream := &fakeStream{ctx: context.Background()}

	recv := logStreamRecvMiddleware(func(stream streaming.Stream, message any) error {
		return nil
	})
	require.NoError(t, recv(stream, struct{}{}))
	recvEOF := logStreamRecvMiddleware(func(stream streaming.Stream, message any) error {
		return io.EOF
	})
	require.ErrorIs(t, recvEOF(stream, struct{}{}), io.EOF)

	send := logStreamSendMiddleware(func(stream streaming.Stream, message any) error {
		return nil
	})
	require.NoError(t, send(stream, struct{}{}))
}

func TestStreamContextWithoutStream(t *testing.T) {
	assert.NotNil(t, streamContext(nil))
	assert.NotNil(t, streamContext(&fakeStream{}))
}

type fakeStream struct {
	ctx context.Context
}

func (s *fakeStream) SetHeader(metadata.MD) error  { return nil }
func (s *fakeStream) SendHeader(metadata.MD) error { return nil }
func (s *fakeStream) SetTrailer(metadata.MD)       {}
func (s *fakeStream) Header() (metadata.MD, error) { return nil, nil }
func (s *fakeStream) Trailer() metadata.MD         { return nil }
func (s *fakeStream) Context() context.Context     { return s.ctx }
func (s *fakeStream) RecvMsg(any) error            { return nil }
func (s *fakeStream) SendMsg(any) error            { return nil }
func (s *fakeStream) Close() error                 { return nil }
