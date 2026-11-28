package responsex

import (
	"context"
	"net/http"

	"github.com/dej4vu/cwgokit/bizerr"
	"github.com/dej4vu/cwgokit/hertz/pbjson"

	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/common/hlog"
	"github.com/cloudwego/kitex/pkg/kerrors"
)

const (
	busyMessage   = "服务繁忙，请稍后再试"
	paramsMessage = "请求参数不合法"
)

// SendSuccessResponse 写出统一信封，data 通常是 hertz_gen 里的 proto 响应。
func SendSuccessResponse(ctx context.Context, c *app.RequestContext, _ int, data any) {
	enc := pbjson.Get()
	body, err := enc.Success(data)
	if err != nil {
		hlog.CtxErrorf(ctx, "gateway encode response error: %v", err)
		body = enc.Error(int32(bizerr.ServiceErr), busyMessage)
	}
	c.Data(http.StatusOK, pbjson.ContentType, body)
	pbjson.Put(enc)
}

// SendErrResponse 处理业务分支的错误：业务错误原样透传，其它（RPC 超时、
// 连接失败、服务内部错误等）一律返回“服务繁忙”，不猜测错误文案。
func SendErrResponse(ctx context.Context, c *app.RequestContext, _ int, err error) {
	if err == nil {
		return
	}
	if code, msg, ok := bizError(err); ok {
		hlog.CtxErrorf(ctx, "rpc business error: code=%d message=%s", code, msg)
		sendError(c, code, msg)
		return
	}
	hlog.CtxErrorf(ctx, "gateway error: %v", err)
	sendError(c, int32(bizerr.ServiceErr), busyMessage)
}

// SendBindErrorResponse 处理请求绑定分支的错误：到达这里的错误一定来自
// 客户端请求本身（JSON 非法、字段类型不符、query 解析失败、缺参等），
// 因此固定返回参数错误，不再根据错误文案猜测分类。
func SendBindErrorResponse(ctx context.Context, c *app.RequestContext, err error) {
	if err == nil {
		return
	}
	hlog.CtxErrorf(ctx, "bind request error: %v", err)
	sendError(c, int32(bizerr.Params), paramsMessage)
}

func sendError(c *app.RequestContext, code int32, message string) {
	enc := pbjson.Get()
	body := enc.Error(code, message)
	c.Data(http.StatusOK, pbjson.ContentType, body)
	pbjson.Put(enc)
}

// bizError 提取业务错误码与文案；非业务错误返回 ok=false。
func bizError(err error) (int32, string, bool) {
	if bizErr, ok := kerrors.FromBizStatusError(err); ok {
		return bizErr.BizStatusCode(), bizErr.BizMessage(), true
	}
	return 0, "", false
}
