package kq

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"

	"github.com/segmentio/kafka-go"
	"github.com/segmentio/kafka-go/sasl"
	"github.com/segmentio/kafka-go/sasl/plain"

	"github.com/dej4vu/cwgokit/logx"
)

// authConfig 是消费端与生产端共用的认证配置,保证两者对 SASL/TLS 的语义一致。
// 零值表示"无认证":dialer/transport 返回 nil,交给 kafka-go 的默认实现。
type authConfig struct {
	// Username / Password SASL/PLAIN 凭证,两者都非空才启用。
	Username string
	Password string
	// CaFile CA 证书文件路径。非空时启用 TLS,并用它校验 broker 证书。
	CaFile string
	// SkipTLSVerify 跳过证书校验,仅用于开发/自签环境。没有 CaFile 时是配置错误。
	SkipTLSVerify bool
	// label 用于日志,标明这份配置属于哪个 topic。
	label string
}

// saslMechanism 返回 SASL 机制;未配置凭证时返回 nil。
func (a authConfig) saslMechanism() sasl.Mechanism {
	if a.Username == "" || a.Password == "" {
		return nil
	}
	return plain.Mechanism{Username: a.Username, Password: a.Password}
}

// tlsConfig 返回 TLS 配置;未配置 CA 时返回 nil。
// 默认校验 broker 证书,只有显式 SkipTLSVerify 才跳过。
func (a authConfig) tlsConfig() (*tls.Config, error) {
	if a.CaFile == "" {
		if a.SkipTLSVerify {
			return nil, errors.New("kq: SkipTLSVerify requires CaFile: there is nothing to skip without a CA")
		}
		return nil, nil
	}

	caCert, err := os.ReadFile(a.CaFile)
	if err != nil {
		return nil, fmt.Errorf("kq: read CA file %q: %w", a.CaFile, err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caCert) {
		return nil, fmt.Errorf("kq: no valid PEM certificate in CA file %q", a.CaFile)
	}

	if a.SkipTLSVerify {
		logx.Warnf("[kq] TLS certificate verification is DISABLED (SkipTLSVerify), topic: %s, ca: %s "+
			"—— 仅应在开发/自签环境使用", a.label, a.CaFile)
	}
	return &tls.Config{RootCAs: pool, InsecureSkipVerify: a.SkipTLSVerify}, nil // #nosec G402 -- explicit opt-in for dev/self-signed environments
}

// dialer 返回消费端(kafka.Reader)使用的拨号器。无认证时返回 nil。
func (a authConfig) dialer() (*kafka.Dialer, error) {
	mechanism := a.saslMechanism()
	if mechanism == nil && a.CaFile == "" {
		return nil, nil
	}

	tlsCfg, err := a.tlsConfig()
	if err != nil {
		return nil, err
	}
	d := &kafka.Dialer{SASLMechanism: mechanism, TLS: tlsCfg}
	a.logEnabled()
	return d, nil
}

// transport 返回生产端(kafka.Writer)使用的传输层。无认证时返回 nil,Writer 使用 DefaultTransport。
func (a authConfig) transport() (*kafka.Transport, error) {
	mechanism := a.saslMechanism()
	if mechanism == nil && a.CaFile == "" {
		return nil, nil
	}

	tlsCfg, err := a.tlsConfig()
	if err != nil {
		return nil, err
	}
	a.logEnabled()
	return &kafka.Transport{SASL: mechanism, TLS: tlsCfg}, nil
}

func (a authConfig) logEnabled() {
	if a.saslMechanism() != nil {
		logx.Infof("[kq] SASL enabled, topic: %s", a.label)
	}
	if a.CaFile != "" {
		logx.Infof("[kq] TLS enabled with CA %s (verify=%v), topic: %s",
			a.CaFile, !a.SkipTLSVerify, a.label)
	}
}
