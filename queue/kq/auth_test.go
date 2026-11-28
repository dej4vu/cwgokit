package kq

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/segmentio/kafka-go/sasl/plain"
)

// writeTestCA 生成一个自签 CA 并写入临时文件,返回路径。
func writeTestCA(t *testing.T) string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "kq-test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create certificate: %v", err)
	}
	path := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatalf("write CA file: %v", err)
	}
	return path
}

// P0-5: 配了 CA 就必须校验证书。默认不能 InsecureSkipVerify。
func TestAuthConfig_TLSVerifiesByDefault(t *testing.T) {
	caFile := writeTestCA(t)
	auth := authConfig{CaFile: caFile}

	tlsCfg, err := auth.tlsConfig()
	if err != nil {
		t.Fatalf("tlsConfig: %v", err)
	}
	if tlsCfg.InsecureSkipVerify {
		t.Error("InsecureSkipVerify = true, want false: a configured CA must actually be verified")
	}
	if tlsCfg.RootCAs == nil {
		t.Error("RootCAs = nil, want the configured CA pool")
	}
}

func TestAuthConfig_SkipTLSVerifyIsOptIn(t *testing.T) {
	auth := authConfig{CaFile: writeTestCA(t), SkipTLSVerify: true}

	tlsCfg, err := auth.tlsConfig()
	if err != nil {
		t.Fatalf("tlsConfig: %v", err)
	}
	if !tlsCfg.InsecureSkipVerify {
		t.Error("InsecureSkipVerify = false, want true when SkipTLSVerify is set")
	}
}

// 没有 CA 文件时不启用 TLS(保持未配置 TLS 的集群开箱即用)。
func TestAuthConfig_NoCADisableTLS(t *testing.T) {
	for _, auth := range []authConfig{{}, {Username: "u", Password: "p"}} {
		tlsCfg, err := auth.tlsConfig()
		if err != nil {
			t.Fatalf("tlsConfig: %v", err)
		}
		if tlsCfg != nil {
			t.Errorf("tlsConfig = %+v, want nil when CaFile is empty", tlsCfg)
		}
	}
}

// SkipTLSVerify 但没有 CA:没有可校验的对象,视为配置错误。
func TestAuthConfig_SkipVerifyWithoutCAIsRejected(t *testing.T) {
	auth := authConfig{SkipTLSVerify: true}
	if _, err := auth.tlsConfig(); err == nil {
		t.Error("tlsConfig with SkipTLSVerify but no CaFile should fail: there is nothing to skip")
	}
}

func TestAuthConfig_InvalidCAFileIsRejected(t *testing.T) {
	if _, err := (authConfig{CaFile: filepath.Join(t.TempDir(), "missing.pem")}).tlsConfig(); err == nil {
		t.Error("tlsConfig with a missing CA file should fail")
	}
	bad := filepath.Join(t.TempDir(), "bad.pem")
	_ = os.WriteFile(bad, []byte("not a pem"), 0o600)
	if _, err := (authConfig{CaFile: bad}).tlsConfig(); err == nil {
		t.Error("tlsConfig with a non-PEM CA file should fail")
	}
}

// SASL 只在用户名与密码都提供时启用。
func TestAuthConfig_SASL(t *testing.T) {
	if m := (authConfig{}).saslMechanism(); m != nil {
		t.Errorf("saslMechanism() = %T, want nil without credentials", m)
	}
	if m := (authConfig{Username: "u"}).saslMechanism(); m != nil {
		t.Errorf("saslMechanism() = %T, want nil with only a username", m)
	}
	m := (authConfig{Username: "u", Password: "p"}).saslMechanism()
	plainM, ok := m.(plain.Mechanism)
	if !ok {
		t.Fatalf("saslMechanism() = %T, want plain.Mechanism", m)
	}
	if plainM.Username != "u" || plainM.Password != "p" {
		t.Errorf("plain mechanism = %q/%q, want u/p", plainM.Username, plainM.Password)
	}
}

// 消费端与生产端必须共用同一套认证语义,不能一个有 SASL 另一个没有。
func TestAuthConfig_DialerAndTransportAgree(t *testing.T) {
	caFile := writeTestCA(t)
	auth := authConfig{Username: "u", Password: "p", CaFile: caFile}

	d, err := auth.dialer()
	if err != nil {
		t.Fatalf("dialer: %v", err)
	}
	if d.SASLMechanism == nil {
		t.Error("dialer: SASL not configured")
	}
	if d.TLS == nil || d.TLS.InsecureSkipVerify {
		t.Errorf("dialer: TLS = %+v, want verifying config", d.TLS)
	}

	tr, err := auth.transport()
	if err != nil {
		t.Fatalf("transport: %v", err)
	}
	if tr.SASL == nil {
		t.Error("transport: SASL not configured")
	}
	if tr.TLS == nil || tr.TLS.InsecureSkipVerify {
		t.Errorf("transport: TLS = %+v, want verifying config", tr.TLS)
	}
}

// 没有认证配置时 dialer 为 nil(让 kafka-go 用默认),transport 为 nil(Writer 用 DefaultTransport)。
func TestAuthConfig_EmptyYieldsDefaults(t *testing.T) {
	auth := authConfig{}
	if d, err := auth.dialer(); err != nil || d != nil {
		t.Errorf("dialer() = %v, %v; want nil, nil", d, err)
	}
	if tr, err := auth.transport(); err != nil || tr != nil {
		t.Errorf("transport() = %v, %v; want nil, nil", tr, err)
	}
}

// ProducerConfig 的认证字段必须真正进入 kafka.Writer。
func TestNewKafkaWriter_AuthIsWired(t *testing.T) {
	caFile := writeTestCA(t)
	w := newKafkaWriter(ProducerConfig{
		Brokers: []string{"b:9092"}, Topic: "t",
		SASLUsername: "u", SASLPassword: "p", TLSCAFile: caFile,
	})
	defer w.Close()

	tr, ok := w.Transport.(*kafka.Transport)
	if !ok {
		t.Fatalf("Transport = %T, want *kafka.Transport when auth is configured", w.Transport)
	}
	if tr.SASL == nil || tr.TLS == nil {
		t.Fatalf("transport auth not wired: sasl=%v tls=%v", tr.SASL, tr.TLS)
	}
	if tr.TLS.InsecureSkipVerify {
		t.Error("writer transport: InsecureSkipVerify = true, want false")
	}
}

func TestNewKafkaWriter_NoAuthUsesDefaultTransport(t *testing.T) {
	w := newKafkaWriter(ProducerConfig{Brokers: []string{"b:9092"}, Topic: "t"})
	if w.Transport != nil {
		t.Errorf("Transport = %T, want nil (DefaultTransport) without auth", w.Transport)
	}
}
