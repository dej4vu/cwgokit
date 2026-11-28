package cryptox

import (
	"bytes"
	"encoding/hex"
	"testing"
)

func testKey(t *testing.T) []byte {
	t.Helper()
	key, err := hex.DecodeString("000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f")
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func TestAESGCMEncryptDecrypt(t *testing.T) {
	encryptor, err := NewAESGCM(testKey(t))
	if err != nil {
		t.Fatal(err)
	}
	plaintext := []byte("13800000000")

	ciphertext, err := encryptor.Encrypt(plaintext)
	if err != nil {
		t.Fatal(err)
	}
	decrypted, err := encryptor.Decrypt(ciphertext)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(plaintext, decrypted) {
		t.Fatalf("decrypted %q, want %q", decrypted, plaintext)
	}
}

func TestAESGCMUsesUniqueNonce(t *testing.T) {
	encryptor, err := NewAESGCM(testKey(t))
	if err != nil {
		t.Fatal(err)
	}
	first, err := encryptor.EncryptString("same value")
	if err != nil {
		t.Fatal(err)
	}
	second, err := encryptor.EncryptString("same value")
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(first, second) {
		t.Fatal("encrypting the same value must produce a different ciphertext")
	}
}

func TestAESGCMRejectsTampering(t *testing.T) {
	encryptor, err := NewAESGCM(testKey(t))
	if err != nil {
		t.Fatal(err)
	}
	ciphertext, err := encryptor.EncryptString("private")
	if err != nil {
		t.Fatal(err)
	}
	ciphertext[len(ciphertext)-1] ^= 1
	if _, err := encryptor.Decrypt(ciphertext); err == nil {
		t.Fatal("tampered ciphertext must not decrypt")
	}
}

func TestNewAESGCMKeyLength(t *testing.T) {
	for _, length := range []int{0, 1, 15, 17} {
		if _, err := NewAESGCM(make([]byte, length)); err == nil {
			t.Fatalf("NewAESGCM(length=%d) succeeded, want error", length)
		}
	}
}
