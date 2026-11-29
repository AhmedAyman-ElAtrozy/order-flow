package httpapi

import (
	"crypto"
	"crypto/hmac"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

var (
	keyOnce          sync.Once
	testKey, otherKy *rsa.PrivateKey
)

func keys(t *testing.T) (*rsa.PrivateKey, *rsa.PrivateKey) {
	t.Helper()
	keyOnce.Do(func() {
		testKey, _ = rsa.GenerateKey(rand.Reader, 2048)
		otherKy, _ = rsa.GenerateKey(rand.Reader, 2048)
	})
	return testKey, otherKy
}

func b64(v any) string {
	b, _ := json.Marshal(v)
	return base64.RawURLEncoding.EncodeToString(b)
}

func signRS256(key *rsa.PrivateKey, header, claims any) string {
	in := b64(header) + "." + b64(claims)
	d := sha256.Sum256([]byte(in))
	sig, _ := rsa.SignPKCS1v15(rand.Reader, key, crypto.SHA256, d[:])
	return in + "." + base64.RawURLEncoding.EncodeToString(sig)
}

var fixedNow = time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)

func validClaims() map[string]any {
	return map[string]any{
		"sub":  "3f1c9e2a-6b7d-4e58-a1c3-9d2e4f6b8a01",
		"role": "customer",
		"iss":  "orderflow-api-identity",
		"aud":  "orderflow",
		"iat":  fixedNow.Unix(),
		"exp":  fixedNow.Add(15 * time.Minute).Unix(),
	}
}

func verifier(t *testing.T) *Verifier {
	k, _ := keys(t)
	v := NewVerifier(&k.PublicKey, "orderflow-api-identity", "orderflow", 30*time.Second)
	v.now = func() time.Time { return fixedNow }
	return v
}

func TestVerifyValidToken(t *testing.T) {
	k, _ := keys(t)
	p, err := verifier(t).Verify(signRS256(k, map[string]string{"alg": "RS256", "typ": "JWT"}, validClaims()))
	if err != nil {
		t.Fatal(err)
	}
	if p.Subject != "3f1c9e2a-6b7d-4e58-a1c3-9d2e4f6b8a01" || p.Role != RoleCustomer {
		t.Fatalf("principal %+v", p)
	}
	// aud may also be an array.
	c := validClaims()
	c["aud"] = []string{"other", "orderflow"}
	if _, err := verifier(t).Verify(signRS256(k, map[string]string{"alg": "RS256"}, c)); err != nil {
		t.Fatalf("aud array: %v", err)
	}
}

func TestVerifyRejects(t *testing.T) {
	k, other := keys(t)
	hdr := map[string]string{"alg": "RS256", "typ": "JWT"}
	with := func(edit func(map[string]any)) string {
		c := validClaims()
		edit(c)
		return signRS256(k, hdr, c)
	}
	valid := signRS256(k, hdr, validClaims())
	parts := strings.Split(valid, ".")

	// alg confusion: an HS256 token whose HMAC key is the public key bytes.
	pubDER, _ := x509.MarshalPKIXPublicKey(&k.PublicKey)
	hsIn := b64(map[string]string{"alg": "HS256", "typ": "JWT"}) + "." + b64(validClaims())
	mac := hmac.New(sha256.New, pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: pubDER}))
	mac.Write([]byte(hsIn))
	hs256 := hsIn + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil))

	tests := map[string]string{
		"empty":            "",
		"two parts":        parts[0] + "." + parts[1],
		"garbage":          "a.b.c",
		"alg none":         b64(map[string]string{"alg": "none"}) + "." + parts[1] + ".",
		"alg HS256":        hs256,
		"signed by other":  signRS256(other, hdr, validClaims()),
		"tampered payload": parts[0] + "." + b64(map[string]any{"sub": validClaims()["sub"], "role": "ops_admin", "iss": "orderflow-api-identity", "aud": "orderflow", "exp": fixedNow.Add(time.Hour).Unix()}) + "." + parts[2],
		"expired":          with(func(c map[string]any) { c["exp"] = fixedNow.Add(-time.Minute).Unix() }),
		"no exp":           with(func(c map[string]any) { delete(c, "exp") }),
		"not yet valid":    with(func(c map[string]any) { c["nbf"] = fixedNow.Add(time.Minute).Unix() }),
		"issued in future": with(func(c map[string]any) { c["iat"] = fixedNow.Add(time.Hour).Unix() }),
		"wrong issuer":     with(func(c map[string]any) { c["iss"] = "evil" }),
		"wrong audience":   with(func(c map[string]any) { c["aud"] = "someone-else" }),
		"sub not uuid":     with(func(c map[string]any) { c["sub"] = "alice" }),
		"unknown role":     with(func(c map[string]any) { c["role"] = "admin" }),
		"no role":          with(func(c map[string]any) { delete(c, "role") }),
		"typ not JWT":      signRS256(k, map[string]string{"alg": "RS256", "typ": "JWE"}, validClaims()),
	}
	for name, tok := range tests {
		t.Run(name, func(t *testing.T) {
			if _, err := verifier(t).Verify(tok); !errors.Is(err, ErrUnauthenticated) {
				t.Fatalf("err = %v, want ErrUnauthenticated", err)
			}
		})
	}
}

func TestVerifyLeeway(t *testing.T) {
	k, _ := keys(t)
	c := validClaims()
	c["exp"] = fixedNow.Add(-20 * time.Second).Unix() // inside the 30s leeway
	if _, err := verifier(t).Verify(signRS256(k, map[string]string{"alg": "RS256"}, c)); err != nil {
		t.Fatalf("within leeway: %v", err)
	}
}

func TestLoadPublicKey(t *testing.T) {
	k, _ := keys(t)
	dir := t.TempDir()
	der, _ := x509.MarshalPKIXPublicKey(&k.PublicKey)
	good := filepath.Join(dir, "public.pem")
	os.WriteFile(good, pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der}), 0o600)
	if got, err := LoadPublicKey(good); err != nil || got.N.Cmp(k.PublicKey.N) != 0 {
		t.Fatalf("load: %v", err)
	}
	bad := filepath.Join(dir, "private.pem")
	privDER, _ := x509.MarshalPKCS8PrivateKey(k)
	os.WriteFile(bad, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: privDER}), 0o600)
	if _, err := LoadPublicKey(bad); err == nil {
		t.Fatal("a private key file must be refused")
	}
	if _, err := LoadPublicKey(filepath.Join(dir, "missing.pem")); err == nil {
		t.Fatal("missing file must fail")
	}
}
