package httpapi

import (
	"bytes"
	"crypto"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
)

// Role comes from the verified token only, never from a request body
// (rule 16).
type Role string

const (
	RoleCustomer Role = "customer"
	RoleSupport  Role = "support"
	RoleOpsAdmin Role = "ops_admin"
)

// Principal is the verified caller.
type Principal struct {
	Subject string // user id (UUID); the customerId for customers
	Role    Role
}

// ErrUnauthenticated wraps every token failure. The reason is for logs only;
// the client always gets the same 401 body.
var ErrUnauthenticated = errors.New("unauthenticated")

const maxTokenBytes = 8 << 10

// Verifier checks RS256 JWTs with the standard library only. The
// Orchestrator re-verifies every token itself instead of trusting the
// gateway (rule 16).
type Verifier struct {
	key      *rsa.PublicKey
	issuer   string
	audience string
	leeway   time.Duration
	now      func() time.Time
}

// NewVerifier returns a verifier for tokens signed by key.
func NewVerifier(key *rsa.PublicKey, issuer, audience string, leeway time.Duration) *Verifier {
	return &Verifier{key: key, issuer: issuer, audience: audience, leeway: leeway, now: time.Now}
}

// LoadPublicKey reads an SPKI ("PUBLIC KEY") PEM file with an RSA key of at
// least 2048 bits.
func LoadPublicKey(path string) (*rsa.PublicKey, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read JWT public key: %w", err)
	}
	block, _ := pem.Decode(b)
	if block == nil || block.Type != "PUBLIC KEY" {
		return nil, fmt.Errorf("JWT public key %s: want a PEM \"PUBLIC KEY\" block", path)
	}
	pub, err := x509.ParsePKIXPublicKey(block.Bytes)
	if err != nil {
		return nil, fmt.Errorf("parse JWT public key: %w", err)
	}
	rsaKey, ok := pub.(*rsa.PublicKey)
	if !ok {
		return nil, fmt.Errorf("JWT public key %s is %T, want RSA", path, pub)
	}
	if rsaKey.N.BitLen() < 2048 {
		return nil, fmt.Errorf("JWT public key is %d bits, want >= 2048", rsaKey.N.BitLen())
	}
	return rsaKey, nil
}

type jwtHeader struct {
	Alg string `json:"alg"`
	Typ string `json:"typ"`
}

type jwtClaims struct {
	Sub  string          `json:"sub"`
	Role string          `json:"role"`
	Iss  string          `json:"iss"`
	Aud  json.RawMessage `json:"aud"` // a string or an array of strings (RFC 7519)
	Exp  *float64        `json:"exp"`
	Nbf  *float64        `json:"nbf"`
	Iat  *float64        `json:"iat"`
}

func fail(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrUnauthenticated, fmt.Sprintf(format, args...))
}

// Verify checks the token and returns the caller. Checks, in order:
// structure, alg=RS256 exactly (so "none" and an HS256 token "signed" with
// the public key are refused), the signature over the exact bytes received,
// then exp (required), nbf, iat, iss, aud, sub (UUID) and role.
func (v *Verifier) Verify(token string) (Principal, error) {
	if len(token) == 0 || len(token) > maxTokenBytes {
		return Principal{}, fail("token missing or too large")
	}
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return Principal{}, fail("token must have 3 parts")
	}

	var h jwtHeader
	if err := decodeSegment(parts[0], &h); err != nil {
		return Principal{}, fail("header: %v", err)
	}
	if h.Alg != "RS256" {
		return Principal{}, fail("alg %q not allowed", h.Alg)
	}
	if h.Typ != "" && h.Typ != "JWT" {
		return Principal{}, fail("typ %q not allowed", h.Typ)
	}

	sig, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return Principal{}, fail("signature encoding")
	}
	digest := sha256.Sum256([]byte(parts[0] + "." + parts[1]))
	if err := rsa.VerifyPKCS1v15(v.key, crypto.SHA256, digest[:], sig); err != nil {
		return Principal{}, fail("bad signature")
	}

	// Only now, with an authentic payload, are the claims parsed.
	var c jwtClaims
	if err := decodeSegment(parts[1], &c); err != nil {
		return Principal{}, fail("claims: %v", err)
	}
	now := v.now()
	if c.Exp == nil {
		return Principal{}, fail("exp missing")
	}
	if now.After(unix(*c.Exp).Add(v.leeway)) {
		return Principal{}, fail("token expired")
	}
	if c.Nbf != nil && now.Before(unix(*c.Nbf).Add(-v.leeway)) {
		return Principal{}, fail("token not valid yet")
	}
	if c.Iat != nil && unix(*c.Iat).After(now.Add(v.leeway)) {
		return Principal{}, fail("token issued in the future")
	}
	if c.Iss != v.issuer {
		return Principal{}, fail("issuer %q", c.Iss)
	}
	if !audienceContains(c.Aud, v.audience) {
		return Principal{}, fail("audience")
	}
	if _, err := uuid.Parse(c.Sub); err != nil || len(c.Sub) != 36 {
		return Principal{}, fail("sub is not a UUID")
	}
	role := Role(c.Role)
	if !slices.Contains([]Role{RoleCustomer, RoleSupport, RoleOpsAdmin}, role) {
		return Principal{}, fail("role %q", c.Role)
	}
	return Principal{Subject: strings.ToLower(c.Sub), Role: role}, nil
}

func decodeSegment(seg string, v any) error {
	b, err := base64.RawURLEncoding.DecodeString(seg)
	if err != nil {
		return errors.New("not base64url")
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	if err := dec.Decode(v); err != nil {
		return errors.New("not a JSON object")
	}
	return nil
}

func audienceContains(raw json.RawMessage, want string) bool {
	var one string
	if json.Unmarshal(raw, &one) == nil {
		return one == want
	}
	var many []string
	if json.Unmarshal(raw, &many) == nil {
		return slices.Contains(many, want)
	}
	return false
}

func unix(sec float64) time.Time {
	return time.Unix(0, int64(sec*float64(time.Second)))
}
