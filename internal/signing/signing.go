// Package signing implements the timestamped HMAC-SHA256 header scheme.
//
// The format is "t=<unix seconds>,v1=<hex hmac>" where the MAC is computed over
// "<t>.<body>". Stripe uses exactly this scheme for its Stripe-Signature header,
// and the gateway reuses it for the delivery we send to destinations (signed
// with the gateway's own secret instead of the provider's).
package signing

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

var (
	ErrInvalidSignature        = errors.New("invalid signature")
	ErrTimestampOutOfTolerance = errors.New("signature timestamp outside tolerance")
)

// Sign returns a signature header value for body at time t.
func Sign(secret string, t time.Time, body []byte) string {
	ts := strconv.FormatInt(t.Unix(), 10)
	return "t=" + ts + ",v1=" + compute(secret, ts, body)
}

func compute(secret, ts string, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(ts))
	mac.Write([]byte("."))
	mac.Write(body)
	return hex.EncodeToString(mac.Sum(nil))
}

// HMACHex returns the lowercase hex HMAC-SHA256 of body with secret. It is the
// scheme Razorpay and GitHub use for their webhook signatures.
func HMACHex(secret string, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(body)
	return hex.EncodeToString(mac.Sum(nil))
}

// VerifyHMACHex checks a hex HMAC-SHA256 signature (no timestamp) in constant
// time. Some providers send it bare (Razorpay) and some prefixed with
// "sha256=" (GitHub); callers strip any prefix before calling.
func VerifyHMACHex(secret string, body []byte, sigHex string) error {
	if sigHex == "" {
		return fmt.Errorf("%w: missing signature", ErrInvalidSignature)
	}
	expected := HMACHex(secret, body)
	if !hmac.Equal([]byte(strings.ToLower(sigHex)), []byte(expected)) {
		return ErrInvalidSignature
	}
	return nil
}

// Verify checks header against body and returns the timestamp carried in the
// header. Multiple v1 signatures are tolerated (secret rotation). When
// tolerance > 0, the timestamp must be within tolerance of now.
func Verify(secret, header string, body []byte, tolerance time.Duration, now time.Time) (time.Time, error) {
	if header == "" {
		return time.Time{}, fmt.Errorf("%w: missing signature header", ErrInvalidSignature)
	}

	var tsPart string
	var signatures []string
	for _, part := range strings.Split(header, ",") {
		k, v, ok := strings.Cut(strings.TrimSpace(part), "=")
		if !ok {
			continue
		}
		switch k {
		case "t":
			tsPart = v
		case "v1":
			signatures = append(signatures, v)
		}
	}
	if tsPart == "" || len(signatures) == 0 {
		return time.Time{}, fmt.Errorf("%w: malformed signature header", ErrInvalidSignature)
	}

	tsUnix, err := strconv.ParseInt(tsPart, 10, 64)
	if err != nil {
		return time.Time{}, fmt.Errorf("%w: bad timestamp", ErrInvalidSignature)
	}
	ts := time.Unix(tsUnix, 0).UTC()

	expected := compute(secret, tsPart, body)
	matched := false
	for _, sig := range signatures {
		if hmac.Equal([]byte(sig), []byte(expected)) {
			matched = true
		}
	}
	if !matched {
		return time.Time{}, ErrInvalidSignature
	}
	if tolerance > 0 {
		diff := now.Sub(ts)
		if diff < 0 {
			diff = -diff
		}
		if diff > tolerance {
			return time.Time{}, ErrTimestampOutOfTolerance
		}
	}
	return ts, nil
}
