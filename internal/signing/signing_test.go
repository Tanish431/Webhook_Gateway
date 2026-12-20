package signing

import (
	"errors"
	"testing"
	"time"
)

func TestSignVerifyRoundTrip(t *testing.T) {
	secret := "whsec_test"
	body := []byte(`{"id":"evt_1"}`)
	now := time.Unix(1_700_000_000, 0)

	header := Sign(secret, now, body)
	ts, err := Verify(secret, header, body, 5*time.Minute, now.Add(time.Minute))
	if err != nil {
		t.Fatalf("verify: %v", err)
	}
	if !ts.Equal(now) {
		t.Fatalf("timestamp = %v, want %v", ts, now)
	}
}

func TestVerifyRejectsTampering(t *testing.T) {
	secret := "whsec_test"
	body := []byte(`{"id":"evt_1"}`)
	now := time.Unix(1_700_000_000, 0)
	header := Sign(secret, now, body)

	cases := []struct {
		name   string
		secret string
		header string
		body   []byte
	}{
		{"wrong secret", "other", header, body},
		{"tampered body", secret, header, []byte(`{"id":"evt_2"}`)},
		{"missing header", secret, "", body},
		{"malformed header", secret, "garbage", body},
		{"no v1", secret, "t=1700000000", body},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := Verify(tc.secret, tc.header, tc.body, 5*time.Minute, now); err == nil {
				t.Fatal("expected error")
			}
		})
	}
}

func TestVerifyRejectsStaleTimestamp(t *testing.T) {
	secret := "whsec_test"
	body := []byte(`{}`)
	signedAt := time.Unix(1_700_000_000, 0)
	header := Sign(secret, signedAt, body)

	_, err := Verify(secret, header, body, 5*time.Minute, signedAt.Add(5*time.Minute+time.Second))
	if !errors.Is(err, ErrTimestampOutOfTolerance) {
		t.Fatalf("err = %v, want ErrTimestampOutOfTolerance", err)
	}
}

func TestVerifyAcceptsAnyMatchingV1(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	body := []byte(`{}`)
	good := Sign("current", now, body)
	// Simulate rotation: an old signature listed before the valid one.
	header := "t=1700000000,v1=deadbeef," + good[len("t=1700000000,"):]

	if _, err := Verify("current", header, body, 5*time.Minute, now); err != nil {
		t.Fatalf("verify: %v", err)
	}
}
