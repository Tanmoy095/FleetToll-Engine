package kafkaredrive

import (
	"bytes"
	"testing"
)

func TestSignAndVerifySourceMetadata(t *testing.T) {
	key := bytes.Repeat([]byte{0x42}, 32)
	source := Source{Topic: "obudata", Partition: 3, Offset: 91, TimestampUnixNano: 1796900000000000000}
	messageKey := []byte("7:8142")
	payload := []byte(`{"tenantID":7,"obuID":8142,"lat":23.7,"long":90.4}`)
	signature, err := Sign(key, source, messageKey, payload)
	if err != nil {
		t.Fatal(err)
	}
	if !Verify(key, source, messageKey, payload, signature) {
		t.Fatal("signature did not verify for original source and payload")
	}

	tampered := append([]byte(nil), payload...)
	tampered[len(tampered)-2] ^= 1
	if Verify(key, source, messageKey, tampered, signature) {
		t.Fatal("signature verified after payload tampering")
	}
	changedSource := source
	changedSource.Offset++
	if Verify(key, changedSource, messageKey, payload, signature) {
		t.Fatal("signature verified after source-coordinate tampering")
	}
}

func TestSignRequiresStrongKeyAndValidSource(t *testing.T) {
	source := Source{Topic: "obudata", Partition: 0, Offset: 1, TimestampUnixNano: 1}
	if _, err := Sign([]byte("short"), source, nil, []byte("event")); err == nil {
		t.Fatal("Sign accepted a key shorter than 32 bytes")
	}
	if _, err := Sign(bytes.Repeat([]byte{1}, 32), Source{Topic: "../other", Partition: 0, Offset: 1, TimestampUnixNano: 1}, nil, []byte("event")); err == nil {
		t.Fatal("Sign accepted invalid source topic")
	}
}

func TestSignedHeadersRoundTripAndRejectTampering(t *testing.T) {
	key := bytes.Repeat([]byte{0x7a}, 32)
	source := Source{Topic: "obudata", Partition: 1, Offset: 82, TimestampUnixNano: 1796900000000000000}
	messageKey := []byte("2:42")
	payload := []byte(`{"tenantID":2,"obuID":42,"lat":1,"long":2}`)
	headers, err := Headers(source, messageKey, payload, key)
	if err != nil {
		t.Fatal(err)
	}
	got, signed, err := ParseAndVerify(headers, messageKey, payload, key)
	if err != nil || !signed || got != source {
		t.Fatalf("ParseAndVerify = (%+v,%t,%v), want source and valid signature", got, signed, err)
	}
	got, signed, err = ParseAndVerify(nil, messageKey, payload, key)
	if err != nil || signed || got != (Source{}) {
		t.Fatalf("unsigned event = (%+v,%t,%v), want no signed metadata", got, signed, err)
	}
	headers[0].Value = []byte("other-topic")
	if _, _, err := ParseAndVerify(headers, messageKey, payload, key); err == nil {
		t.Fatal("ParseAndVerify accepted modified source metadata")
	}
}
