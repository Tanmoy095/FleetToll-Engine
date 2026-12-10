// Package kafkaredrive signs source coordinates so operator redrive can retain
// the original business-event identity without trusting arbitrary Kafka headers.
package kafkaredrive

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"strconv"
	"strings"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

const (
	MinSigningKeyBytes     = 32
	HeaderSourceTopic      = "fleet-toll-source-topic"
	HeaderSourcePartition  = "fleet-toll-source-partition"
	HeaderSourceOffset     = "fleet-toll-source-offset"
	HeaderSourceTimestamp  = "fleet-toll-source-timestamp"
	HeaderRedriveSignature = "fleet-toll-redrive-signature"
	HeaderDLQTopic         = "fleet-toll-dlq-topic"
	HeaderDLQPartition     = "fleet-toll-dlq-partition"
	HeaderDLQOffset        = "fleet-toll-dlq-offset"
	HeaderRedriveOperator  = "fleet-toll-redrive-operator"
	HeaderRedriveTimestamp = "fleet-toll-redrive-timestamp"
)

type Source struct {
	Topic             string
	Partition         int32
	Offset            int64
	TimestampUnixNano int64
}

func (s Source) Validate() error {
	if s.Topic == "" || strings.TrimSpace(s.Topic) != s.Topic || len(s.Topic) > 249 || s.Topic == "." || s.Topic == ".." || strings.ContainsAny(s.Topic, "/\\\x00") {
		return errors.New("source topic is invalid")
	}
	for _, char := range s.Topic {
		if !((char >= 'a' && char <= 'z') || (char >= 'A' && char <= 'Z') || (char >= '0' && char <= '9') || char == '.' || char == '_' || char == '-') {
			return errors.New("source topic contains an invalid character")
		}
	}
	if s.Partition < 0 || s.Offset < 0 || s.TimestampUnixNano <= 0 {
		return errors.New("source partition, offset and timestamp must be non-negative/positive")
	}
	return nil
}

func (s Source) EventID() string {
	return fmt.Sprintf("%s:%d:%d", s.Topic, s.Partition, s.Offset)
}

func Sign(key []byte, source Source, messageKey, payload []byte) ([]byte, error) {
	if len(key) < MinSigningKeyBytes {
		return nil, fmt.Errorf("redrive signing key must contain at least %d bytes", MinSigningKeyBytes)
	}
	if err := source.Validate(); err != nil {
		return nil, err
	}
	mac := hmac.New(sha256.New, key)
	writeSignedSource(mac, source, messageKey, payload)
	return mac.Sum(nil), nil
}

func Verify(key []byte, source Source, messageKey, payload, signature []byte) bool {
	expected, err := Sign(key, source, messageKey, payload)
	return err == nil && hmac.Equal(expected, signature)
}

func Headers(source Source, messageKey, payload, key []byte) ([]kafka.Header, error) {
	signature, err := Sign(key, source, messageKey, payload)
	if err != nil {
		return nil, err
	}
	return []kafka.Header{
		{Key: HeaderSourceTopic, Value: []byte(source.Topic)},
		{Key: HeaderSourcePartition, Value: []byte(fmt.Sprint(source.Partition))},
		{Key: HeaderSourceOffset, Value: []byte(fmt.Sprint(source.Offset))},
		{Key: HeaderSourceTimestamp, Value: []byte(fmt.Sprint(source.TimestampUnixNano))},
		{Key: HeaderRedriveSignature, Value: []byte(hex.EncodeToString(signature))},
	}, nil
}

// ParseAndVerify returns (zero,false,nil) for a normal event without a
// redrive signature. A present signature with missing or changed metadata is
// an error and must never silently fall back to a new event identity.
func ParseAndVerify(headers []kafka.Header, messageKey, payload, signingKey []byte) (Source, bool, error) {
	values := make(map[string][]byte, len(headers))
	for _, header := range headers {
		switch header.Key {
		case HeaderSourceTopic, HeaderSourcePartition, HeaderSourceOffset, HeaderSourceTimestamp, HeaderRedriveSignature:
			if _, exists := values[header.Key]; exists {
				return Source{}, false, fmt.Errorf("duplicate signed redrive header %q", header.Key)
			}
		}
		values[header.Key] = header.Value
	}
	signatureHex, hasSignature := values[HeaderRedriveSignature]
	if !hasSignature {
		for _, name := range []string{HeaderSourceTopic, HeaderSourcePartition, HeaderSourceOffset, HeaderSourceTimestamp} {
			if _, present := values[name]; present {
				return Source{}, false, errors.New("redrive source metadata is missing its signature")
			}
		}
		return Source{}, false, nil
	}
	var source Source
	if raw, present := values[HeaderSourceTopic]; !present || len(raw) == 0 {
		return Source{}, true, errors.New("redrive source topic is missing or invalid")
	} else {
		source.Topic = string(raw)
	}
	partition, err := strconv.ParseInt(string(values[HeaderSourcePartition]), 10, 32)
	if err != nil {
		return Source{}, true, errors.New("redrive source partition is missing or invalid")
	}
	source.Partition = int32(partition)
	source.Offset, err = strconv.ParseInt(string(values[HeaderSourceOffset]), 10, 64)
	if err != nil {
		return Source{}, true, errors.New("redrive source offset is missing or invalid")
	}
	source.TimestampUnixNano, err = strconv.ParseInt(string(values[HeaderSourceTimestamp]), 10, 64)
	if err != nil {
		return Source{}, true, errors.New("redrive source timestamp is missing or invalid")
	}
	signature, err := hex.DecodeString(string(signatureHex))
	if err != nil || !Verify(signingKey, source, messageKey, payload, signature) {
		return Source{}, true, errors.New("redrive source signature is invalid")
	}
	return source, true, nil
}

func writeSignedSource(mac hash.Hash, source Source, messageKey, payload []byte) {
	_ = binary.Write(mac, binary.BigEndian, uint32(len(source.Topic)))
	_, _ = mac.Write([]byte(source.Topic))
	_ = binary.Write(mac, binary.BigEndian, source.Partition)
	_ = binary.Write(mac, binary.BigEndian, source.Offset)
	_ = binary.Write(mac, binary.BigEndian, source.TimestampUnixNano)
	keyHash := sha256.Sum256(messageKey)
	payloadHash := sha256.Sum256(payload)
	_, _ = mac.Write(keyHash[:])
	_, _ = mac.Write(payloadHash[:])
}
