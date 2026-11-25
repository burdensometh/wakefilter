// Package journal records accepted event identities in a bounded local file.
package journal

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"time"
)

const (
	fileHeaderSize  = 32
	frameHeaderSize = 8
	formatVersion   = 1
	maxRecordBytes  = 4096
	MaxBatch        = 32
	maxFrameBytes   = maxRecordBytes * MaxBatch
)

var (
	magic     = [8]byte{'W', 'A', 'K', 'E', 'L', 'O', 'G', '\n'}
	checksums = crc32.MakeTable(crc32.Castagnoli)
)

type Receipt struct {
	Sequence       uint64    `json:"sequence"`
	Topic          string    `json:"topic"`
	Key            string    `json:"key,omitempty"`
	PayloadBytes   int       `json:"payload_bytes"`
	PayloadSHA256  string    `json:"payload_sha256"`
	Targets        int       `json:"targets"`
	PolicyRevision uint64    `json:"policy_revision"`
	AcceptedAt     time.Time `json:"accepted_at"`
}

func (r Receipt) validate() error {
	switch {
	case r.Sequence == 0:
		return errors.New("missing sequence")
	case len(r.Topic) == 0 || len(r.Topic) > 128:
		return errors.New("invalid topic length")
	case len(r.Key) > 96:
		return errors.New("invalid key length")
	case r.PayloadBytes < 1 || r.PayloadBytes > 32<<10:
		return errors.New("invalid payload size")
	case len(r.PayloadSHA256) != 64:
		return errors.New("invalid payload digest length")
	case r.Targets < 0 || r.Targets > 1024:
		return errors.New("invalid target count")
	case r.PolicyRevision == 0:
		return errors.New("missing policy revision")
	case r.AcceptedAt.IsZero():
		return errors.New("missing acceptance time")
	}
	if _, err := hex.DecodeString(r.PayloadSHA256); err != nil {
		return errors.New("invalid payload digest")
	}
	return nil
}

func makeHeader(previous uint64) []byte {
	raw := make([]byte, fileHeaderSize)
	copy(raw, magic[:])
	binary.BigEndian.PutUint16(raw[8:10], formatVersion)
	binary.BigEndian.PutUint16(raw[10:12], fileHeaderSize)
	binary.BigEndian.PutUint64(raw[12:20], previous)
	binary.BigEndian.PutUint32(raw[28:32], crc32.Checksum(raw[:28], checksums))
	return raw
}

func readHeader(r io.Reader) (uint64, error) {
	raw := make([]byte, fileHeaderSize)
	if _, err := io.ReadFull(r, raw); err != nil {
		return 0, fmt.Errorf("read file header: %w", err)
	}
	if !bytes.Equal(raw[:8], magic[:]) {
		return 0, errors.New("unrecognized journal magic")
	}
	if binary.BigEndian.Uint16(raw[8:10]) != formatVersion {
		return 0, errors.New("unsupported journal format version")
	}
	if binary.BigEndian.Uint16(raw[10:12]) != fileHeaderSize {
		return 0, errors.New("invalid journal header size")
	}
	if binary.BigEndian.Uint64(raw[20:28]) != 0 {
		return 0, errors.New("unknown journal header flags")
	}
	if crc32.Checksum(raw[:28], checksums) != binary.BigEndian.Uint32(raw[28:32]) {
		return 0, errors.New("invalid journal header checksum")
	}
	return binary.BigEndian.Uint64(raw[12:20]), nil
}

func encode(receipt Receipt) ([]byte, error) {
	if err := receipt.validate(); err != nil {
		return nil, err
	}
	data, err := json.Marshal(receipt)
	if err != nil {
		return nil, err
	}
	if len(data) > maxRecordBytes {
		return nil, errors.New("encoded receipt exceeds format limit")
	}
	return envelope(data), nil
}

func envelope(data []byte) []byte {
	raw := make([]byte, frameHeaderSize+len(data))
	binary.BigEndian.PutUint32(raw[:4], uint32(len(data)))
	binary.BigEndian.PutUint32(raw[4:8], crc32.Checksum(data, checksums))
	copy(raw[frameHeaderSize:], data)
	return raw
}

func readFrame(reader io.Reader) ([]Receipt, int64, error) {
	var header [frameHeaderSize]byte
	if _, err := io.ReadFull(reader, header[:]); err != nil {
		return nil, 0, err
	}
	length := binary.BigEndian.Uint32(header[:4])
	if length == 0 || length > maxFrameBytes {
		return nil, 0, errors.New("invalid journal frame size")
	}
	raw := make([]byte, length)
	if _, err := io.ReadFull(reader, raw); err != nil {
		if err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
		return nil, 0, err
	}
	if crc32.Checksum(raw, checksums) != binary.BigEndian.Uint32(header[4:8]) {
		return nil, 0, errors.New("journal frame checksum mismatch")
	}
	records, err := parseRecords(raw)
	return records, int64(frameHeaderSize + len(raw)), err
}

func parseRecords(raw []byte) ([]Receipt, error) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	var records []Receipt
	if raw[0] == '[' {
		if err := decoder.Decode(&records); err != nil {
			return nil, fmt.Errorf("invalid journal transaction: %w", err)
		}
	} else {
		if len(raw) > maxRecordBytes {
			return nil, errors.New("receipt exceeds format limit")
		}
		var receipt Receipt
		if err := decoder.Decode(&receipt); err != nil {
			return nil, fmt.Errorf("invalid journal receipt: %w", err)
		}
		records = []Receipt{receipt}
	}
	if decoder.Decode(new(any)) != io.EOF {
		return nil, errors.New("extra data in receipt transaction")
	}
	if len(records) < 1 || len(records) > MaxBatch {
		return nil, errors.New("invalid receipt transaction length")
	}
	for _, receipt := range records {
		if err := receipt.validate(); err != nil {
			return nil, err
		}
	}
	return records, nil
}

func writeAll(writer io.Writer, data []byte) error {
	for len(data) > 0 {
		n, err := writer.Write(data)
		if err != nil {
			return err
		}
		if n <= 0 {
			return io.ErrShortWrite
		}
		data = data[n:]
	}
	return nil
}
