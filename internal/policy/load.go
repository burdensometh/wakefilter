package policy

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
)

const MaxConfigBytes = 32 << 10

func Load(path string) (Settings, error) {
	if path == "" {
		return Defaults(), nil
	}
	file, err := os.Open(path)
	if err != nil {
		return Settings{}, fmt.Errorf("open policy: %w", err)
	}
	defer file.Close()
	settings, err := Decode(file)
	if err != nil {
		return Settings{}, fmt.Errorf("decode policy %q: %w", path, err)
	}
	return settings, nil
}

func Decode(reader io.Reader) (Settings, error) {
	raw, err := io.ReadAll(io.LimitReader(reader, MaxConfigBytes+1))
	if err != nil {
		return Settings{}, err
	}
	if len(raw) > MaxConfigBytes {
		return Settings{}, invalid("policy", "configuration exceeds 32 KiB")
	}
	settings := Defaults()
	if err := DecodeObject(raw, &settings); err != nil {
		return Settings{}, err
	}
	if err := settings.Validate(); err != nil {
		return Settings{}, err
	}
	return settings, nil
}

// DecodeObject applies the same JSON rules at boot and at the online control boundary.
func DecodeObject(raw []byte, target any) error {
	tokens := json.NewDecoder(bytes.NewReader(raw))
	tokens.UseNumber()
	first, err := tokens.Token()
	if err != nil {
		return err
	}
	if first != json.Delim('{') {
		return errors.New("expected one JSON object")
	}
	if err := checkObject(tokens, 1); err != nil {
		return err
	}
	if _, err := tokens.Token(); err != io.EOF {
		if err != nil {
			return err
		}
		return errors.New("unexpected data after JSON object")
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	return decoder.Decode(target)
}

func checkObject(decoder *json.Decoder, depth int) error {
	seen := make(map[string]struct{})
	for decoder.More() {
		keyToken, err := decoder.Token()
		if err != nil {
			return err
		}
		key, ok := keyToken.(string)
		if !ok {
			return errors.New("expected an object key")
		}
		folded := strings.ToLower(key)
		if _, exists := seen[folded]; exists {
			return fmt.Errorf("duplicate JSON key %q", key)
		}
		seen[folded] = struct{}{}
		if err := checkValue(decoder, depth+1); err != nil {
			return err
		}
	}
	token, err := decoder.Token()
	if err == nil && token != json.Delim('}') {
		return errors.New("missing JSON object terminator")
	}
	return err
}

func checkValue(decoder *json.Decoder, depth int) error {
	if depth > 32 {
		return errors.New("JSON nesting exceeds 32 levels")
	}
	token, err := decoder.Token()
	if err != nil {
		return err
	}
	switch token {
	case json.Delim('{'):
		return checkObject(decoder, depth)
	case json.Delim('['):
		for decoder.More() {
			if err := checkValue(decoder, depth+1); err != nil {
				return err
			}
		}
		token, err = decoder.Token()
		if err == nil && token != json.Delim(']') {
			return errors.New("missing JSON array terminator")
		}
		return err
	default:
		return nil
	}
}
