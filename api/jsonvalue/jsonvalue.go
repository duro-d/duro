// Package jsonvalue compares JSON arguments carried by the Duro protocol.
package jsonvalue

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"math/big"
	"reflect"
	"strconv"
	"strings"
	"unicode/utf8"

	pb "github.com/duro-d/duro/api/gen/go/duro/v1"
)

// Valid accepts an omitted argument. Callers that require presence check it separately.
func Valid(v *pb.JsonValue) bool {
	if v == nil {
		return true
	}
	_, err := parse(v.Utf8)
	return err == nil
}

func Equal(a, b *pb.JsonValue) bool {
	if a == nil || b == nil {
		return a == b
	}
	left, err := parse(a.Utf8)
	if err != nil {
		return false
	}
	right, err := parse(b.Utf8)
	return err == nil && reflect.DeepEqual(left, right)
}

var errInvalid = errors.New("invalid UTF-8 JSON")

func parse(raw []byte) (any, error) {
	if !utf8.Valid(raw) || !pairedSurrogates(raw) {
		return nil, errInvalid
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	// Token validates the grammar without the depth limit of json.Valid.
	v, err := value(d)
	if err != nil {
		return nil, err
	}
	if _, err := d.Token(); err != io.EOF {
		return nil, errInvalid
	}
	return v, nil
}

// Go's JSON decoder replaces unpaired UTF-16 escapes with U+FFFD.
func pairedSurrogates(raw []byte) bool {
	inString := false
	for i := 0; i < len(raw); i++ {
		switch {
		case raw[i] == '"':
			inString = !inString
		case inString && raw[i] == '\\':
			i++
			if i >= len(raw) || raw[i] != 'u' {
				continue
			}
			if i+5 > len(raw) {
				return false
			}
			code, err := strconv.ParseUint(string(raw[i+1:i+5]), 16, 16)
			if err != nil || code >= 0xdc00 && code <= 0xdfff {
				return false
			}
			i += 4
			if code >= 0xd800 && code <= 0xdbff {
				if i+7 > len(raw) || raw[i+1] != '\\' || raw[i+2] != 'u' {
					return false
				}
				low, err := strconv.ParseUint(string(raw[i+3:i+7]), 16, 16)
				if err != nil || low < 0xdc00 || low > 0xdfff {
					return false
				}
				i += 6
			}
		}
	}
	return true
}

func value(d *json.Decoder) (any, error) {
	t, err := d.Token()
	if err != nil {
		return nil, err
	}
	switch t := t.(type) {
	case json.Number:
		return normalize(string(t)), nil
	case json.Delim:
		switch t {
		case '{':
			m := make(map[string]any)
			for d.More() {
				key, err := d.Token()
				if err != nil {
					return nil, err
				}
				s := key.(string)
				if _, ok := m[s]; ok {
					return nil, errors.New("duplicate JSON key")
				}
				m[s], err = value(d)
				if err != nil {
					return nil, err
				}
			}
			_, err = d.Token()
			return m, err
		case '[':
			a := make([]any, 0)
			for d.More() {
				child, err := value(d)
				if err != nil {
					return nil, err
				}
				a = append(a, child)
			}
			_, err = d.Token()
			return a, err
		default:
			return nil, errInvalid
		}
	default:
		return t, nil
	}
}

// Keep a decimal exponent separate so even 1e999999999 needs bounded memory.
func normalize(s string) json.Number {
	mantissa, exponent, hasExp := strings.Cut(strings.ToLower(s), "e")
	negative := strings.HasPrefix(mantissa, "-")
	mantissa = strings.TrimPrefix(mantissa, "-")
	integer, fraction, _ := strings.Cut(mantissa, ".")
	digits := strings.TrimLeft(integer+fraction, "0")
	if digits == "" {
		return "0"
	}
	significant := strings.TrimRight(digits, "0")
	var power big.Int
	if hasExp {
		power.SetString(exponent, 10)
	}
	power.Add(&power, big.NewInt(int64(len(digits)-len(significant)-len(fraction))))
	if negative {
		significant = "-" + significant
	}
	return json.Number(significant + "e" + power.String())
}
