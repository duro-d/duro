// Package jsonvalue compares JSON arguments carried by the Duro protocol.
package jsonvalue

import (
	"encoding/json"
	"errors"
	"math/big"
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
	return err == nil && equalValues(left, right)
}

var errInvalid = errors.New("invalid UTF-8 JSON")

// parser reads containers iteratively. The standard decoder limits nesting
// depth, while the Duro contract permits deep JSON within the RPC size limit.
type parser struct {
	raw []byte
	pos int
}

type container struct {
	object map[string]any
	array  []any
	key    string
}

func parse(raw []byte) (any, error) {
	if !utf8.Valid(raw) || !pairedSurrogates(raw) {
		return nil, errInvalid
	}
	p := parser{raw: raw}
	var stack []container
	for {
		var v any
		switch p.next() {
		case '{':
			p.pos++
			frame := container{object: make(map[string]any)}
			if !p.take('}') {
				if !p.readKey(&frame) {
					return nil, errInvalid
				}
				stack = append(stack, frame)
				continue
			}
			v = frame.object
		case '[':
			p.pos++
			if !p.take(']') {
				stack = append(stack, container{array: make([]any, 0)})
				continue
			}
			v = []any{}
		default:
			var err error
			v, err = p.scalar()
			if err != nil {
				return nil, err
			}
		}

		// Attach a completed value, then close any completed ancestors.
		for {
			if len(stack) == 0 {
				p.next()
				if p.pos != len(p.raw) {
					return nil, errInvalid
				}
				return v, nil
			}
			frame := &stack[len(stack)-1]
			if frame.object != nil {
				frame.object[frame.key] = v
				if p.take(',') {
					if !p.readKey(frame) {
						return nil, errInvalid
					}
					break
				}
				if !p.take('}') {
					return nil, errInvalid
				}
				v = frame.object
			} else {
				frame.array = append(frame.array, v)
				if p.take(',') {
					break
				}
				if !p.take(']') {
					return nil, errInvalid
				}
				v = frame.array
			}
			*frame = container{}
			stack = stack[:len(stack)-1]
		}
	}
}

// next skips JSON whitespace and returns zero at the end of the input.
func (p *parser) next() byte {
	for p.pos < len(p.raw) {
		switch b := p.raw[p.pos]; b {
		case ' ', '\t', '\n', '\r':
			p.pos++
		default:
			return b
		}
	}
	return 0
}

func (p *parser) take(b byte) bool {
	if p.next() != b {
		return false
	}
	p.pos++
	return true
}

func (p *parser) readKey(frame *container) bool {
	if p.next() != '"' {
		return false
	}
	key, err := p.readString()
	if err != nil || !p.take(':') {
		return false
	}
	if _, exists := frame.object[key]; exists {
		return false
	}
	frame.key = key
	return true
}

func (p *parser) readString() (string, error) {
	start := p.pos
	for p.pos++; p.pos < len(p.raw); p.pos++ {
		switch p.raw[p.pos] {
		case '\\':
			p.pos++
		case '"':
			p.pos++
			var s string
			err := json.Unmarshal(p.raw[start:p.pos], &s)
			return s, err
		}
	}
	return "", errInvalid
}

func (p *parser) scalar() (any, error) {
	switch p.next() {
	case '"':
		return p.readString()
	case 'n':
		return p.literal("null", nil)
	case 'f':
		return p.literal("false", false)
	case 't':
		return p.literal("true", true)
	}

	start := p.pos
	for p.pos < len(p.raw) && strings.IndexByte("0123456789-+.eE", p.raw[p.pos]) >= 0 {
		p.pos++
	}
	var n json.Number
	if err := json.Unmarshal(p.raw[start:p.pos], &n); err != nil {
		return nil, err
	}
	return normalize(string(n)), nil
}

func (p *parser) literal(literal string, v any) (any, error) {
	end := p.pos + len(literal)
	if end > len(p.raw) || string(p.raw[p.pos:end]) != literal {
		return nil, errInvalid
	}
	p.pos = end
	return v, nil
}

func equalValues(left, right any) bool {
	type pair struct{ left, right any }
	stack := []pair{{left, right}}
	for len(stack) > 0 {
		last := len(stack) - 1
		current := stack[last]
		stack[last] = pair{}
		stack = stack[:last]
		switch a := current.left.(type) {
		case []any:
			b, ok := current.right.([]any)
			if !ok || len(a) != len(b) {
				return false
			}
			for i, child := range a {
				stack = append(stack, pair{child, b[i]})
			}
		case map[string]any:
			b, ok := current.right.(map[string]any)
			if !ok || len(a) != len(b) {
				return false
			}
			for key, child := range a {
				other, exists := b[key]
				if !exists {
					return false
				}
				stack = append(stack, pair{child, other})
			}
		default:
			// Here left is nil, bool, string or json.Number. If right is
			// a container its dynamic type differs, so comparison is safe.
			if current.left != current.right {
				return false
			}
		}
	}
	return true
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
