package jsonvalue

import (
	"encoding/json"
	"os"
	"strings"
	"testing"

	pb "github.com/duro-d/duro/api/gen/go/duro/v1"
)

func TestContractExamples(t *testing.T) {
	raw, err := os.ReadFile("testdata/contract.json")
	if err != nil {
		t.Fatal(err)
	}
	var cases []struct {
		Name        string
		Left, Right *string
		LeftValid   bool `json:"left_valid"`
		RightValid  bool `json:"right_valid"`
		Equal       bool
	}
	if err := json.Unmarshal(raw, &cases); err != nil {
		t.Fatal(err)
	}
	wrap := func(s *string) *pb.JsonValue {
		if s == nil {
			return nil
		}
		return &pb.JsonValue{Utf8: []byte(*s)}
	}
	for _, tc := range cases {
		t.Run(tc.Name, func(t *testing.T) {
			left, right := wrap(tc.Left), wrap(tc.Right)
			if Valid(left) != tc.LeftValid || Valid(right) != tc.RightValid {
				t.Fatal("unexpected validation result")
			}
			if Equal(left, right) != tc.Equal || Equal(right, left) != tc.Equal {
				t.Fatal("unexpected comparison result")
			}
		})
	}
}

func TestDeepValidContractValue(t *testing.T) {
	prefix, suffix := strings.Repeat("[", 32_000), strings.Repeat("]", 32_000)
	left := &pb.JsonValue{Utf8: []byte(prefix + "1" + suffix)}
	right := &pb.JsonValue{Utf8: []byte(prefix + "1.0" + suffix)}
	if !Valid(left) || !Equal(left, right) {
		t.Fatal("deep valid JSON must keep its numeric value")
	}
}
