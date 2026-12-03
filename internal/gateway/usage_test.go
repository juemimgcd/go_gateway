package gateway

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

func TestPricing(t *testing.T) {
	for _, tc := range []struct{ mode, raw, want string }{
		{"cached", `{"input_tokens":10000,"output_tokens":2000,"input_tokens_details":{"cached_tokens":6000}}`, "0.025200000"},
		{"flat", `{"input_tokens":10000,"output_tokens":2000}`, "0.036000000"}, {"cached", `{"input_tokens":10000,"output_tokens":2000}`, ""},
		{"flat", `{"input_tokens":0,"output_tokens":0}`, "0.000000000"},
		{"cached", `{"input_tokens":1,"output_tokens":1,"input_tokens_details":{"cached_tokens":2}}`, ""},
		{"flat", `{"input_tokens":-1,"output_tokens":2}`, ""}, {"flat", `{"input_tokens":9223372036854775807,"output_tokens":0}`, ""},
		{"subscription", `{"input_tokens":1,"output_tokens":2}`, ""},
	} {
		u := parseUsage(json.RawMessage(tc.raw), false)
		p := Pricing{Basis: "api", InputPricing: tc.mode, Input: "2", Output: "8", Cached: "0.2"}
		if tc.mode == "subscription" {
			p = Pricing{Basis: "subscription"}
		}
		u.price(p)
		got := ""
		if u.Cost != nil {
			got = *u.Cost
		}
		var expected, actual any
		for _, v := range []struct {
			raw string
			out *any
		}{{tc.raw, &expected}, {string(u.Raw), &actual}} {
			d := json.NewDecoder(strings.NewReader(v.raw))
			d.UseNumber()
			if e := d.Decode(v.out); e != nil {
				t.Fatal(e)
			}
		}
		if got != tc.want || !reflect.DeepEqual(expected, actual) {
			t.Fatalf("%s %s got %s", tc.mode, tc.raw, got)
		}
	}
}

func TestRoundedPriceOverflow(t *testing.T) {
	u := parseUsage([]byte(`{"input_tokens":9999999999999,"output_tokens":0}`), false)
	u.price(Pricing{Basis: "api", InputPricing: "flat", Input: "10000.000000001", Output: "0"})
	if u.Cost != nil {
		t.Fatalf("rounded NUMERIC(20,9) overflow %s", *u.Cost)
	}
}
