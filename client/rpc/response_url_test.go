package rpc

import (
	"maps"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRequestURL(t *testing.T) {
	const prefix = "http://localhost/api/v0/block/get?"
	for _, tc := range []struct {
		name  string
		args  []string
		opts  map[string]string
		query string
	}{
		{name: "no query"},
		{
			name:  "options only",
			opts:  map[string]string{"z": "", "arg": "option", "a b": "x=y"},
			query: "a+b=x%3Dy&arg=option&z=",
		},
		{
			name:  "escaped and repeated arguments",
			args:  []string{"", "a b/+&?#%", "雪", "雪"},
			query: "arg=&arg=a+b%2F%2B%26%3F%23%25&arg=%E9%9B%AA&arg=%E9%9B%AA",
		},
		{
			name:  "arg option follows positional arguments",
			args:  []string{"first", "second"},
			opts:  map[string]string{"arg": "last", "encoding": "json"},
			query: "arg=first&arg=second&arg=last&encoding=json",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			backing := append(slices.Clone(tc.args), "sentinel")
			req := NewRequest(t.Context(), "localhost", "block/get", backing[:len(tc.args)]...)
			req.Opts = maps.Clone(tc.opts)

			require.Equal(t, prefix+tc.query, req.getURL())
			require.Equal(t, append(slices.Clone(tc.args), "sentinel"), backing)
			require.Len(t, req.Args, len(tc.args))
			require.Equal(t, tc.opts, req.Opts)
		})
	}
}

func BenchmarkRequestURL(b *testing.B) {
	const path = "/ipfs/bafybeigdyrzt5sfp7udm7hu76uh7y26nf3efuylqabf3oclgtqy55fbzdi"
	block := NewRequest(b.Context(), "localhost:5001", "block/get", path)
	block.Opts = nil // requestBuilder.Send replaces defaults for BlockAPI.Get.
	defaults := NewRequest(b.Context(), "localhost:5001", "block/get", path)
	many := NewRequest(b.Context(), "localhost:5001", "pin/add", slices.Repeat([]string{path}, 64)...)
	many.Opts["recursive"] = "true"

	for _, tc := range []struct {
		name string
		req  *Request
	}{
		{"BlockGet", block},
		{"Defaults", defaults},
		{"ManyArgs", many},
	} {
		b.Run(tc.name, func(b *testing.B) {
			for b.Loop() {
				tc.req.getURL()
			}
		})
	}
}
