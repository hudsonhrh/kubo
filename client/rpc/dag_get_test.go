package rpc

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"testing"
	"testing/iotest"

	"github.com/ipfs/boxo/ipld/merkledag"
	"github.com/ipfs/boxo/path"
	"github.com/ipfs/go-cid"
	cmdhttp "github.com/ipfs/go-ipfs-cmds/http"
	ipld "github.com/ipfs/go-ipld-format"
	"github.com/stretchr/testify/require"
)

type blockTransport func(*http.Request) (*http.Response, error)

func (f blockTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func blockClient(t testing.TB, transport blockTransport) *HttpApi {
	t.Helper()
	api, err := NewURLApiWithClient("http://example.invalid", &http.Client{Transport: transport})
	require.NoError(t, err)
	return api
}

func blockResponse(body io.ReadCloser) *http.Response {
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": {"application/octet-stream"}},
		Body:       body,
	}
}

type trackedBody struct {
	io.Reader
	closed bool
}

func (b *trackedBody) Close() error {
	b.closed = true
	return nil
}

func TestRPCGet(t *testing.T) {
	for _, data := range [][]byte{{}, []byte("hello"), bytes.Repeat([]byte{42}, 256<<10)} {
		c := merkledag.NewRawNode(data).Cid()
		var body *trackedBody
		api := blockClient(t, func(r *http.Request) (*http.Response, error) {
			require.Equal(t, path.FromCid(c).String(), r.URL.Query().Get("arg"))
			body = &trackedBody{Reader: bytes.NewReader(data)}
			return blockResponse(body), nil
		})
		n, err := api.Dag().Get(t.Context(), c)
		require.NoError(t, err)
		require.True(t, body.closed)
		require.Equal(t, c, n.Cid())
		require.True(t, bytes.Equal(data, n.RawData()))

		r, err := api.Block().Get(t.Context(), path.FromCid(c))
		require.NoError(t, err)
		require.True(t, body.closed)
		got, err := io.ReadAll(r)
		require.NoError(t, err)
		require.Equal(t, data, got)
	}
}

func TestRPCGetMalformedMediaTypeClosesBody(t *testing.T) {
	c := merkledag.NewRawNode([]byte("partial")).Cid()
	var body *trackedBody
	api := blockClient(t, func(*http.Request) (*http.Response, error) {
		body = &trackedBody{Reader: bytes.NewBufferString("partial")}
		resp := blockResponse(body)
		resp.Header.Set("Content-Type", "invalid/")
		return resp, nil
	})
	_, err := api.Dag().Get(t.Context(), c)
	require.Error(t, err)
	require.True(t, body.closed)
	_, err = api.Block().Get(t.Context(), path.FromCid(c))
	require.Error(t, err)
	require.True(t, body.closed)
}

func TestRPCGetErrors(t *testing.T) {
	c := merkledag.NewRawNode([]byte("partial")).Cid()
	for _, tc := range []struct {
		name string
		want error
	}{
		{"read", io.ErrUnexpectedEOF},
		{"trailer", io.ErrClosedPipe},
		{"missing", ipld.ErrNotFound{}},
		{"canceled", context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var body *trackedBody
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			api := blockClient(t, func(r *http.Request) (*http.Response, error) {
				body = &trackedBody{Reader: bytes.NewBufferString("partial")}
				resp := blockResponse(body)
				switch tc.name {
				case "read":
					body.Reader = io.MultiReader(body.Reader, iotest.ErrReader(tc.want))
				case "trailer":
					resp.Trailer = make(http.Header)
					resp.Trailer.Set(cmdhttp.StreamErrHeader, tc.want.Error())
				case "missing":
					resp.StatusCode = http.StatusInternalServerError
					resp.Header.Set("Content-Type", "text/plain")
					body.Reader = bytes.NewBufferString("blockstore: block not found")
				case "canceled":
					cancel()
					return nil, r.Context().Err()
				}
				return resp, nil
			})
			check := func(err error) {
				t.Helper()
				if tc.name == "trailer" {
					require.EqualError(t, err, tc.want.Error())
				} else {
					require.ErrorIs(t, err, tc.want)
				}
				if tc.name != "canceled" {
					require.True(t, body.closed)
				}
			}
			n, err := api.Dag().Get(ctx, c)
			check(err)
			require.Nil(t, n)
			r, err := api.Block().Get(ctx, path.FromCid(c))
			check(err)
			require.Nil(t, r)
		})
	}
}

func TestRPCGetEmptyErrorMessage(t *testing.T) {
	var body *trackedBody
	api := blockClient(t, func(*http.Request) (*http.Response, error) {
		body = &trackedBody{Reader: bytes.NewReader(nil)}
		resp := blockResponse(body)
		resp.Header.Set("Content-Type", "text/plain")
		resp.StatusCode = http.StatusInternalServerError
		return resp, nil
	})
	c := merkledag.NewRawNode(nil).Cid()
	n, err := api.Dag().Get(t.Context(), c)
	require.ErrorAs(t, err, new(*Error))
	require.Nil(t, n)
	require.True(t, body.closed)

	r, err := api.Block().Get(t.Context(), path.FromCid(c))
	require.ErrorAs(t, err, new(*Error))
	require.Nil(t, r)
	require.True(t, body.closed)
}

func TestRPCGetMalformedDagPB(t *testing.T) {
	data := []byte{0xff}
	c := cid.NewCidV1(cid.DagProtobuf, merkledag.NewRawNode(data).Cid().Hash())
	body := &trackedBody{Reader: bytes.NewReader(data)}
	api := blockClient(t, func(*http.Request) (*http.Response, error) {
		return blockResponse(body), nil
	})
	_, err := api.Dag().Get(t.Context(), c)
	require.Error(t, err)
	require.True(t, body.closed)
}

func BenchmarkRPCGet(b *testing.B) {
	for _, tc := range []struct {
		name string
		size int
	}{{"128B", 128}, {"255KiB", 255 << 10}, {"256KiB", 256 << 10}} {
		data := bytes.Repeat([]byte{42}, tc.size)
		c := merkledag.NewRawNode(data).Cid()
		p := path.FromCid(c)
		api := blockClient(b, func(*http.Request) (*http.Response, error) {
			return blockResponse(io.NopCloser(bytes.NewReader(data))), nil
		})
		b.Run("DAG/"+tc.name, func(b *testing.B) {
			for b.Loop() {
				if _, err := api.Dag().Get(b.Context(), c); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run("Block/"+tc.name, func(b *testing.B) {
			for b.Loop() {
				if _, err := api.Block().Get(b.Context(), p); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
