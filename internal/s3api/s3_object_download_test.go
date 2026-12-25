package s3api

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gorilla/mux"
	"github.com/wpnpeiris/nats-s3/internal/logging"
	"github.com/wpnpeiris/nats-s3/internal/testutil"
)

// startTestGateway serves the S3 API over a real connection, which is needed to
// observe how a failed download ends for the client.
func startTestGateway(t *testing.T) *httptest.Server {
	t.Helper()
	s := testutil.StartJSServer(t)
	t.Cleanup(s.Shutdown)
	gw, err := NewS3Gateway(logging.NewLogger(logging.Config{Level: "error"}), s.ClientURL(), 1, nil, nil)
	if err != nil {
		t.Fatalf("failed to create S3 gateway: %v", err)
	}
	r := mux.NewRouter()
	gw.RegisterRoutes(r)
	srv := httptest.NewServer(r)
	t.Cleanup(srv.Close)
	return srv
}

func doRequest(t *testing.T, method, url string, body []byte, header map[string]string) *http.Response {
	t.Helper()
	req, err := http.NewRequest(method, url, bytes.NewReader(body))
	if err != nil {
		t.Fatalf("NewRequest failed: %v", err)
	}
	for k, v := range header {
		req.Header.Set(k, v)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s failed: %v", method, url, err)
	}
	t.Cleanup(func() { res.Body.Close() })
	return res
}

func TestDownload_Range(t *testing.T) {
	srv := startTestGateway(t)
	data := bytes.Repeat([]byte("0123456789abcdef"), 1<<16) // 1MB, several chunks
	doRequest(t, http.MethodPut, srv.URL+"/bucket", nil, nil)
	doRequest(t, http.MethodPut, srv.URL+"/bucket/object", data, nil)

	tests := []struct {
		name             string
		rangeHeader      string
		wantStatus       int
		wantContentRange string
		wantBody         []byte
	}{
		{"no range", "", http.StatusOK, "", data},
		{"start of object", "bytes=0-9", http.StatusPartialContent, "bytes 0-9/1048576", data[:10]},
		{"across chunks", "bytes=131000-400000", http.StatusPartialContent, "bytes 131000-400000/1048576", data[131000:400001]},
		{"open ended", "bytes=1000001-", http.StatusPartialContent, "bytes 1000001-1048575/1048576", data[1000001:]},
		{"suffix", "bytes=-5", http.StatusPartialContent, "bytes 1048571-1048575/1048576", data[1048571:]},
		{"end is clamped", "bytes=1048575-9999999", http.StatusPartialContent, "bytes 1048575-1048575/1048576", data[1048575:]},
		{"beyond end", "bytes=1048576-", http.StatusRequestedRangeNotSatisfiable, "bytes */1048576", nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			header := map[string]string{}
			if tt.rangeHeader != "" {
				header["Range"] = tt.rangeHeader
			}
			res := doRequest(t, http.MethodGet, srv.URL+"/bucket/object", nil, header)
			body, err := io.ReadAll(res.Body)
			if err != nil {
				t.Fatalf("reading body failed: %v", err)
			}
			if res.StatusCode != tt.wantStatus {
				t.Errorf("status = %d, want %d", res.StatusCode, tt.wantStatus)
			}
			if got := res.Header.Get("Content-Range"); got != tt.wantContentRange {
				t.Errorf("Content-Range = %q, want %q", got, tt.wantContentRange)
			}
			if !bytes.Equal(body, tt.wantBody) {
				t.Errorf("body mismatch, got %d bytes, want %d bytes", len(body), len(tt.wantBody))
			}
		})
	}
}

// Once the status is sent, a failed read can only be signalled by ending the
// response early. The client must not take it for a complete object.
func TestDownload_ObjectDeletedWhileReading(t *testing.T) {
	srv := startTestGateway(t)
	data := bytes.Repeat([]byte("0123456789abcdef"), 4<<20) // 64MB, exceeds all buffers
	doRequest(t, http.MethodPut, srv.URL+"/bucket", nil, nil)
	doRequest(t, http.MethodPut, srv.URL+"/bucket/object", data, nil)

	res := doRequest(t, http.MethodGet, srv.URL+"/bucket/object", nil, nil)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", res.StatusCode)
	}
	doRequest(t, http.MethodDelete, srv.URL+"/bucket/object", nil, nil)

	body, err := io.ReadAll(res.Body)
	if err == nil {
		t.Errorf("expected an error, read %d of %d bytes", len(body), len(data))
	}
	if !bytes.HasPrefix(data, body) {
		t.Errorf("body does not match the object")
	}
}
