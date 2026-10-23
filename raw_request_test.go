package bot

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
)

type clientMock struct {
	requestURI string
}

func (c *clientMock) Do(req *http.Request) (*http.Response, error) {
	c.requestURI = req.URL.RequestURI()
	resp := http.Response{
		StatusCode: 200,
		Body:       io.NopCloser(strings.NewReader(`{"ok":true}`)),
	}
	return &resp, nil
}

func Test_rawRequest_url(t *testing.T) {
	cm := &clientMock{}
	b := &Bot{
		token:  "XXX",
		client: cm,
	}

	err := b.rawRequest(context.Background(), "foo", nil, nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if cm.requestURI != "/botXXX/foo" {
		t.Fatalf("unexpected requestURI: %s", cm.requestURI)
	}
}

func Test_rawRequest_url_testEnv(t *testing.T) {
	cm := &clientMock{}
	b := &Bot{
		token:           "XXX",
		client:          cm,
		testEnvironment: true,
	}

	err := b.rawRequest(context.Background(), "foo", nil, nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if cm.requestURI != "/botXXX/test/foo" {
		t.Fatalf("unexpected requestURI: %s", cm.requestURI)
	}
}

type responseMock struct {
	statusCode int
	body       string
}

func (c *responseMock) Do(*http.Request) (*http.Response, error) {
	return &http.Response{
		StatusCode: c.statusCode,
		Status:     fmt.Sprintf("%d %s", c.statusCode, http.StatusText(c.statusCode)),
		Body:       io.NopCloser(strings.NewReader(c.body)),
	}, nil
}

func Test_rawRequest_serverError(t *testing.T) {
	tests := []struct {
		name       string
		statusCode int
		body       string
		want       bool
		wantText   string
	}{
		{"html 502", http.StatusBadGateway, "<html>502 Bad Gateway</html>", true, "502 Bad Gateway"},
		{
			"json 500 keeps its description",
			http.StatusInternalServerError,
			`{"ok":false,"error_code":500,"description":"Internal Server Error: restart"}`,
			true,
			"Internal Server Error: restart",
		},
		{"json 400", http.StatusBadRequest, `{"ok":false,"error_code":400,"description":"Bad Request"}`, false, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b := &Bot{token: "XXX", client: &responseMock{statusCode: tt.statusCode, body: tt.body}}
			err := b.rawRequest(context.Background(), "foo", nil, nil)
			if err == nil {
				t.Fatal("expected an error")
			}
			if got := errors.Is(err, ErrorServer); got != tt.want {
				t.Fatalf("errors.Is(%v, ErrorServer) = %v, want %v", err, got, tt.want)
			}
			if !strings.Contains(err.Error(), tt.wantText) {
				t.Fatalf("error %q lacks %q", err, tt.wantText)
			}
		})
	}
}
