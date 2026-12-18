package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"net"
	"net/http"
	"testing"
	"time"
)

// The plain listener answers HTTP/2 with prior knowledge (h2c), which the AWS
// SDK for Java v2's async client uses for Kinesis, besides HTTP/1.1.
func TestServeAnswersH2CWithPriorKnowledge(t *testing.T) {
	plain, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- serve(ctx, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, r.Proto) }), plain, nil, nil)
	}()
	h2c := &http.Transport{Protocols: new(http.Protocols)}
	h2c.Protocols.SetUnencryptedHTTP2(true)
	client := &http.Client{Timeout: 3 * time.Second, Transport: h2c}
	resp, err := client.Get("http://" + plain.Addr().String() + "/")
	if err != nil {
		t.Fatalf("h2c GET: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if string(body) != "HTTP/2.0" {
		t.Fatalf("answered over %s, want HTTP/2.0", body)
	}
	h2c.CloseIdleConnections()
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("serve after cancel: %v", err)
	}
}

// HTTPS answers HTTP/2 to a client that starts with it without ALPN, as the
// AWS SDK for Java v2's async client does by default, and to one that
// negotiates it; and HTTP/1.1 to one that asks for nothing. Every request
// knows it came over TLS.
func TestServeAnswersHTTPSWithAndWithoutALPN(t *testing.T) {
	cert, pemBytes, err := selfSigned([]string{"127.0.0.1"})
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM(pemBytes)
	plain, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	secure, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, r.Proto, " tls=", r.TLS != nil)
	})
	go func() {
		done <- serve(ctx, handler, plain, secure, &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12})
	}()
	addr := secure.Addr().String()

	// HTTP/2 from the first byte, over TLS without ALPN: an h2c transport
	// whose connections are TLS connections that offer no protocol.
	priorKnowledge := &http.Transport{
		Protocols: new(http.Protocols),
		DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
			c, err := (&net.Dialer{}).DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			tc := tls.Client(c, &tls.Config{RootCAs: roots, ServerName: "127.0.0.1"})
			if err := tc.HandshakeContext(ctx); err != nil {
				return nil, err
			}
			if p := tc.ConnectionState().NegotiatedProtocol; p != "" {
				return nil, fmt.Errorf("ALPN negotiated %q", p)
			}
			return tc, nil
		},
	}
	priorKnowledge.Protocols.SetUnencryptedHTTP2(true)
	alpn := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots}, ForceAttemptHTTP2: true}
	http1 := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots}, TLSNextProto: map[string]func(string, *tls.Conn) http.RoundTripper{}}

	for _, c := range []struct {
		name      string
		transport *http.Transport
		url       string
		want      string
	}{
		{"prior knowledge", priorKnowledge, "http://" + addr + "/", "HTTP/2.0 tls=true"},
		{"ALPN", alpn, "https://" + addr + "/", "HTTP/2.0 tls=true"},
		{"HTTP/1.1", http1, "https://" + addr + "/", "HTTP/1.1 tls=true"},
		{"plain", http1, "http://" + plain.Addr().String() + "/", "HTTP/1.1 tls=false"},
	} {
		resp, err := (&http.Client{Timeout: 3 * time.Second, Transport: c.transport}).Get(c.url)
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if string(body) != c.want {
			t.Errorf("%s: %q, want %q", c.name, body, c.want)
		}
		c.transport.CloseIdleConnections()
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("serve after cancel: %v", err)
	}
}
