package main

import (
	"context"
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
