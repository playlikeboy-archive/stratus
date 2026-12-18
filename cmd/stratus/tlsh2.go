package main

import (
	"context"
	"crypto/tls"
	"net"
	"net/http"
	"time"
)

// The HTTPS listener serves HTTP/2 whether a client negotiates it with ALPN
// or simply starts with it. The AWS SDK for Java v2's async client, which the
// KCL uses, does the latter by default (ProtocolNegotiation.ASSUME_PROTOCOL),
// as Kinesis allows; net/http, given a *tls.Conn, serves HTTP/2 only after
// ALPN. So the server is given the TLS connections behind a type it does not
// know as TLS: it then looks for the HTTP/2 preface itself, as it does for
// h2c, and serves HTTP/1.1 otherwise. Requests get their Request.TLS back
// from the connection.

type tlsConnKey struct{}

// opaqueTLSConn is a TLS connection that does not tell net/http it is one.
// The handshake runs on its first read or write.
type opaqueTLSConn struct{ tls *tls.Conn }

func (c opaqueTLSConn) Read(b []byte) (int, error)         { return c.tls.Read(b) }
func (c opaqueTLSConn) Write(b []byte) (int, error)        { return c.tls.Write(b) }
func (c opaqueTLSConn) Close() error                       { return c.tls.Close() }
func (c opaqueTLSConn) LocalAddr() net.Addr                { return c.tls.LocalAddr() }
func (c opaqueTLSConn) RemoteAddr() net.Addr               { return c.tls.RemoteAddr() }
func (c opaqueTLSConn) SetDeadline(t time.Time) error      { return c.tls.SetDeadline(t) }
func (c opaqueTLSConn) SetReadDeadline(t time.Time) error  { return c.tls.SetReadDeadline(t) }
func (c opaqueTLSConn) SetWriteDeadline(t time.Time) error { return c.tls.SetWriteDeadline(t) }

type opaqueTLSListener struct {
	net.Listener
	config *tls.Config
}

func (l opaqueTLSListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return opaqueTLSConn{tls.Server(c, l.config)}, nil
}

// newHTTPSServer returns the server of the HTTPS listener and the listener
// to serve it on.
func newHTTPSServer(handler http.Handler, secure net.Listener, config *tls.Config) (*http.Server, net.Listener) {
	config = config.Clone()
	if len(config.NextProtos) == 0 {
		config.NextProtos = []string{"h2", "http/1.1"}
	}
	s := &http.Server{
		ReadHeaderTimeout: 10 * time.Second,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if tc, ok := r.Context().Value(tlsConnKey{}).(*tls.Conn); ok && r.TLS == nil {
				state := tc.ConnectionState()
				r.TLS = &state
			}
			handler.ServeHTTP(w, r)
		}),
		ConnContext: func(ctx context.Context, c net.Conn) context.Context {
			if oc, ok := c.(opaqueTLSConn); ok {
				return context.WithValue(ctx, tlsConnKey{}, oc.tls)
			}
			return ctx
		},
		Protocols: new(http.Protocols),
	}
	s.Protocols.SetHTTP1(true)
	s.Protocols.SetUnencryptedHTTP2(true)
	return s, opaqueTLSListener{Listener: secure, config: config}
}
