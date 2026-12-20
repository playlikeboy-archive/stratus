// Command stratus is a local emulator of the AWS services an application
// needs in development and end-to-end tests.
package main

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/stratus-emulator/stratus/internal/awsapi"
	"github.com/stratus-emulator/stratus/internal/manifest"
	"github.com/stratus-emulator/stratus/internal/server"
)

const shutdownTimeout = 5 * time.Second

func main() {
	if err := run(os.Args[1:]); err != nil {
		slog.Error("stratus failed", "error", err)
		os.Exit(1)
	}
}

// version is the release, set when the binary is built: -ldflags "-X main.version=v1.2.3".
var version = "dev"

func run(args []string) error {
	flags := flag.NewFlagSet("stratus", flag.ContinueOnError)
	showVersion := flags.Bool("version", false, "print the version and exit")
	listen := flags.String("listen", ":4566", "address to listen on")
	manifestPath := flags.String("manifest", "", "YAML file with the resources to create at start")
	region := flags.String("region", awsapi.DefaultRegion, "region of every resource")
	account := flags.String("account", awsapi.DefaultAccount, "id of the default account, 12 digits: the account of every request whose access key names no other account")
	healthcheck := flags.Bool("healthcheck", false, "check that a running stratus on -listen is ready, then exit")
	ttlInterval := flags.Duration("ttl-interval", 0, "how often to delete expired DynamoDB items in the background, for example 1m; 0 only on POST /_stratus/expire-ttl")
	dataDir := flags.String("data-dir", "", "existing directory to keep S3 object bytes in, under a directory removed on exit; when empty the user's cache directory, else /var/tmp (never /tmp, often a tmpfs held in memory)")
	stateDir := flags.String("state-dir", "", "directory to keep the data of the manifest's resources in across restarts, S3 object bytes included; which resources, the manifest's persistence says (all, when it says nothing); empty keeps nothing")
	stateInterval := flags.Duration("state-interval", server.DefaultStateInterval, "how often to save the state to -state-dir, besides on exit")
	scheduleInterval := flags.Duration("schedule-interval", 0, "how often to fire the EventBridge scheduled rules and the Scheduler schedules whose time has come, for example 10s; 0 only on POST /_stratus/fire-schedules")
	var iam iamFlag
	flags.Var(&iam, "enforce-iam", "evaluate IAM policies on every request: -enforce-iam denies what they do not allow, -enforce-iam=log allows it and logs what would be denied; off by default")
	enforceCapacity := flags.Bool("enforce-capacity", false, "throttle what exceeds a resource's capacity, as AWS does: the provisioned throughput of a DynamoDB table or global secondary index, the limits of a shard of a provisioned Kinesis stream; off by default, when nothing is throttled")
	var https tlsOptions
	tlsListen := flags.String("tls-listen", "", "address to also serve HTTPS on, for example :4567")
	flags.StringVar(&https.certFile, "tls-cert", "", "certificate file for -tls-listen; a self-signed one is generated when empty")
	flags.StringVar(&https.keyFile, "tls-key", "", "private key file for -tls-cert")
	flags.StringVar(&https.hosts, "tls-hosts", "localhost,127.0.0.1,::1", "names and addresses a generated certificate is valid for")
	flags.StringVar(&https.certOut, "tls-cert-out", "", "file to write a generated certificate to, for clients to trust")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if *showVersion {
		fmt.Println("stratus", version)
		return nil
	}
	if *healthcheck {
		return checkReady(*listen)
	}

	var resources manifest.Manifest
	if *manifestPath != "" {
		loaded, err := manifest.Load(*manifestPath)
		if err != nil {
			return err
		}
		resources = loaded
	}
	emulator, err := server.New(server.Config{
		Identity:      awsapi.Identity{Account: *account, Region: *region},
		Manifest:      resources,
		DataDir:       *dataDir,
		TTLInterval:   *ttlInterval,
		StateDir:      *stateDir,
		StateInterval: *stateInterval,

		ScheduleInterval: *scheduleInterval,
		IAM:              iam.mode,
		EnforceCapacity:  *enforceCapacity,
	})
	if err != nil {
		return fmt.Errorf("creating the manifest's resources: %w", err)
	}
	defer func() { _ = emulator.Close() }()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", *listen)
	if err != nil {
		return err
	}
	// HTTPS listens before anything is served, so a client that saw
	// /_stratus/ready over HTTP finds HTTPS listening too.
	var secure net.Listener
	var tlsConfig *tls.Config
	if *tlsListen != "" {
		cert, err := https.certificate()
		if err != nil {
			return err
		}
		if secure, err = (&net.ListenConfig{}).Listen(ctx, "tcp", *tlsListen); err != nil {
			return err
		}
		tlsConfig = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
		slog.Info("stratus serves HTTPS", "listen", secure.Addr().String())
	}
	slog.Info("stratus is ready", "version", version, "listen", listener.Addr().String(), "region", *region, "manifest", *manifestPath, "stateDir", *stateDir)
	return serve(ctx, emulator, listener, secure, tlsConfig)
}

// serve answers on listener, and over HTTPS on secure when it is not nil,
// until ctx is done. Each listener has an http.Server of its own: one server
// serving both sets HTTP/2 up once, for whichever starts first, and when that
// was the plain one, HTTPS announced HTTP/2 it then could not serve.
func serve(ctx context.Context, handler http.Handler, listener, secure net.Listener, tlsConfig *tls.Config) error {
	// No read or write timeout: a long-polling receive is a slow request by design.
	plain := &http.Server{Handler: handler, ReadHeaderTimeout: 10 * time.Second}
	// HTTP/2 without TLS (h2c, with prior knowledge) too: the AWS SDK for
	// Java v2's async client, and so the KCL, speaks only HTTP/2 to Kinesis.
	plain.Protocols = new(http.Protocols)
	plain.Protocols.SetHTTP1(true)
	plain.Protocols.SetUnencryptedHTTP2(true)
	servers := []*http.Server{plain}
	served := make(chan error, 2)
	go func() { served <- plain.Serve(listener) }()
	if secure != nil {
		s, l := newHTTPSServer(handler, secure, tlsConfig)
		servers = append(servers, s)
		go func() { served <- s.Serve(l) }()
	}

	select {
	case err := <-served:
		for _, s := range servers {
			_ = s.Close()
		}
		return err
	case <-ctx.Done():
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	var errs []error
	for _, s := range servers {
		if err := s.Shutdown(shutdownCtx); err != nil {
			// Long-polling receivers are still open: cut them.
			errs = append(errs, s.Close())
		}
	}
	return errors.Join(errs...)
}

// checkReady is the container health check: the image has no shell or curl.
func checkReady(listen string) error {
	addr := listen
	if strings.HasPrefix(addr, ":") {
		addr = "127.0.0.1" + addr
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+"/_stratus/ready", nil)
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("stratus is not ready: HTTP %d", resp.StatusCode)
	}
	return nil
}

// iamFlag is the value of -enforce-iam: a boolean flag that also takes the
// mode "log", so that -enforce-iam alone turns enforcement on.
type iamFlag struct{ mode server.IAMMode }

func (f *iamFlag) String() string { return f.mode.String() }

func (f *iamFlag) Set(value string) error {
	mode, err := server.ParseIAMMode(value)
	if err != nil {
		return err
	}
	f.mode = mode
	return nil
}

// IsBoolFlag lets the flag stand without a value.
func (f *iamFlag) IsBoolFlag() bool { return true }
