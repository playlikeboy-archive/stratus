package lambda

import (
	"bytes"
	"cmp"
	"context"
	"debug/elf"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

// A native function is a provided.* function whose zip holds an executable
// bootstrap: stratus runs it as a child process and serves it the Lambda
// Runtime API on a loopback port of its own. Processes are started on the
// first invocation and kept warm; each serves one invocation at a time.

const (
	runtimeAPIVersion = "/2018-06-01/runtime"
	// initTimeout is how long a new process may take to ask for its first
	// invocation, besides the function's timeout.
	initTimeout = 10 * time.Second
	// maxLogBuffer is how much of a process's output is kept for log tails.
	maxLogBuffer = 64 * 1024
)

var errPoolClosed = errors.New("the function was updated or deleted")

// pool is the processes of one revision of one function version.
type pool struct {
	s     *Service
	t     target
	slots chan struct{}
	done  chan struct{}

	mu     sync.Mutex
	idle   []*instance
	all    map[*instance]bool
	closed bool
}

func poolKey(name, version, revision string) string {
	return name + ":" + version + ":" + revision
}

// poolFor returns the pool of the target's revision, created on first use.
func (s *Service) poolFor(t target) *pool {
	key := poolKey(t.name, t.version, t.code.Sha256+"/"+t.revision)
	s.mu.Lock()
	defer s.mu.Unlock()
	if p, ok := s.pools[key]; ok {
		return p
	}
	size := defaultInstances
	if t.reserved != nil && *t.reserved > 0 {
		size = *t.reserved
	}
	p := &pool{s: s, t: t, slots: make(chan struct{}, size), done: make(chan struct{}), all: map[*instance]bool{}}
	s.pools[key] = p
	return p
}

// takePoolsLocked removes the pools of a function version, which the
// caller then closes.
func (s *Service) takePoolsLocked(name, version string) []*pool {
	var out []*pool
	prefix := name + ":" + version + ":"
	for key, p := range s.pools {
		if strings.HasPrefix(key, prefix) {
			out = append(out, p)
			delete(s.pools, key)
		}
	}
	return out
}

func closePools(pools []*pool) {
	for _, p := range pools {
		p.close(false)
	}
}

// close stops the idle processes, and with now the busy ones too; a busy
// process left running stops when its invocation ends.
func (p *pool) close(now bool) {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	close(p.done)
	victims := p.idle
	p.idle = nil
	if now {
		victims = victims[:0]
		for inst := range p.all {
			victims = append(victims, inst)
		}
	}
	p.mu.Unlock()
	for _, inst := range victims {
		inst.kill()
	}
}

func (p *pool) acquire(ctx context.Context) (*instance, error) {
	select {
	case p.slots <- struct{}{}:
	case <-p.done:
		return nil, errPoolClosed
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		<-p.slots
		return nil, errPoolClosed
	}
	for len(p.idle) > 0 {
		inst := p.idle[len(p.idle)-1]
		p.idle = p.idle[:len(p.idle)-1]
		if inst.alive() {
			p.mu.Unlock()
			return inst, nil
		}
		delete(p.all, inst)
	}
	p.mu.Unlock()
	inst, err := p.s.startInstance(p.t)
	if err != nil {
		<-p.slots
		return nil, err
	}
	p.mu.Lock()
	closed := p.closed
	if !closed {
		p.all[inst] = true
	}
	p.mu.Unlock()
	if closed {
		inst.kill()
		<-p.slots
		return nil, errPoolClosed
	}
	return inst, nil
}

func (p *pool) release(inst *instance, healthy bool) {
	p.mu.Lock()
	keep := healthy && !p.closed && inst.alive()
	if keep {
		p.idle = append(p.idle, inst)
	} else {
		delete(p.all, inst)
	}
	p.mu.Unlock()
	if !keep {
		inst.kill()
	}
	<-p.slots
}

// callNative runs one invocation on a process of the function.
func (s *Service) callNative(ctx context.Context, t target, id string, payload []byte, clientContext string, wantLog bool) runOutput {
	if t.code.File == "" {
		return functionError("Runtime.InvalidEntrypoint", "Couldn't find valid bootstrap(s): [/var/task/bootstrap /opt/bootstrap]")
	}
	// The runtime interface clients parse Lambda-Runtime-Client-Context as
	// JSON, so the header carries the decoded document, not Invoke's base64.
	// Invoke has refused a context that does not decode.
	clientContext, _ = decodeClientContext(clientContext)
	p := s.poolFor(t)
	inst, err := p.acquire(ctx)
	if err != nil {
		var se *startError
		if errors.As(err, &se) {
			return functionError(se.errType, se.message)
		}
		return functionError("Runtime.Unavailable", "the function "+t.name+" could not be run: "+err.Error())
	}
	out, healthy := inst.invoke(ctx, t, &pending{
		id: id, payload: payload, arn: t.invokedARN, clientContext: clientContext,
		deadline: time.Now().Add(time.Duration(t.settings.Timeout) * time.Second),
		done:     make(chan runOutput, 1),
	}, wantLog)
	p.release(inst, healthy)
	return out
}

// startError is a process that could not be started, as the function error
// Lambda reports for it.
type startError struct {
	errType string
	message string
}

func (e *startError) Error() string { return e.errType + ": " + e.message }

// instance is one running bootstrap process and its Runtime API.
type instance struct {
	name string
	cmd  *exec.Cmd
	srv  *http.Server
	logs *logBuffer

	invocations chan *pending
	ready       chan struct{} // closed at the first request for an invocation
	readyOnce   sync.Once
	initFailed  chan struct{}
	initOnce    sync.Once
	initError   []byte
	exited      chan struct{}
	exitErr     error
	stopping    chan struct{}
	killOnce    sync.Once

	mu      sync.Mutex
	current *pending
}

type pending struct {
	id            string
	payload       []byte
	arn           string
	clientContext string
	deadline      time.Time
	done          chan runOutput
}

// startInstance unpacks the function's code, opens its Runtime API and
// starts its bootstrap.
func (s *Service) startInstance(t target) (*instance, error) {
	dir, err := s.unpack(t.code.File)
	if err != nil {
		return nil, &startError{"Runtime.InvalidEntrypoint", "unpacking the function's code failed: " + err.Error()}
	}
	bootstrap := filepath.Join(dir, "bootstrap")
	info, err := os.Stat(bootstrap)
	if err != nil || info.IsDir() {
		return nil, &startError{"Runtime.InvalidEntrypoint", "Couldn't find valid bootstrap(s): [/var/task/bootstrap /opt/bootstrap]"}
	}
	// Lambda requires the bootstrap to be executable; stratus makes it so,
	// as a zip made on Windows loses the permission.
	if info.Mode()&0o100 == 0 {
		if err := os.Chmod(bootstrap, info.Mode()|0o700); err != nil {
			return nil, &startError{"Runtime.InvalidEntrypoint", err.Error()}
		}
	}
	if err := checkBinary(bootstrap); err != nil {
		return nil, &startError{"Runtime.InvalidEntrypoint", err.Error()}
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, &startError{"Runtime.Unavailable", "opening the Runtime API failed: " + err.Error()}
	}
	inst := &instance{
		name: t.name, logs: newLogBuffer(t.name),
		invocations: make(chan *pending), ready: make(chan struct{}), initFailed: make(chan struct{}),
		exited: make(chan struct{}), stopping: make(chan struct{}),
	}
	inst.srv = &http.Server{Handler: inst.runtimeAPI(), ReadHeaderTimeout: time.Minute}
	go func() { _ = inst.srv.Serve(ln) }()

	cmd := exec.Command(bootstrap) //nolint:gosec // running the function's own bootstrap is the point
	cmd.Dir = dir
	cmd.Env = s.environment(t, dir, ln.Addr().String())
	cmd.Stdout, cmd.Stderr = inst.logs, inst.logs
	setProcessGroup(cmd)
	if err := cmd.Start(); err != nil {
		_ = inst.srv.Close()
		message := "starting the bootstrap failed: " + err.Error()
		if errors.Is(err, syscall.ENOEXEC) {
			message = fmt.Sprintf("the bootstrap cannot run on this machine (%s/%s): build it for it, or run the function as an endpoint function", runtime.GOOS, runtime.GOARCH)
		}
		return nil, &startError{"Runtime.InvalidEntrypoint", message}
	}
	inst.cmd = cmd
	go func() {
		inst.exitErr = cmd.Wait()
		close(inst.exited)
		inst.kill()
	}()
	return inst, nil
}

// checkBinary refuses an ELF binary built for another machine than the one
// stratus runs on, with a message that says so.
func checkBinary(path string) error {
	f, err := elf.Open(path)
	if err != nil {
		return nil // not ELF: a script, or another format the system may run
	}
	defer func() { _ = f.Close() }()
	want := map[string]elf.Machine{"amd64": elf.EM_X86_64, "arm64": elf.EM_AARCH64, "386": elf.EM_386, "arm": elf.EM_ARM}
	if runtime.GOOS != "linux" {
		return fmt.Errorf("the bootstrap is a Linux binary and stratus runs on %s/%s: run stratus on Linux (its Docker image), or run the function as an endpoint function", runtime.GOOS, runtime.GOARCH)
	}
	if m, ok := want[runtime.GOARCH]; ok && f.Machine != m {
		return fmt.Errorf("the bootstrap is built for %s and stratus runs on linux/%s: build it with GOARCH=%s, or run the function as an endpoint function", f.Machine, runtime.GOARCH, runtime.GOARCH)
	}
	return nil
}

// environment is the environment of a native function's process: what
// Lambda sets, then the function's own variables.
func (s *Service) environment(t target, dir, api string) []string {
	now := time.Now().UTC()
	env := []string{
		"AWS_LAMBDA_RUNTIME_API=" + api,
		"_HANDLER=" + t.settings.Handler,
		"LAMBDA_TASK_ROOT=" + dir,
		"LAMBDA_RUNTIME_DIR=" + dir,
		"AWS_REGION=" + s.identity.Region,
		"AWS_DEFAULT_REGION=" + s.identity.Region,
		"AWS_LAMBDA_FUNCTION_NAME=" + t.name,
		"AWS_LAMBDA_FUNCTION_VERSION=" + t.version,
		"AWS_LAMBDA_FUNCTION_MEMORY_SIZE=" + strconv.Itoa(t.settings.MemorySize),
		"AWS_LAMBDA_LOG_GROUP_NAME=/aws/lambda/" + t.name,
		"AWS_LAMBDA_LOG_STREAM_NAME=" + now.Format("2006/01/02") + "/[" + t.version + "]" + strings.ReplaceAll(t.revision, "-", ""),
		"AWS_LAMBDA_INITIALIZATION_TYPE=on-demand",
		"AWS_ACCESS_KEY_ID=" + cmp.Or(s.cfg.AccessKeyID, "stratus"),
		"AWS_SECRET_ACCESS_KEY=stratus",
		"AWS_SESSION_TOKEN=stratus",
		"TZ=:UTC",
		"LANG=en_US.UTF-8",
		"PATH=/usr/local/bin:/usr/bin/:/bin:/opt/bin",
		"LD_LIBRARY_PATH=" + dir + ":" + filepath.Join(dir, "lib") + ":/lib64:/usr/lib64:/opt/lib",
	}
	for k, v := range t.settings.Environment {
		env = append(env, k+"="+v)
	}
	return env
}

func (inst *instance) alive() bool {
	select {
	case <-inst.stopping:
		return false
	default:
		return true
	}
}

// kill stops the process, with every process it started, and its Runtime
// API.
func (inst *instance) kill() {
	inst.killOnce.Do(func() {
		close(inst.stopping)
		if inst.cmd != nil {
			killProcess(inst.cmd)
		}
		_ = inst.srv.Close()
	})
}

// invoke hands one invocation to the process and waits for its outcome; it
// reports whether the process can take another.
func (inst *instance) invoke(ctx context.Context, t target, p *pending, wantLog bool) (runOutput, bool) {
	mark := inst.logs.mark()
	deadline := time.NewTimer(time.Until(p.deadline))
	defer deadline.Stop()
	initDeadline := time.NewTimer(time.Until(p.deadline) + initTimeout)
	defer initDeadline.Stop()

	fail := func(out runOutput) (runOutput, bool) {
		inst.kill()
		out.logs = inst.logs.since(mark)
		return out, false
	}
	exited := func() (runOutput, bool) {
		message := "Runtime exited without providing a reason"
		if inst.exitErr != nil {
			message = "Runtime exited with error: " + inst.exitErr.Error()
		}
		return fail(functionError("Runtime.ExitError", "RequestId: "+p.id+" Error: "+message))
	}
	select {
	case <-inst.ready:
	case <-inst.initFailed:
		return fail(initFailure(inst.initError))
	case <-inst.exited:
		return exited()
	case <-initDeadline.C:
		return fail(functionError("Sandbox.Timedout", "RequestId: "+p.id+" Error: the runtime did not ask for an invocation in time"))
	case <-ctx.Done():
		return fail(functionError("Runtime.Unavailable", "the invocation was cancelled"))
	}
	select {
	case inst.invocations <- p:
	case <-inst.initFailed:
		return fail(initFailure(inst.initError))
	case <-inst.exited:
		return exited()
	case <-deadline.C:
		return fail(timedOut(p.id, t))
	case <-ctx.Done():
		return fail(functionError("Runtime.Unavailable", "the invocation was cancelled"))
	}
	select {
	case out := <-p.done:
		if wantLog {
			inst.logs.settle()
		}
		out.logs = inst.logs.since(mark)
		return out, true
	case <-inst.exited:
		return exited()
	case <-deadline.C:
		return fail(timedOut(p.id, t))
	case <-ctx.Done():
		return fail(functionError("Runtime.Unavailable", "the invocation was cancelled"))
	}
}

func initFailure(body []byte) runOutput {
	var doc struct {
		ErrorType string `json:"errorType"`
	}
	if json.Unmarshal(body, &doc) == nil && doc.ErrorType != "" {
		return runOutput{payload: body, failed: true}
	}
	return functionError("Runtime.InitError", strings.TrimSpace(string(body)))
}

// runtimeAPI serves the Lambda Runtime API to the process.
func (inst *instance) runtimeAPI() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+runtimeAPIVersion+"/invocation/next", inst.next)
	mux.HandleFunc("POST "+runtimeAPIVersion+"/invocation/{id}/response", inst.respond)
	mux.HandleFunc("POST "+runtimeAPIVersion+"/invocation/{id}/error", inst.fail)
	mux.HandleFunc("POST "+runtimeAPIVersion+"/init/error", inst.initErr)
	return mux
}

func runtimeError(w http.ResponseWriter, status int, errType, message string) {
	body, _ := json.Marshal(map[string]string{"errorType": errType, "errorMessage": message}) // plain maps always marshal
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

func accepted(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	_, _ = w.Write([]byte(`{"status":"OK"}`))
}

func (inst *instance) next(w http.ResponseWriter, r *http.Request) {
	inst.readyOnce.Do(func() { close(inst.ready) })
	select {
	case p := <-inst.invocations:
		inst.mu.Lock()
		inst.current = p
		inst.mu.Unlock()
		h := w.Header()
		h.Set("Content-Type", "application/json")
		h.Set("Lambda-Runtime-Aws-Request-Id", p.id)
		h.Set("Lambda-Runtime-Deadline-Ms", strconv.FormatInt(p.deadline.UnixMilli(), 10))
		h.Set("Lambda-Runtime-Invoked-Function-Arn", p.arn)
		h.Set("Lambda-Runtime-Trace-Id", "Root=1-"+strconv.FormatInt(time.Now().Unix(), 16)+"-"+strings.ReplaceAll(p.id, "-", "")[:24]+";Sampled=0")
		if p.clientContext != "" {
			h.Set("Lambda-Runtime-Client-Context", p.clientContext)
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(p.payload)
	case <-inst.stopping:
		runtimeError(w, http.StatusInternalServerError, "Runtime.Stopping", "the runtime is being stopped")
	case <-r.Context().Done():
	}
}

// take returns the invocation of id, which the process is answering.
func (inst *instance) take(id string) *pending {
	inst.mu.Lock()
	defer inst.mu.Unlock()
	p := inst.current
	if p == nil || p.id != id {
		return nil
	}
	inst.current = nil
	return p
}

func (inst *instance) respond(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(io.LimitReader(r.Body, maxPayload+1))
	if err != nil {
		runtimeError(w, http.StatusBadRequest, "InvalidRequest", err.Error())
		return
	}
	p := inst.take(r.PathValue("id"))
	if p == nil {
		runtimeError(w, http.StatusBadRequest, "InvalidRequestID", "Invalid request ID")
		return
	}
	if len(body) > maxPayload {
		p.done <- functionError("Function.ResponseSizeTooLarge", "Response payload size exceeded maximum allowed payload size (6291556 bytes).")
		runtimeError(w, http.StatusRequestEntityTooLarge, "Function.ResponseSizeTooLarge", "Response payload size exceeded maximum allowed payload size (6291556 bytes).")
		return
	}
	p.done <- runOutput{payload: body}
	accepted(w)
}

func (inst *instance) fail(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(io.LimitReader(r.Body, maxPayload))
	if err != nil {
		runtimeError(w, http.StatusBadRequest, "InvalidRequest", err.Error())
		return
	}
	p := inst.take(r.PathValue("id"))
	if p == nil {
		runtimeError(w, http.StatusBadRequest, "InvalidRequestID", "Invalid request ID")
		return
	}
	p.done <- errorOutput(body, r.Header.Get("Lambda-Runtime-Function-Error-Type"))
	accepted(w)
}

// errorOutput is the function error a runtime reported: its document, or
// one made of the error type header when the body is not one.
func errorOutput(body []byte, headerType string) runOutput {
	var doc map[string]json.RawMessage
	if json.Unmarshal(body, &doc) == nil {
		if _, ok := doc["errorType"]; ok || headerType == "" {
			return runOutput{payload: bytes.Clone(body), failed: true}
		}
	}
	return functionError(headerType, strings.TrimSpace(string(body)))
}

func (inst *instance) initErr(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(io.LimitReader(r.Body, maxPayload))
	if t := r.Header.Get("Lambda-Runtime-Function-Error-Type"); t != "" && !json.Valid(body) {
		body = functionError(t, strings.TrimSpace(string(body))).payload
	}
	inst.initOnce.Do(func() {
		inst.initError = body
		close(inst.initFailed)
	})
	accepted(w)
}

// logBuffer keeps the last output of a process, for log tails, and logs it
// line by line.
type logBuffer struct {
	function string

	mu      sync.Mutex
	buf     []byte
	written int64 // bytes written in all
	partial []byte
}

func newLogBuffer(function string) *logBuffer { return &logBuffer{function: function} }

func (l *logBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	l.buf = append(l.buf, p...)
	if len(l.buf) > maxLogBuffer {
		l.buf = append([]byte(nil), l.buf[len(l.buf)-maxLogBuffer:]...)
	}
	l.written += int64(len(p))
	l.partial = append(l.partial, p...)
	var lines []string
	for {
		i := bytes.IndexByte(l.partial, '\n')
		if i < 0 {
			break
		}
		lines = append(lines, string(l.partial[:i]))
		l.partial = l.partial[i+1:]
	}
	if len(l.partial) > maxLogBuffer {
		lines = append(lines, string(l.partial))
		l.partial = nil
	}
	l.mu.Unlock()
	for _, line := range lines {
		slog.Info("lambda function output", "function", l.function, "line", line)
	}
	return len(p), nil
}

func (l *logBuffer) mark() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.written
}

// since returns the output written after the mark, as far as it is kept.
func (l *logBuffer) since(mark int64) []byte {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := l.written - mark
	if n > int64(len(l.buf)) {
		n = int64(len(l.buf))
	}
	return bytes.Clone(l.buf[int64(len(l.buf))-n:])
}

// settle waits a moment for output the process wrote before it answered,
// which may still be on its way through the pipe.
func (l *logBuffer) settle() {
	last := l.mark()
	for range 10 {
		time.Sleep(10 * time.Millisecond)
		now := l.mark()
		if now == last {
			return
		}
		last = now
	}
}
