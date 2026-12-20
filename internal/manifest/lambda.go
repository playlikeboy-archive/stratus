package manifest

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/stratus-emulator/stratus/internal/lambda"
)

type Lambda struct {
	// Persistence keeps every function, with its code, versions, aliases
	// and event source mappings, across a restart of an emulator given
	// -state-dir; unset, it follows the manifest's.
	Persistence *bool      `yaml:"persistence"`
	Functions   []Function `yaml:"functions"`

	dir string // the manifest's directory, which zipFile is relative to
}

// Function is a Lambda function. stratus runs no language runtimes: a
// function is backed by an endpoint speaking the Runtime Interface Emulator
// protocol, or is a provided.al2/provided.al2023 function whose zip holds
// an executable bootstrap.
type Function struct {
	Name string `yaml:"name"`
	// Endpoint is the URL of a Runtime Interface Emulator, such as
	// http://orders-fn:8080; it takes precedence over the code.
	Endpoint string `yaml:"endpoint"`
	Runtime  string `yaml:"runtime"`
	Handler  string `yaml:"handler"`
	// ZipFile is the function's code, a zip named relative to the manifest.
	ZipFile string `yaml:"zipFile"`
	// Image is the container image URI a function with an endpoint shows.
	Image          string            `yaml:"image"`
	Role           string            `yaml:"role"`
	Description    string            `yaml:"description"`
	Environment    map[string]string `yaml:"environment"`
	TimeoutSeconds int               `yaml:"timeoutSeconds"`
	MemorySize     int               `yaml:"memorySize"`
	Tags           map[string]string `yaml:"tags"`
	EventSources   []EventSource     `yaml:"eventSources"`
	// Persistence keeps this function across a restart of an emulator given
	// -state-dir; unset, it follows the service's.
	Persistence *bool `yaml:"persistence"`
}

// EventSource maps a queue, a stream or a table's stream of this manifest
// to the function.
type EventSource struct {
	Queue  string `yaml:"queue"`
	Stream string `yaml:"stream"`
	// Table reads the stream of a table, which must declare one.
	Table                 string `yaml:"table"`
	BatchSize             int    `yaml:"batchSize"`
	BatchingWindowSeconds int    `yaml:"batchingWindowSeconds"`
	// StartingPosition is TRIM_HORIZON (the default) or LATEST, for streams.
	StartingPosition           string `yaml:"startingPosition"`
	Enabled                    *bool  `yaml:"enabled"`
	ReportBatchItemFailures    bool   `yaml:"reportBatchItemFailures"`
	MaximumRetryAttempts       *int   `yaml:"maximumRetryAttempts"`
	BisectBatchOnFunctionError bool   `yaml:"bisectBatchOnFunctionError"`
}

var validFunctionName = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,64}$`)

// setDir names the manifest's directory and checks that the zip files are
// there.
func (l *Lambda) setDir(dir string) error {
	l.dir = dir
	for _, f := range l.Functions {
		if f.ZipFile == "" {
			continue
		}
		if _, err := os.Stat(l.path(f.ZipFile)); err != nil {
			return fmt.Errorf("lambda function %q: zipFile: %w", f.Name, err)
		}
	}
	return nil
}

func (l Lambda) path(file string) string {
	if filepath.IsAbs(file) || l.dir == "" {
		return file
	}
	return filepath.Join(l.dir, file)
}

// validate checks the functions against the manifest's queues, streams and
// tables.
func (l Lambda) validate(m Manifest) error {
	queues, streams, tables := map[string]bool{}, map[string]bool{}, map[string]bool{}
	for _, q := range m.SQS.Queues {
		queues[q.Name] = true
	}
	for _, s := range m.Kinesis.Streams {
		streams[s.Name] = true
	}
	for _, t := range m.DynamoDB.Tables {
		tables[t.Name] = t.Stream != ""
	}
	names := map[string]bool{}
	for i, f := range l.Functions {
		switch {
		case f.Name == "":
			return fmt.Errorf("lambda.functions[%d]: name is required", i)
		case !validFunctionName.MatchString(f.Name):
			return fmt.Errorf("lambda.functions: %q is not a valid function name: 1 to 64 letters, digits, - and _", f.Name)
		case names[f.Name]:
			return fmt.Errorf("lambda.functions: %q is declared twice", f.Name)
		case f.Endpoint != "" && !strings.HasPrefix(f.Endpoint, "http://") && !strings.HasPrefix(f.Endpoint, "https://"):
			return fmt.Errorf("lambda.functions: %q: endpoint %q is not an http:// or https:// URL", f.Name, f.Endpoint)
		case f.Endpoint == "" && f.ZipFile == "":
			return fmt.Errorf("lambda.functions: %q needs an endpoint (a Runtime Interface Emulator, such as an AWS base image on port 8080), "+
				"or a runtime and a zipFile; stratus runs provided.al2 and provided.al2023 functions itself", f.Name)
		case f.ZipFile != "" && f.Runtime == "":
			return fmt.Errorf("lambda.functions: %q has a zipFile and no runtime", f.Name)
		case f.ZipFile != "" && f.Image != "":
			return fmt.Errorf("lambda.functions: %q has both a zipFile and an image; give one", f.Name)
		case f.TimeoutSeconds < 0 || f.TimeoutSeconds > 1800:
			return fmt.Errorf("lambda.functions: %q: timeoutSeconds is between 1 and 1800", f.Name)
		case f.MemorySize != 0 && (f.MemorySize < 128 || f.MemorySize > 10240):
			return fmt.Errorf("lambda.functions: %q: memorySize is between 128 and 10240", f.Name)
		}
		names[f.Name] = true
		for j, src := range f.EventSources {
			set := 0
			for _, v := range []string{src.Queue, src.Stream, src.Table} {
				if v != "" {
					set++
				}
			}
			where := fmt.Sprintf("lambda.functions: %q: eventSources[%d]", f.Name, j)
			switch {
			case set != 1:
				return fmt.Errorf("%s needs exactly one of queue, stream and table", where)
			case src.Queue != "" && !queues[src.Queue]:
				return fmt.Errorf("%s reads the queue %q, which is not declared", where, src.Queue)
			case src.Stream != "" && !streams[src.Stream]:
				return fmt.Errorf("%s reads the stream %q, which is not declared", where, src.Stream)
			case src.Table != "":
				hasStream, declared := tables[src.Table]
				if !declared {
					return fmt.Errorf("%s reads the table %q, which is not declared", where, src.Table)
				}
				if !hasStream {
					return fmt.Errorf("%s reads the table %q, which declares no stream", where, src.Table)
				}
			}
			switch {
			case src.Queue != "" && (src.StartingPosition != "" || src.MaximumRetryAttempts != nil || src.BisectBatchOnFunctionError):
				return fmt.Errorf("%s: startingPosition, maximumRetryAttempts and bisectBatchOnFunctionError apply to streams only", where)
			case src.StartingPosition != "" && src.StartingPosition != "TRIM_HORIZON" && src.StartingPosition != "LATEST":
				return fmt.Errorf("%s: startingPosition %q is not TRIM_HORIZON or LATEST", where, src.StartingPosition)
			case src.BatchSize < 0 || src.BatchingWindowSeconds < 0:
				return fmt.Errorf("%s: batchSize and batchingWindowSeconds cannot be negative", where)
			}
		}
	}
	return nil
}

// checkBucketFunction checks a bucket notification to a function of the
// manifest.
func (l Lambda) checkBucketFunction(bucket string, n BucketNotification) error {
	if n.Queue != "" || n.Topic != "" {
		return fmt.Errorf("s3.buckets: %q has a notification with a function and a queue or a topic; give one", bucket)
	}
	for _, f := range l.Functions {
		if f.Name == n.Function {
			return nil
		}
	}
	return fmt.Errorf("s3.buckets: %q notifies the function %q, which is not declared", bucket, n.Function)
}

// apply creates the functions and their event source mappings, or gives
// those that exist, as after a restore, the manifest's settings.
func (l Lambda) apply(t Targets) error {
	for _, f := range l.Functions {
		spec := lambda.FunctionSpec{
			Name: f.Name, Endpoint: f.Endpoint, Runtime: f.Runtime, Handler: f.Handler, ImageURI: f.Image,
			Role: f.Role, Description: f.Description, Environment: f.Environment,
			Timeout: f.TimeoutSeconds, MemorySize: f.MemorySize, Tags: f.Tags,
		}
		if f.ZipFile != "" {
			data, err := os.ReadFile(l.path(f.ZipFile)) //nolint:gosec // the operator names the file
			if err != nil {
				return fmt.Errorf("lambda function %q: %w", f.Name, err)
			}
			spec.Zip = data
		}
		if err := t.Lambda.EnsureFunction(spec); err != nil {
			return fmt.Errorf("lambda function %q: %w", f.Name, err)
		}
		for _, src := range f.EventSources {
			s := lambda.SourceSpec{
				BatchSize: src.BatchSize, WindowSeconds: src.BatchingWindowSeconds, StartingPosition: src.StartingPosition,
				Enabled: src.Enabled, ReportBatchItemFailures: src.ReportBatchItemFailures,
				MaximumRetryAttempts: src.MaximumRetryAttempts, BisectOnFunctionError: src.BisectBatchOnFunctionError,
			}
			switch {
			case src.Queue != "":
				s.ARN = t.Identity.ARN("sqs", src.Queue)
			case src.Stream != "":
				s.ARN = t.Identity.ARN("kinesis", "stream/"+src.Stream)
			default:
				s.ARN = t.DynamoDB.LatestStreamARN(src.Table)
				if s.ARN == "" {
					return fmt.Errorf("lambda function %q: the table %q has no enabled stream", f.Name, src.Table)
				}
			}
			if err := t.Lambda.EnsureEventSource(f.Name, s); err != nil {
				return fmt.Errorf("lambda function %q: the event source %s: %w", f.Name, s.ARN, err)
			}
		}
	}
	return nil
}
