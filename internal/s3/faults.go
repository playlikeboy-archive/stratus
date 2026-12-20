package s3

import (
	"net/http"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

// SetFaultInjector lets tests make S3 fail: every operation asks f
// first, after IAM has authorized it. It must be called before the service
// serves requests.
func (s *Service) SetFaultInjector(f awsapi.FaultInjector) { s.faults = f }

// faultErrors are the errors S3 answers injected faults with, from its
// list of error codes.
var faultErrors = awsapi.FaultErrors{
	awsapi.FaultThrottling:    *s3Error(http.StatusServiceUnavailable, "SlowDown", "Reduce your request rate."),
	awsapi.FaultInternalError: *s3Error(http.StatusInternalServerError, "InternalError", "We encountered an internal error. Please try again."),
	awsapi.FaultUnavailable:   *s3Error(http.StatusServiceUnavailable, "ServiceUnavailable", "Service is unable to handle request."),
}

// fault is the error an injected fault answers the request with; nil runs
// the operation. A request that is no operation of this emulator is not
// asked about.
func (s *Service) fault(r *http.Request, bucketName, key string) error {
	op := operationOf(r, bucketName, key, r.URL.Query())
	if op == "" {
		return nil
	}
	e := awsapi.InjectFault(s.faults, r, "s3", op, faultErrors, func() []string {
		switch {
		case bucketName == "":
			return nil
		case key == "":
			return []string{"arn:aws:s3:::" + bucketName}
		}
		return []string{"arn:aws:s3:::" + bucketName + "/" + key}
	})
	if e == nil {
		return nil
	}
	return e
}
