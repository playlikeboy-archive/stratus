package server

import (
	"net/http"
	"net/url"
)

// lambdaPath is the Lambda REST API's path for functions.
const lambdaPath = "/2015-03-31/functions"

// functionNames lists the emulator's Lambda functions.
func (s *Server) functionNames() []string {
	var names []string
	marker := ""
	for {
		var out struct {
			Functions  []struct{ FunctionName string }
			NextMarker string
		}
		target := lambdaPath + "?MaxItems=1000"
		if marker != "" {
			target += "&Marker=" + url.QueryEscape(marker)
		}
		if err := s.callRESTOut("lambda", http.MethodGet, target, nil, &out); err != nil {
			return names
		}
		for _, f := range out.Functions {
			names = append(names, f.FunctionName)
		}
		if out.NextMarker == "" {
			return names
		}
		marker = out.NextMarker
	}
}
