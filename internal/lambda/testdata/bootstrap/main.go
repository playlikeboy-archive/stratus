// Command bootstrap is a custom runtime for the tests of stratus's native
// Lambda functions. It speaks the Lambda Runtime API with the standard
// library only, and acts on the "action" of each event.
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"
)

func main() {
	api := "http://" + os.Getenv("AWS_LAMBDA_RUNTIME_API") + "/2018-06-01/runtime"
	if os.Getenv("FAIL_INIT") != "" {
		post(api+"/init/error", `{"errorType":"InitBroken","errorMessage":"the init failed on purpose"}`)
		os.Exit(1)
	}
	count := 0
	for {
		resp, err := http.Get(api + "/invocation/next")
		if err != nil {
			fmt.Fprintln(os.Stderr, "next:", err)
			os.Exit(1)
		}
		id := resp.Header.Get("Lambda-Runtime-Aws-Request-Id")
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		count++
		var in map[string]any
		_ = json.Unmarshal(body, &in)
		fmt.Printf("handling %s with %s\n", id, strings.TrimSpace(string(body)))
		switch in["action"] {
		case "fail":
			post(api+"/invocation/"+id+"/error", `{"errorType":"BadThing","errorMessage":"it broke on purpose"}`)
			continue
		case "sleep":
			seconds, _ := in["seconds"].(float64)
			time.Sleep(time.Duration(seconds * float64(time.Second)))
		case "crash":
			fmt.Println("crashing")
			os.Exit(3)
		}
		out, _ := json.Marshal(map[string]any{
			"input":         in,
			"count":         count,
			"greeting":      os.Getenv("GREETING"),
			"handler":       os.Getenv("_HANDLER"),
			"function":      os.Getenv("AWS_LAMBDA_FUNCTION_NAME"),
			"version":       os.Getenv("AWS_LAMBDA_FUNCTION_VERSION"),
			"arn":           resp.Header.Get("Lambda-Runtime-Invoked-Function-Arn"),
			"deadline":      resp.Header.Get("Lambda-Runtime-Deadline-Ms"),
			"clientContext": resp.Header.Get("Lambda-Runtime-Client-Context"),
		})
		post(api+"/invocation/"+id+"/response", string(out))
	}
}

func post(url, body string) {
	resp, err := http.Post(url, "application/json", bytes.NewBufferString(body))
	if err != nil {
		fmt.Fprintln(os.Stderr, "post:", err)
		os.Exit(1)
	}
	_ = resp.Body.Close()
}
