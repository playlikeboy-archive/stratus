package s3

import (
	"bytes"
	"encoding/xml"
	"errors"
	"io"
	"net/http"
	"strings"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

// bucketConfig is the configuration a bucket keeps besides its objects:
// CORS, which is enforced, object lock, whose retention and legal holds are
// enforced on deleting a version, and the rest, which is stored and returned
// as sent and changes nothing in how the bucket behaves (policy, ACL,
// website, logging, replication, ...). It is saved with the bucket.
type bucketConfig struct {
	CORS   []CORSRule `json:"cors,omitempty"`
	Policy string     `json:"policy,omitempty"`
	ACL    *aclPolicy `json:"acl,omitempty"`
	// Raw holds the XML documents stored as sent, by subresource name.
	Raw map[string]string `json:"raw,omitempty"`
	// IDConfigs holds the configurations that carry an id (analytics,
	// metrics, inventory, intelligent-tiering) as XML, by subresource and id.
	IDConfigs  map[string]map[string]string `json:"idConfigs,omitempty"`
	ObjectLock *objectLockConfig            `json:"objectLock,omitempty"`
	// TransitionMinSize is the x-amz-transition-default-minimum-object-size
	// of the lifecycle configuration; empty is the default.
	TransitionMinSize string `json:"transitionMinSize,omitempty"`
}

func (c *bucketConfig) setRaw(name, doc string) {
	if doc == "" {
		delete(c.Raw, name)
		return
	}
	if c.Raw == nil {
		c.Raw = map[string]string{}
	}
	c.Raw[name] = doc
}

func (c *bucketConfig) setIDConfig(kind, id, doc string) {
	if doc == "" {
		delete(c.IDConfigs[kind], id)
		return
	}
	if c.IDConfigs == nil {
		c.IDConfigs = map[string]map[string]string{}
	}
	if c.IDConfigs[kind] == nil {
		c.IDConfigs[kind] = map[string]string{}
	}
	c.IDConfigs[kind][id] = doc
}

// notFoundError builds the 404 a Get of an unset configuration answers.
func notFoundError(code, message string) func() *awsapi.Error {
	return func() *awsapi.Error { return s3Error(http.StatusNotFound, code, message) }
}

var (
	errNoSuchBucketPolicy   = notFoundError("NoSuchBucketPolicy", "The bucket policy does not exist")
	errNoSuchCORS           = notFoundError("NoSuchCORSConfiguration", "The CORS configuration does not exist")
	errNoSuchPublicAccess   = notFoundError("NoSuchPublicAccessBlockConfiguration", "The public access block configuration was not found")
	errNoSuchOwnership      = notFoundError("OwnershipControlsNotFoundError", "The bucket ownership controls were not found")
	errNoSuchWebsite        = notFoundError("NoSuchWebsiteConfiguration", "The specified bucket does not have a website configuration")
	errNoSuchObjectLockConf = notFoundError("ObjectLockConfigurationNotFoundError", "Object Lock configuration does not exist for this bucket")
	errNoSuchReplication    = notFoundError("ReplicationConfigurationNotFoundError", "The replication configuration was not found")
	errNoSuchConfiguration  = notFoundError("NoSuchConfiguration", "The specified configuration does not exist.")
	errNoSuchEncryption     = notFoundError("ServerSideEncryptionConfigurationNotFoundError", "The server side encryption configuration was not found")
)

func errInvalidBucketState(message string) *awsapi.Error {
	return s3Error(http.StatusConflict, "InvalidBucketState", message)
}

// rawDocument reads an XML request body, checks that it is well formed and
// that its root element is root, and returns it as the document to store:
// without the XML declaration, and with the S3 namespace on the root.
func rawDocument(r *http.Request, root string) (string, error) {
	p, err := readPayload(r, maxXMLBody)
	if err != nil {
		return "", err
	}
	return rawDocumentOf(p.data, root)
}

func rawDocumentOf(data []byte, root string) (string, error) {
	dec := xml.NewDecoder(bytes.NewReader(data))
	seenRoot := false
	for {
		tok, err := dec.Token()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return "", errMalformedXML()
		}
		if start, ok := tok.(xml.StartElement); ok && !seenRoot {
			if start.Name.Local != root {
				return "", errMalformedXML()
			}
			seenRoot = true
		}
	}
	if !seenRoot {
		return "", errMalformedXML()
	}
	doc := strings.TrimSpace(string(data))
	if strings.HasPrefix(doc, "<?xml") {
		if end := strings.Index(doc, "?>"); end >= 0 {
			doc = strings.TrimSpace(doc[end+2:])
		}
	}
	return withNamespace(doc, root), nil
}

// withNamespace adds the S3 namespace to the root element of doc when it has none.
func withNamespace(doc, root string) string {
	tagEnd := strings.IndexByte(doc, '>')
	if tagEnd < 0 || !strings.HasPrefix(doc, "<"+root) || strings.Contains(doc[:tagEnd], "xmlns=") {
		return doc
	}
	insert := len("<" + root)
	return doc[:insert] + ` xmlns="` + s3Namespace + `"` + doc[insert:]
}

// writeRawXML answers with a stored document.
func writeRawXML(w http.ResponseWriter, doc string) {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(xml.Header))
	_, _ = w.Write([]byte(doc))
}

// emptyDocument is a document with no content: <Root xmlns="..."/>.
func emptyDocument(root string) string {
	return "<" + root + ` xmlns="` + s3Namespace + `"></` + root + ">"
}
