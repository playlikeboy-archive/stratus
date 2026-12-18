package s3

import (
	"encoding/xml"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

// maxAttributeParts is how many parts GetObjectAttributes lists at most.
const maxAttributeParts = 1000

type objectAttributesResult struct {
	XMLName      xml.Name        `xml:"GetObjectAttributesResponse"`
	ETag         string          `xml:"ETag,omitempty"`
	Checksum     *checksumFields `xml:"Checksum"`
	ObjectParts  *objectPartsXML `xml:"ObjectParts"`
	StorageClass string          `xml:"StorageClass,omitempty"`
	ObjectSize   *int64          `xml:"ObjectSize"`
}

type objectPartsXML struct {
	TotalPartsCount      int           `xml:"PartsCount"`
	PartNumberMarker     int           `xml:"PartNumberMarker"`
	NextPartNumberMarker int           `xml:"NextPartNumberMarker"`
	MaxParts             int           `xml:"MaxParts"`
	IsTruncated          bool          `xml:"IsTruncated"`
	Parts                []attrPartXML `xml:"Part"`
}

type attrPartXML struct {
	PartNumber int   `xml:"PartNumber"`
	Size       int64 `xml:"Size"`
}

// getObjectAttributes answers GET ?attributes with the attributes named in
// x-amz-object-attributes. Parts carry their size only: the checksums of the
// individual parts are not kept once an upload is completed.
func (s *Service) getObjectAttributes(w http.ResponseWriter, r *http.Request, bucketName, key string, q url.Values) error {
	wanted := map[string]bool{}
	for _, header := range r.Header.Values("x-amz-object-attributes") {
		for _, name := range strings.Split(header, ",") {
			switch name = strings.TrimSpace(name); name {
			case "ETag", "Checksum", "ObjectParts", "StorageClass", "ObjectSize":
				wanted[name] = true
			case "":
			default:
				return errInvalidArgument("Invalid attribute name specified.")
			}
		}
	}
	if len(wanted) == 0 {
		return errInvalidArgument("The x-amz-object-attributes header specifying the attributes to be retrieved is either missing or empty")
	}
	maxParts := maxAttributeParts
	if v := r.Header.Get("x-amz-max-parts"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			return errInvalidArgument("Invalid Argument: x-amz-max-parts")
		}
		maxParts = min(n, maxAttributeParts)
	}
	marker := 0
	if v := r.Header.Get("x-amz-part-number-marker"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			return errInvalidArgument("Invalid Argument: x-amz-part-number-marker")
		}
		marker = n
	}

	o, err := s.lookup(bucketName, key, q.Get("versionId"))
	if err != nil {
		return err
	}
	h := w.Header()
	if o.deleteMarker {
		h.Set("x-amz-delete-marker", "true")
		setVersionHeader(h, o)
		if q.Get("versionId") != "" {
			return errMethodNotAllowed()
		}
		return errNoSuchKey()
	}
	if readConditionsOf(r.Header).evaluate(o) == http.StatusPreconditionFailed {
		return errPreconditionFailed()
	}
	out := objectAttributesResult{}
	if wanted["ETag"] {
		out.ETag = strings.Trim(o.etag, `"`)
	}
	if wanted["Checksum"] && o.checksum.algorithm != "" {
		f := checksumXML(o.checksum.algorithm, o.checksum.value, o.checksum.typ)
		out.Checksum = &f
	}
	if wanted["StorageClass"] {
		out.StorageClass = "STANDARD"
	}
	if wanted["ObjectSize"] {
		size := o.size()
		out.ObjectSize = &size
	}
	if wanted["ObjectParts"] && o.partSizes != nil {
		parts := &objectPartsXML{TotalPartsCount: len(o.partSizes), PartNumberMarker: marker, MaxParts: maxParts}
		for i, size := range o.partSizes {
			n := i + 1
			if n <= marker {
				continue
			}
			if len(parts.Parts) == maxParts {
				parts.IsTruncated = true
				break
			}
			parts.Parts = append(parts.Parts, attrPartXML{PartNumber: n, Size: size})
			parts.NextPartNumberMarker = n
		}
		out.ObjectParts = parts
	}
	h.Set("Last-Modified", o.lastModified.UTC().Format(http.TimeFormat))
	setVersionHeader(h, o)
	writeXML(w, out)
	return nil
}

// restoreObject accepts RestoreObject: every object is always available
// here, so nothing is restored and the request is only checked.
func (s *Service) restoreObject(w http.ResponseWriter, r *http.Request, bucketName, key string, q url.Values) error {
	p, err := readPayload(r, maxXMLBody)
	if err != nil {
		return err
	}
	if len(strings.TrimSpace(string(p.data))) > 0 {
		var doc struct {
			XMLName xml.Name `xml:"RestoreRequest"`
		}
		if err := xml.Unmarshal(p.data, &doc); err != nil {
			return errMalformedXML()
		}
	}
	o, err := s.lookup(bucketName, key, q.Get("versionId"))
	if err != nil {
		return err
	}
	if o.deleteMarker {
		return errNoSuchKey()
	}
	w.WriteHeader(http.StatusAccepted)
	return nil
}

// routeObjectConfig serves the object subresources of this file and of the
// ACL, retention and legal hold; it reports whether the request was one.
func (s *Service) routeObjectConfig(w http.ResponseWriter, r *http.Request, bucketName, key string, q url.Values) (bool, error) {
	switch {
	case q.Has("attributes") && r.Method == http.MethodGet:
		return true, s.getObjectAttributes(w, r, bucketName, key, q)
	case q.Has("restore") && r.Method == http.MethodPost:
		return true, s.restoreObject(w, r, bucketName, key, q)
	case q.Has("acl"):
		switch r.Method {
		case http.MethodGet:
			return true, s.getObjectAcl(w, bucketName, key, q)
		case http.MethodPut:
			return true, s.putObjectAcl(w, r, bucketName, key, q)
		}
	case q.Has("retention"):
		switch r.Method {
		case http.MethodGet:
			return true, s.getObjectRetention(w, bucketName, key, q)
		case http.MethodPut:
			return true, s.putObjectRetention(w, r, bucketName, key, q)
		}
	case q.Has("legal-hold"):
		switch r.Method {
		case http.MethodGet:
			return true, s.getObjectLegalHold(w, bucketName, key, q)
		case http.MethodPut:
			return true, s.putObjectLegalHold(w, r, bucketName, key, q)
		}
	default:
		return false, nil
	}
	return true, errMethodNotAllowed()
}
