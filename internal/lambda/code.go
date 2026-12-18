package lambda

import (
	"archive/zip"
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/stratus-emulator/stratus/internal/s3"
)

// codeInput is the Code of CreateFunction and the code of UpdateFunctionCode.
type codeInput struct {
	ZipFile         []byte
	S3Bucket        string
	S3Key           string
	S3ObjectVersion string
	ImageUri        string //nolint:revive // the wire name
}

// loadCode turns a code input into stored code: a zip is checked and kept in
// a file named by its digest; an image is only remembered.
func (s *Service) loadCode(in codeInput, packageType string) (code, error) {
	fromS3 := in.S3Bucket != "" || in.S3Key != ""
	sources := 0
	for _, set := range []bool{len(in.ZipFile) > 0, fromS3, in.ImageUri != ""} {
		if set {
			sources++
		}
	}
	if sources != 1 {
		return code{}, errInvalidParameter("Please provide a source for function code: exactly one of ZipFile, S3Bucket and S3Key, or ImageUri.")
	}
	if in.ImageUri != "" {
		if packageType != "Image" {
			return code{}, errInvalidParameter("Please don't provide ImageUri when updating a function with packageType Zip.")
		}
		return code{ImageURI: in.ImageUri, Sha256: digestBase64([]byte(in.ImageUri))}, nil
	}
	if packageType == "Image" {
		return code{}, errInvalidParameter("Please provide ImageUri when updating a function with packageType Image.")
	}
	data := in.ZipFile
	if fromS3 {
		if in.S3Bucket == "" || in.S3Key == "" {
			return code{}, errInvalidParameter("Please provide both S3Bucket and S3Key.")
		}
		var err error
		if data, err = s.readS3(in.S3Bucket, in.S3Key); err != nil {
			return code{}, err
		}
	}
	return s.storeZip(data)
}

// readS3 reads code from a bucket of this emulator.
func (s *Service) readS3(bucket, key string) ([]byte, error) {
	if s.cfg.S3 == nil {
		return nil, errInvalidParameter("stratus has no S3 to read the code from")
	}
	var buf bytes.Buffer
	err := s.cfg.S3.WriteObject(&limitedWriter{w: &buf, left: maxZipped * 5}, bucket, key, func(s3.ObjectView) {})
	if err != nil {
		return nil, errInvalidParameter(fmt.Sprintf("Error occurred while GetObject. S3 Error Code: NoSuchKey. S3 Error Message: the object %s of bucket %s could not be read: %v", key, bucket, err))
	}
	return buf.Bytes(), nil
}

// storeZip checks a zip and keeps it in the code directory.
func (s *Service) storeZip(data []byte) (code, error) {
	if len(data) > maxZipped {
		return code{}, errRequestTooLarge("Request must be smaller than 52428800 bytes for the UpdateFunctionCode/CreateFunction operation")
	}
	if len(data) > 0 {
		if _, err := zip.NewReader(bytes.NewReader(data), int64(len(data))); err != nil {
			return code{}, errInvalidParameter("Could not unzip uploaded file. Please check your file, then try to upload again.")
		}
	}
	sum := sha256.Sum256(data)
	file := hex.EncodeToString(sum[:])
	path := s.codePath(file)
	if _, err := os.Stat(path); err != nil {
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			return code{}, err
		}
		tmp := path + ".tmp"
		if err := os.WriteFile(tmp, data, 0o600); err != nil {
			return code{}, err
		}
		if err := os.Rename(tmp, path); err != nil {
			return code{}, err
		}
	}
	return code{Sha256: base64.StdEncoding.EncodeToString(sum[:]), Size: int64(len(data)), File: file}, nil
}

func digestBase64(data []byte) string {
	sum := sha256.Sum256(data)
	return base64.StdEncoding.EncodeToString(sum[:])
}

func (s *Service) codePath(file string) string {
	return filepath.Join(s.dir, "code", file+".zip")
}

// removeUnusedCode deletes the code files no function version refers to.
func (s *Service) removeUnusedCode() {
	s.mu.Lock()
	used := map[string]bool{}
	for _, f := range s.functions {
		used[f.latest.Code.File] = true
		for _, v := range f.versions {
			used[v.Code.File] = true
		}
	}
	s.mu.Unlock()
	entries, err := os.ReadDir(filepath.Join(s.dir, "code"))
	if err != nil {
		return
	}
	for _, e := range entries {
		name := strings.TrimSuffix(e.Name(), ".zip")
		if !used[name] {
			_ = os.Remove(filepath.Join(s.dir, "code", e.Name()))
		}
	}
}

// unpack extracts the zip of file into run/<file>, once, and returns the
// directory. Entries that would land outside it, through an absolute path,
// "..", or a link, are refused.
func (s *Service) unpack(file string) (string, error) {
	dest := filepath.Join(s.dir, "run", file)
	if _, err := os.Stat(filepath.Join(dest, ".unpacked")); err == nil {
		return dest, nil
	}
	_ = os.RemoveAll(dest)
	if err := os.MkdirAll(dest, 0o700); err != nil {
		return "", err
	}
	r, err := zip.OpenReader(s.codePath(file))
	if err != nil {
		return "", fmt.Errorf("opening the function's code: %w", err)
	}
	defer func() { _ = r.Close() }()
	var total uint64
	for _, f := range r.File {
		total += f.UncompressedSize64
		if total > maxUnzipped {
			return "", errors.New("the function's code is larger than 262144000 bytes unzipped")
		}
		if err := extract(f, dest); err != nil {
			return "", err
		}
	}
	if err := os.WriteFile(filepath.Join(dest, ".unpacked"), nil, 0o600); err != nil {
		return "", err
	}
	return dest, nil
}

// extract writes one entry of a zip under dest.
func extract(f *zip.File, dest string) error {
	name := filepath.FromSlash(strings.ReplaceAll(f.Name, `\`, "/"))
	if filepath.IsAbs(name) || filepath.VolumeName(name) != "" {
		return fmt.Errorf("the zip entry %q has an absolute path", f.Name)
	}
	clean := filepath.Clean(name)
	if clean == ".." || strings.HasPrefix(clean, ".."+string(filepath.Separator)) {
		return fmt.Errorf("the zip entry %q points outside the function's directory", f.Name)
	}
	target := filepath.Join(dest, clean)
	mode := f.Mode()
	switch {
	case mode.IsDir():
		return os.MkdirAll(target, 0o700)
	case mode&os.ModeSymlink != 0:
		return fmt.Errorf("the zip entry %q is a symbolic link, which stratus does not unpack", f.Name)
	case !mode.IsRegular() && mode.Type() != 0:
		return fmt.Errorf("the zip entry %q is not a regular file", f.Name)
	}
	if err := os.MkdirAll(filepath.Dir(target), 0o700); err != nil {
		return err
	}
	perm := os.FileMode(0o600)
	if mode&0o111 != 0 {
		perm = 0o700
	}
	rc, err := f.Open()
	if err != nil {
		return err
	}
	defer func() { _ = rc.Close() }()
	out, err := os.OpenFile(target, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, perm) //nolint:gosec // the path is checked above
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, io.LimitReader(rc, maxUnzipped)); err != nil { //nolint:gosec // bounded
		_ = out.Close()
		return err
	}
	return out.Close()
}

// limitedWriter fails once more than left bytes are written.
type limitedWriter struct {
	w    io.Writer
	left int64
}

func (l *limitedWriter) Write(p []byte) (int, error) {
	if int64(len(p)) > l.left {
		return 0, errors.New("the object is too large to be function code")
	}
	l.left -= int64(len(p))
	return l.w.Write(p)
}
