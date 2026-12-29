package storage

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/base64"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
)

func (s *S3) List(ctx context.Context, prefix string) ([]Object, error) {
	var objects []Object
	err := s.Walk(ctx, prefix, func(obj Object) error { objects = append(objects, obj); return nil })
	if err != nil {
		return nil, err
	}
	return objects, nil
}

func isolatedAWS(t *testing.T) {
	t.Helper()
	for _, name := range []string{
		"AWS_ACCESS_KEY_ID", "AWS_ACCESS_KEY", "AWS_SECRET_ACCESS_KEY", "AWS_SECRET_KEY", "AWS_SESSION_TOKEN",
		"S3_ACCESS_KEY_ID", "S3_SECRET_ACCESS_KEY", "S3_SESSION_TOKEN", "AWS_PROFILE", "AWS_DEFAULT_PROFILE",
		"AWS_ROLE_ARN", "AWS_WEB_IDENTITY_TOKEN_FILE", "AWS_CONTAINER_CREDENTIALS_FULL_URI", "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
		"AWS_ENDPOINT_URL", "AWS_ENDPOINT_URL_S3", "AWS_REQUEST_CHECKSUM_CALCULATION", "AWS_RESPONSE_CHECKSUM_VALIDATION",
	} {
		t.Setenv(name, "")
	}
	t.Setenv("AWS_CONFIG_FILE", filepath.Join(t.TempDir(), "no-config"))
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", filepath.Join(t.TempDir(), "no-credentials"))
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	t.Setenv("AWS_MAX_ATTEMPTS", "1")
}

func testS3(t *testing.T, handler http.HandlerFunc) *S3 {
	t.Helper()
	isolatedAWS(t)
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	s, err := New(context.Background(), Config{
		Bucket: "test-bucket", Region: "us-west-1", Endpoint: server.URL,
		AccessKeyID: "test-key", SecretAccessKey: "test-secret", SessionToken: "test-token",
	})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func writeXML(w http.ResponseWriter, body string) {
	w.Header().Set("Content-Type", "application/xml")
	fmt.Fprint(w, body)
}

func writeS3Error(w http.ResponseWriter, status int, code string) {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(status)
	fmt.Fprintf(w, "<Error><Code>%s</Code><Message>test failure</Message></Error>", code)
}

func downloadTarget(t *testing.T) *os.File {
	t.Helper()
	f, err := os.CreateTemp(t.TempDir(), "download-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.Close() })
	return f
}

func uploadSource(t *testing.T, payload []byte) *os.File {
	t.Helper()
	path := filepath.Join(t.TempDir(), "backup.dump")
	if err := os.WriteFile(path, payload, 0600); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.Close() })
	return f
}

// A sparse file triggers multipart upload without allocating a large payload.
func multipartUploadSource(t *testing.T) *os.File {
	t.Helper()
	f, err := os.CreateTemp(t.TempDir(), "upload-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.Close() })
	if err := f.Truncate(20 * 1024 * 1024); err != nil {
		t.Fatal(err)
	}
	return f
}

func TestS3SignedRequestsAndFileRoundTrip(t *testing.T) {
	ctx := context.Background()
	key := "/backup//odd%2Fdatabase_2026-09-12T11:20:30.dump"
	versionID := "prior+version/with=punctuation"
	payload := []byte("MongoDB backup bundle\x00\x01\xff")
	var uploaded atomic.Value
	var deleted atomic.Bool
	s := testS3(t, func(w http.ResponseWriter, r *http.Request) {
		if !strings.Contains(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 Credential=test-key/") ||
			!strings.Contains(r.Header.Get("Authorization"), "/us-west-1/s3/aws4_request") {
			t.Errorf("request lacks expected SigV4 credentials: %s", r.Header.Get("Authorization"))
		}
		if r.Header.Get("X-Amz-Security-Token") != "test-token" {
			t.Error("session token was not preserved")
		}
		if r.URL.Query().Has("versioning") {
			if r.URL.Path != "/test-bucket" {
				t.Errorf("bucket path: %q", r.URL.Path)
			}
			writeXML(w, `<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>`)
			return
		}
		if r.URL.Path != "/test-bucket/"+key {
			t.Errorf("object key changed: %q", r.URL.Path)
		}
		switch r.Method {
		case http.MethodPut:
			body, err := io.ReadAll(r.Body)
			if err != nil {
				t.Error(err)
			}
			uploaded.Store(body)
			w.Header().Set("ETag", `"test-etag"`)
		case http.MethodGet:
			if r.URL.Query().Get("versionId") != versionID {
				t.Errorf("version ID changed: %q", r.URL.RawQuery)
			}
			w.Header().Set("x-amz-version-id", versionID)
			w.Header().Set("ETag", `"test-etag"`)
			w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
			w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-%d/%d", len(payload)-1, len(payload)))
			w.WriteHeader(http.StatusPartialContent)
			w.Write(payload)
		case http.MethodDelete:
			if r.URL.Query().Has("versionId") {
				t.Error("retention must not delete a historical version")
			}
			deleted.Store(true)
			w.WriteHeader(http.StatusNoContent)
		default:
			t.Errorf("unexpected request: %s %s", r.Method, r.URL)
			w.WriteHeader(http.StatusBadRequest)
		}
	})
	enabled, err := s.VersioningEnabled(ctx)
	if err != nil || !enabled {
		t.Fatalf("versioning = %v, %v", enabled, err)
	}
	if err := s.Upload(ctx, key, uploadSource(t, payload), false); err != nil {
		t.Fatal(err)
	}
	if uploaded.Load() == nil || !bytes.Equal(uploaded.Load().([]byte), payload) {
		t.Fatalf("uploaded body differs: %q", uploaded.Load())
	}
	destination := downloadTarget(t)
	if err := s.Download(ctx, key, versionID, destination); err != nil {
		t.Fatal(err)
	}
	downloaded, err := io.ReadAll(destination)
	if err != nil || !bytes.Equal(downloaded, payload) {
		t.Fatalf("download = %q, %v", downloaded, err)
	}
	info, err := destination.Stat()
	if err != nil || info.Mode().Perm() != 0600 {
		t.Fatalf("download permissions = %v, %v", info, err)
	}
	if err := s.Delete(ctx, key); err != nil || !deleted.Load() {
		t.Fatalf("delete = %v, deleted = %v", err, deleted.Load())
	}
}

func TestS3ListAllPages(t *testing.T) {
	var calls atomic.Int32
	s := testS3(t, func(w http.ResponseWriter, r *http.Request) {
		call := calls.Add(1)
		q := r.URL.Query()
		if q.Get("prefix") != "/backup//odd database_" || q.Get("list-type") != "2" {
			t.Errorf("list query = %s", r.URL.RawQuery)
		}
		var body strings.Builder
		body.WriteString("<ListBucketResult>")
		if call == 1 {
			if q.Get("continuation-token") != "" {
				t.Error("unexpected first-page token")
			}
			body.WriteString("<KeyCount>1000</KeyCount><IsTruncated>true</IsTruncated><NextContinuationToken>next+page/=</NextContinuationToken>")
			for i := 0; i < 1000; i++ {
				fmt.Fprintf(&body, "<Contents><Key>backup-%04d</Key><LastModified>2026-09-12T11:20:30.123Z</LastModified></Contents>", i)
			}
		} else {
			if call != 2 || q.Get("continuation-token") != "next+page/=" {
				t.Errorf("continuation query = %s, calls = %d", r.URL.RawQuery, call)
			}
			body.WriteString("<IsTruncated>false</IsTruncated><Contents><Key>backup-1000</Key><LastModified>2026-09-12T11:20:31Z</LastModified></Contents>")
		}
		body.WriteString("</ListBucketResult>")
		writeXML(w, body.String())
	})
	objects, err := s.List(context.Background(), "/backup//odd database_")
	if err != nil {
		t.Fatal(err)
	}
	if len(objects) != 1001 || objects[1000].Key != "backup-1000" || calls.Load() != 2 {
		t.Fatalf("list count = %d, calls = %d", len(objects), calls.Load())
	}
	want, _ := time.Parse(time.RFC3339Nano, "2026-09-12T11:20:30.123Z")
	if !objects[0].LastModified.Equal(want) {
		t.Errorf("modification time = %v", objects[0].LastModified)
	}
}

func TestS3RejectsWrongKeyCountBeforeVisitingPage(t *testing.T) {
	for _, count := range []int{-1, 0, 2} {
		t.Run(strconv.Itoa(count), func(t *testing.T) {
			s := testS3(t, func(w http.ResponseWriter, r *http.Request) {
				writeXML(w, fmt.Sprintf("<ListBucketResult><KeyCount>%d</KeyCount><Contents><Key>backup/old.zip</Key><LastModified>2026-09-12T11:20:30Z</LastModified></Contents></ListBucketResult>", count))
			})
			visited := false
			err := s.Walk(t.Context(), "backup/", func(Object) error {
				visited = true
				return nil
			})
			if err == nil || !strings.Contains(err.Error(), "KeyCount") || visited {
				t.Fatalf("invalid page: visited=%v err=%v", visited, err)
			}
		})
	}
}

func TestS3RejectsIncompleteListings(t *testing.T) {
	for _, test := range []struct{ name, response string }{
		{"missing date", "<Contents><Key>old.dump</Key></Contents>"},
		{"missing key", "<Contents><LastModified>2026-09-12T11:20:30Z</LastModified></Contents>"},
		{"missing token", "<IsTruncated>true</IsTruncated>"},
		{"token on final page", "<IsTruncated>false</IsTruncated><NextContinuationToken>next</NextContinuationToken>"},
		{"token without truncation flag", "<NextContinuationToken>next</NextContinuationToken>"},
		{"repeated token", "<IsTruncated>true</IsTruncated><NextContinuationToken>again</NextContinuationToken>"},
		{"unknown encoding", "<EncodingType>unknown</EncodingType>"},
	} {
		t.Run(test.name, func(t *testing.T) {
			var calls atomic.Int32
			s := testS3(t, func(w http.ResponseWriter, r *http.Request) {
				if calls.Add(1) > 2 {
					writeS3Error(w, http.StatusBadRequest, "BadRequest")
					return
				}
				writeXML(w, "<ListBucketResult>"+test.response+"</ListBucketResult>")
			})
			objects, err := s.List(context.Background(), "backup/")
			if err == nil || objects != nil || calls.Load() > 2 {
				t.Fatalf("unsafe listing: objects = %v, err = %v, calls = %d", objects, err, calls.Load())
			}
		})
	}
}

func TestS3ListEncodedKeys(t *testing.T) {
	keys := []string{"backup/日本語+%2F\x01.zip", "backup/literal%+ space.zip"}
	const token = "opaque%2F+token/="
	var calls atomic.Int32
	s := testS3(t, func(w http.ResponseWriter, r *http.Request) {
		page := int(calls.Add(1)) - 1
		q := r.URL.Query()
		if q.Get("encoding-type") != "url" || q.Get("prefix") != "backup/" {
			t.Errorf("list query = %s", r.URL.RawQuery)
		}
		if page > 1 {
			t.Error("unexpected extra page")
			writeS3Error(w, http.StatusBadRequest, "BadRequest")
			return
		}
		var body strings.Builder
		body.WriteString("<ListBucketResult><EncodingType>url</EncodingType>")
		if page == 0 {
			fmt.Fprintf(&body, "<IsTruncated>true</IsTruncated><NextContinuationToken>%s</NextContinuationToken>", token)
		} else if q.Get("continuation-token") != token {
			t.Errorf("opaque continuation token changed: %q", q.Get("continuation-token"))
		}
		fmt.Fprintf(&body, "<Contents><Key>%s</Key><LastModified>2026-09-12T11:20:30Z</LastModified></Contents></ListBucketResult>", url.PathEscape(keys[page]))
		writeXML(w, body.String())
	})
	objects, err := s.List(t.Context(), "backup/")
	if err != nil || len(objects) != len(keys) {
		t.Fatalf("listing = %v, %v", objects, err)
	}
	for i, object := range objects {
		if object.Key != keys[i] {
			t.Errorf("key %d = %q, want %q", i, object.Key, keys[i])
		}
	}
}

func TestS3ListRawKeysAreNotDecoded(t *testing.T) {
	s := testS3(t, func(w http.ResponseWriter, r *http.Request) {
		writeXML(w, "<ListBucketResult><Contents><Key>literal%2F+%</Key><LastModified>2026-09-12T11:20:30Z</LastModified></Contents></ListBucketResult>")
	})
	objects, err := s.List(t.Context(), "")
	if err != nil || len(objects) != 1 || objects[0].Key != "literal%2F+%" {
		t.Fatalf("unencoded listing changed: %v, %v", objects, err)
	}
}

func TestS3ListMalformedEncodingDiscardsEarlierPages(t *testing.T) {
	for _, key := range []string{"bad%", "bad%0", "bad%GG"} {
		t.Run(key, func(t *testing.T) {
			var calls atomic.Int32
			s := testS3(t, func(w http.ResponseWriter, r *http.Request) {
				if calls.Add(1) == 1 {
					writeXML(w, "<ListBucketResult><EncodingType>url</EncodingType><IsTruncated>true</IsTruncated><NextContinuationToken>next</NextContinuationToken><Contents><Key>valid.zip</Key><LastModified>2026-09-12T11:20:30Z</LastModified></Contents></ListBucketResult>")
					return
				}
				writeXML(w, "<ListBucketResult><EncodingType>url</EncodingType><Contents><Key>"+key+"</Key><LastModified>2026-09-12T11:20:30Z</LastModified></Contents></ListBucketResult>")
			})
			objects, err := s.List(t.Context(), "")
			if err == nil || objects != nil || calls.Load() != 2 {
				t.Fatalf("partial or malformed listing accepted: %v, %v; calls=%d", objects, err, calls.Load())
			}
		})
	}
}

func TestS3MultipartUpload(t *testing.T) {
	const partSize = 5 * 1024 * 1024
	payload := bytes.Repeat([]byte("dump-part-"), (2*partSize)/10+100)
	var mu sync.Mutex
	parts := make(map[int][]byte)
	var completed atomic.Bool
	s := testS3(t, func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		switch {
		case r.Method == http.MethodPost && q.Has("uploads"):
			writeXML(w, "<InitiateMultipartUploadResult><UploadId>upload-id</UploadId></InitiateMultipartUploadResult>")
		case r.Method == http.MethodPut && q.Get("uploadId") == "upload-id":
			n, _ := strconv.Atoi(q.Get("partNumber"))
			body, err := io.ReadAll(r.Body)
			if err != nil {
				t.Error(err)
			}
			mu.Lock()
			parts[n] = body
			mu.Unlock()
			w.Header().Set("ETag", fmt.Sprintf(`"part-%d"`, n))
		case r.Method == http.MethodPost && q.Get("uploadId") == "upload-id":
			var body struct {
				Parts []struct {
					Number int    `xml:"PartNumber"`
					ETag   string `xml:"ETag"`
				} `xml:"Part"`
			}
			if err := xml.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Error(err)
			}
			if len(body.Parts) != 3 {
				t.Errorf("completion parts = %d", len(body.Parts))
			}
			for i, part := range body.Parts {
				if part.Number != i+1 || part.ETag != fmt.Sprintf(`"part-%d"`, i+1) {
					t.Errorf("completion part = %+v", part)
				}
			}
			completed.Store(true)
			writeXML(w, `<CompleteMultipartUploadResult><ETag>"completed"</ETag></CompleteMultipartUploadResult>`)
		default:
			t.Errorf("unexpected multipart request: %s %s", r.Method, r.URL)
			writeS3Error(w, http.StatusBadRequest, "BadRequest")
		}
	})
	s.uploadPartSize = partSize
	if err := s.Upload(context.Background(), "large.dump", uploadSource(t, payload), false); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(parts) != 3 || !completed.Load() {
		t.Fatalf("parts = %d, completed = %v", len(parts), completed.Load())
	}
	joined := append(append(parts[1], parts[2]...), parts[3]...)
	if !bytes.Equal(joined, payload) {
		t.Error("multipart upload changed the dump contents")
	}
}

func TestS3CanceledMultipartUploadIsAborted(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var aborted atomic.Bool
	s := testS3(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Query().Has("uploads"):
			writeXML(w, "<InitiateMultipartUploadResult><UploadId>canceled-upload</UploadId></InitiateMultipartUploadResult>")
		case r.Method == http.MethodPut:
			cancel()
			writeS3Error(w, http.StatusForbidden, "AccessDenied")
		case r.Method == http.MethodDelete && r.URL.Query().Get("uploadId") == "canceled-upload":
			aborted.Store(true)
			w.WriteHeader(http.StatusNoContent)
		default:
			t.Errorf("unexpected request: %s %s", r.Method, r.URL)
			writeS3Error(w, http.StatusBadRequest, "BadRequest")
		}
	})
	if err := s.Upload(ctx, "large.dump", multipartUploadSource(t), false); err == nil {
		t.Fatal("canceled upload succeeded")
	}
	if !aborted.Load() {
		t.Error("multipart upload was not aborted after cancellation")
	}
}

func TestS3MissingDownloadFails(t *testing.T) {
	s := testS3(t, func(w http.ResponseWriter, r *http.Request) {
		writeS3Error(w, http.StatusNotFound, "NoSuchKey")
	})
	if err := s.Download(t.Context(), "missing.dump", "", downloadTarget(t)); err == nil {
		t.Fatal("missing object download succeeded")
	}

}

func TestS3RejectsUnverifiedEmptyVersion(t *testing.T) {
	s := testS3(t, func(w http.ResponseWriter, r *http.Request) {
		writeS3Error(w, http.StatusRequestedRangeNotSatisfiable, "InvalidRange")
	})
	if err := s.Download(t.Context(), "latest.zip", "requested", downloadTarget(t)); err == nil {
		t.Fatal("empty download accepted without a verified version")
	}
}

func TestS3MultipartDownloadPinsObject(t *testing.T) {
	payload := bytes.Repeat([]byte("restored-part-"), 1400000)
	const version = "old+version/=id"
	for _, tc := range []struct {
		name, versionID string
		badPart         int32
		responseID      string
	}{
		{"latest", "", 0, ""},
		{"versioned", version, 0, ""},
		{"missing version", version, 1, ""},
		{"wrong version", version, 1, "different"},
		{"wrong later version", version, 2, "different"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var requests atomic.Int32
			s := testS3(t, func(w http.ResponseWriter, r *http.Request) {
				part := requests.Add(1)
				var start, end int
				if _, err := fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-%d", &start, &end); err != nil || start >= len(payload) {
					t.Errorf("invalid download range: %q", r.Header.Get("Range"))
					writeS3Error(w, http.StatusBadRequest, "BadRequest")
					return
				}
				if tc.versionID != "" {
					if r.URL.Query().Get("versionId") != tc.versionID {
						t.Error("historical version was not requested on every part")
					}
					id := tc.versionID
					if part == tc.badPart {
						id = tc.responseID
					}
					if id != "" {
						w.Header().Set("x-amz-version-id", id)
					}
				} else if start > 0 && r.Header.Get("If-Match") != `"same-object"` {
					t.Error("latest object was not pinned to its original ETag")
				}
				end = min(end, len(payload)-1)
				w.Header().Set("ETag", `"same-object"`)
				w.Header().Set("Content-Length", strconv.Itoa(end-start+1))
				w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(payload)))
				w.WriteHeader(http.StatusPartialContent)
				w.Write(payload[start : end+1])
			})
			path := downloadTarget(t)
			err := s.Download(t.Context(), "latest.dump", tc.versionID, path)
			if tc.badPart != 0 {
				if err == nil || !strings.Contains(err.Error(), "version") {
					t.Fatalf("expected version error on request %d, got %v", tc.badPart, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			body, err := io.ReadAll(path)
			if err != nil || !bytes.Equal(body, payload) || requests.Load() != 3 {
				t.Fatalf("multipart download: err = %v, requests = %d, bytes = %d", err, requests.Load(), len(body))
			}
		})
	}
}

func TestS3CredentialOverridesAndDefaultChain(t *testing.T) {
	for _, test := range []struct {
		name       string
		config     Config
		env        map[string]string
		profile    bool
		wantKey    string
		wantSecret string
		wantToken  string
	}{
		{"AWS environment", Config{}, map[string]string{"AWS_ACCESS_KEY_ID": "aws-key", "AWS_SECRET_ACCESS_KEY": "aws-secret", "AWS_SESSION_TOKEN": "aws-token"}, false, "aws-key", "aws-secret", "aws-token"},
		{"S3 pair", Config{}, map[string]string{"S3_ACCESS_KEY_ID": "s3-key", "S3_SECRET_ACCESS_KEY": "s3-secret", "AWS_SESSION_TOKEN": "unrelated"}, false, "s3-key", "s3-secret", ""},
		{"explicit pair", Config{AccessKeyID: "key", SecretAccessKey: "secret"}, map[string]string{"S3_SESSION_TOKEN": "other", "AWS_SESSION_TOKEN": "unrelated"}, false, "key", "secret", ""},
		{"incomplete S3 pair", Config{}, map[string]string{"S3_ACCESS_KEY_ID": "s3-key", "AWS_SECRET_ACCESS_KEY": "other"}, false, "", "", ""},
		{"isolated S3 token", Config{}, map[string]string{"AWS_ACCESS_KEY_ID": "aws-key", "AWS_SECRET_ACCESS_KEY": "aws-secret", "S3_SESSION_TOKEN": "s3-token"}, false, "", "", ""},
		{"shared profile", Config{}, nil, true, "profile-key", "profile-secret", "profile-token"},
	} {
		t.Run(test.name, func(t *testing.T) {
			isolatedAWS(t)
			for key, value := range test.env {
				t.Setenv(key, value)
			}
			if test.profile {
				path := filepath.Join(t.TempDir(), "credentials")
				if err := os.WriteFile(path, []byte("[backup]\naws_access_key_id = profile-key\naws_secret_access_key = profile-secret\naws_session_token = profile-token\n"), 0600); err != nil {
					t.Fatal(err)
				}
				t.Setenv("AWS_SHARED_CREDENTIALS_FILE", path)
				t.Setenv("AWS_PROFILE", "backup")
			}
			cfg := test.config
			cfg.Bucket = "test-bucket"
			s, err := New(context.Background(), cfg)
			if test.wantKey == "" {
				if err == nil {
					t.Fatal("accepted incomplete S3 credentials")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			credentials, err := s.client.Options().Credentials.Retrieve(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if credentials.AccessKeyID != test.wantKey || credentials.SecretAccessKey != test.wantSecret || credentials.SessionToken != test.wantToken {
				t.Error("credentials did not follow the expected override precedence")
			}
		})
	}
}

func TestS3VersioningWithoutStatus(t *testing.T) {
	s := testS3(t, func(w http.ResponseWriter, r *http.Request) {
		writeXML(w, "<VersioningConfiguration/>")
	})
	if enabled, err := s.VersioningEnabled(t.Context()); err != nil || enabled {
		t.Fatalf("empty versioning status = %v, %v", enabled, err)
	}
}

func TestS3DisabledVersioningAndCancellation(t *testing.T) {
	s := testS3(t, func(w http.ResponseWriter, r *http.Request) {
		writeXML(w, `<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>`)
	})
	enabled, err := s.VersioningEnabled(context.Background())
	if err != nil || enabled {
		t.Fatalf("suspended versioning = %v, %v", enabled, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for name, operation := range map[string]func() error{
		"versioning": func() error { _, err := s.VersioningEnabled(ctx); return err },
		"upload":     func() error { return s.Upload(ctx, "key", io.NopCloser(strings.NewReader("unused")), false) },
		"download":   func() error { return s.Download(ctx, "key", "", nil) },
		"list":       func() error { _, err := s.List(ctx, ""); return err },
		"delete":     func() error { return s.Delete(ctx, "key") },
	} {
		if err := operation(); !errors.Is(err, context.Canceled) {
			t.Errorf("%s cancellation = %v", name, err)
		}
	}
}

func TestS3ConfigurationValidation(t *testing.T) {
	isolatedAWS(t)
	for _, cfg := range []Config{
		{},
		{Bucket: "test", Endpoint: "localhost:9000"},
		{Bucket: "test", Endpoint: "https://user:password@example.com"},
		{Bucket: "test", Endpoint: "https://example.com?token=secret"},
		{Bucket: "test", AccessKeyID: "incomplete"},
	} {
		if _, err := New(context.Background(), cfg); err == nil {
			t.Errorf("invalid configuration accepted: bucket=%q endpoint=%q", cfg.Bucket, cfg.Endpoint)
		}
	}
}

func TestS3RespectsConfiguredChecksums(t *testing.T) {
	isolatedAWS(t)
	t.Setenv("AWS_REQUEST_CHECKSUM_CALCULATION", "WHEN_REQUIRED")
	s, err := New(context.Background(), Config{Bucket: "test"})
	if err != nil {
		t.Fatal(err)
	}
	if s.client.Options().RequestChecksumCalculation != aws.RequestChecksumCalculationWhenRequired {
		t.Error("SDK checksum configuration was not preserved")
	}
}

func TestDeleteBatchPreservesKeysAndReportsItemErrors(t *testing.T) {
	const special = "control\x01/key"
	const normal = "a<&\rkey"
	for _, fail := range []bool{false, true} {
		var single, batch atomic.Int32
		store := testS3(t, func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodDelete && r.URL.Path == "/test-bucket/"+special:
				single.Add(1)
				w.WriteHeader(http.StatusNoContent)
			case r.Method == http.MethodPost && r.URL.Query().Has("delete"):
				batch.Add(1)
				var payload struct {
					Objects []struct {
						Key       string
						VersionID *string `xml:"VersionId"`
					} `xml:"Object"`
				}
				body, err := io.ReadAll(r.Body)
				digest := md5.Sum(body)
				if err != nil || r.Header.Get("Content-MD5") != base64.StdEncoding.EncodeToString(digest[:]) {
					t.Error("invalid Content-MD5 for serialized delete body")
				}
				if err := xml.Unmarshal(body, &payload); err != nil || len(payload.Objects) != 1 || payload.Objects[0].Key != normal || payload.Objects[0].VersionID != nil {
					t.Errorf("delete payload=%+v err=%v", payload, err)
				}
				if fail {
					writeXML(w, `<DeleteResult><Error><Key>failed-key</Key><Code>AccessDenied</Code></Error></DeleteResult>`)
				} else {
					writeXML(w, `<DeleteResult/>`)
				}
			default:
				t.Errorf("unexpected delete %s %s", r.Method, r.URL)
				w.WriteHeader(http.StatusBadRequest)
			}
		})
		err := store.DeleteBatch(t.Context(), []string{special, normal})
		if (err != nil) != fail || (fail && (!strings.Contains(err.Error(), "failed-key") || !strings.Contains(err.Error(), "AccessDenied"))) || single.Load() != 1 || batch.Load() != 1 {
			t.Fatalf("delete failure=%v calls=%d/%d err=%v", fail, single.Load(), batch.Load(), err)
		}
	}
}
