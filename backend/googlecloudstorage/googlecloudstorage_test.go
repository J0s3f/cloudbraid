// Test GoogleCloudStorage filesystem interface

package googlecloudstorage_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rclone/rclone/backend/googlecloudstorage"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config/configmap"
	"github.com/rclone/rclone/fs/object"
	"github.com/rclone/rclone/fstest"
	"github.com/rclone/rclone/fstest/fstests"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/storage/v1"
)

// TestIntegration runs integration tests against the remote
func TestIntegration(t *testing.T) {
	fstests.Run(t, &fstests.Opt{
		RemoteName: "TestGoogleCloudStorage:",
		NilObject:  (*googlecloudstorage.Object)(nil),
	})
}

func TestIntegration2(t *testing.T) {
	if *fstest.RemoteName != "" {
		t.Skip("Skipping as -remote set")
	}
	name := "TestGoogleCloudStorage"
	fstests.Run(t, &fstests.Opt{
		RemoteName: name + ":",
		NilObject:  (*googlecloudstorage.Object)(nil),
		ExtraConfig: []fstests.ExtraConfigItem{
			{Name: name, Key: "directory_markers", Value: "true"},
		},
	})
}

// testRequest is a request seen by newTestServer
type testRequest struct {
	path      string
	userAgent string
}

// newTestServer starts a server which acts as both the GCS endpoint and
// the token endpoint, and points application default credentials at it.
//
// The returned function returns the requests seen so far and forgets them.
func newTestServer(t *testing.T) (endpoint string, requests func() []testRequest) {
	var (
		mu   sync.Mutex
		seen []testRequest
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seen = append(seen, testRequest{path: r.URL.Path, userAgent: r.Header.Get("User-Agent")})
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/token":
			_, _ = io.WriteString(w, `{"access_token":"token","token_type":"Bearer","expires_in":3600}`)
		case strings.HasSuffix(r.URL.Path, "/o"):
			_, _ = io.WriteString(w, `{}`)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)

	credentials := filepath.Join(t.TempDir(), "credentials.json")
	err := os.WriteFile(credentials, []byte(`{"type":"authorized_user","client_id":"id","client_secret":"secret","refresh_token":"refresh","token_uri":"`+srv.URL+`/token"}`), 0600)
	require.NoError(t, err)
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", credentials)

	return srv.URL, func() []testRequest {
		mu.Lock()
		defer mu.Unlock()
		got := seen
		seen = nil
		return got
	}
}

// TestNewFsHTTPClient checks that the auth modes which build their
// own client use rclone's transport.
func TestNewFsHTTPClient(t *testing.T) {
	const userAgent = "rclone-gcs-test"
	endpoint, requests := newTestServer(t)
	ctx, ci := fs.AddConfig(context.Background())
	ci.UserAgent = userAgent

	for _, test := range []struct {
		name      string
		config    configmap.Simple
		wantToken bool
	}{
		{"access_token", configmap.Simple{"access_token": "token"}, false},
		{"env_auth", configmap.Simple{"env_auth": "true"}, true},
		{"default credentials", configmap.Simple{}, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			requests()
			test.config["endpoint"] = endpoint
			// The object lookup makes NewFs send a request
			_, err := googlecloudstorage.NewFs(ctx, "TestGoogleCloudStorage", "bucket/dir", test.config)
			require.NoError(t, err)
			got := requests()
			require.NotEmpty(t, got)
			gotToken := false
			for _, req := range got {
				assert.Equal(t, userAgent, req.userAgent, req.path)
				gotToken = gotToken || req.path == "/token"
			}
			assert.Equal(t, test.wantToken, gotToken)
		})
	}
}

// TestNewFsDefaultCredentialsContext checks that the fallback to
// application default credentials can fetch a token after the
// context passed to NewFs is cancelled.
func TestNewFsDefaultCredentialsContext(t *testing.T) {
	endpoint, requests := newTestServer(t)
	ctx, cancel := context.WithCancel(context.Background())
	f, err := googlecloudstorage.NewFs(ctx, "TestGoogleCloudStorage", "bucket", configmap.Simple{"endpoint": endpoint})
	require.NoError(t, err)
	cancel()
	_, err = f.List(context.Background(), "")
	require.NoError(t, err)
	assert.Contains(t, requests(), testRequest{path: "/token", userAgent: fs.GetConfig(ctx).UserAgent})
}

func TestObjectACL(t *testing.T) {
	for _, test := range []struct {
		name, objectACL, wantACL string
		bucketPolicyOnly         bool
	}{
		{name: "default", wantACL: "private"},
		{name: "explicit", objectACL: "publicRead", wantACL: "publicRead"},
		{name: "ignore", objectACL: "ignore"},
		{name: "bucketPolicyOnly", objectACL: "publicRead", bucketPolicyOnly: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			const objectJSON = `{"name":"file","size":"4","updated":"2026-01-01T00:00:00Z"}`
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				query := r.URL.Query()
				switch {
				case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/o"):
					http.Error(w, `{"error":{"code":404,"message":"Not found"}}`, http.StatusNotFound)
				case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/b"):
					var bucket storage.Bucket
					assert.NoError(t, json.NewDecoder(r.Body).Decode(&bucket))
					if test.bucketPolicyOnly {
						assert.NotNil(t, bucket.IamConfiguration)
						assert.False(t, query.Has("predefinedAcl"))
					} else {
						assert.Nil(t, bucket.IamConfiguration)
						assert.Equal(t, "private", query.Get("predefinedAcl"))
					}
					_, _ = fmt.Fprint(w, `{"name":"bucket"}`)
				case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/o"):
					assert.Equal(t, test.wantACL != "", query.Has("predefinedAcl"))
					assert.Equal(t, test.wantACL, query.Get("predefinedAcl"))
					_, _ = fmt.Fprint(w, objectJSON)
				case r.Method == http.MethodPost && strings.Contains(r.URL.Path, "/rewriteTo/"):
					assert.Equal(t, test.wantACL != "", query.Has("destinationPredefinedAcl"))
					assert.Equal(t, test.wantACL, query.Get("destinationPredefinedAcl"))
					_, _ = fmt.Fprintf(w, `{"done":true,"resource":%s}`, objectJSON)
				case r.Method == http.MethodPost && strings.Contains(r.URL.Path, "/copyTo/"):
					assert.Equal(t, test.wantACL != "", query.Has("destinationPredefinedAcl"))
					assert.Equal(t, test.wantACL, query.Get("destinationPredefinedAcl"))
					_, _ = fmt.Fprint(w, objectJSON)
				case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/o/file"):
					_, _ = fmt.Fprint(w, objectJSON)
				default:
					t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
					http.Error(w, "unexpected request", http.StatusBadRequest)
				}
			}))
			defer server.Close()

			ctx := context.Background()
			f, err := googlecloudstorage.NewFs(ctx, "test", "bucket", configmap.Simple{
				"anonymous":          "true",
				"endpoint":           server.URL + "/",
				"project_number":     "project",
				"object_acl":         test.objectACL,
				"bucket_policy_only": strconv.FormatBool(test.bucketPolicyOnly),
			})
			require.NoError(t, err)
			now := time.Now()
			src := object.NewStaticObjectInfo("file", now, 4, true, nil, f)
			obj, err := f.Put(ctx, strings.NewReader("test"), src)
			require.NoError(t, err)
			_, err = f.Features().Copy(ctx, obj, "copy")
			require.NoError(t, err)
			require.NoError(t, obj.SetModTime(ctx, now))
		})
	}
}

// TestNewFsTrailingSlash checks that NewFs only looks for an object at
// the root when the root doesn't end in "/".
func TestNewFsTrailingSlash(t *testing.T) {
	var requests []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests = append(requests, r.URL.Path)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"error":{"code":404,"message":"Not Found"}}`))
	}))
	defer srv.Close()

	ctx := context.Background()
	m := configmap.Simple{
		"anonymous": "true",
		"endpoint":  srv.URL + "/storage/v1/",
	}
	for _, test := range []struct {
		root     string
		requests int
	}{
		{root: "bucket/dir", requests: 1},
		{root: "bucket/dir/", requests: 0},
	} {
		t.Run(test.root, func(t *testing.T) {
			requests = nil
			f, err := googlecloudstorage.NewFs(ctx, "test", test.root, m)
			require.NoError(t, err)
			assert.Equal(t, "bucket/dir", f.Root())
			assert.Len(t, requests, test.requests)
		})
	}
}
