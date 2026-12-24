// Copyright 2017 Francisco Souza. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package fakestorage

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"reflect"
	"testing"
	"time"

	"cloud.google.com/go/storage"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/iterator"
)

func TestServerClientUpdateBucketAttrs(t *testing.T) {
	runServersTest(t, runServersOptions{enableFSBackend: true}, func(t *testing.T, server *Server) {
		const bucketName = "best-bucket-ever"
		server.CreateBucketWithOpts(CreateBucketOpts{Name: bucketName, DefaultEventBasedHold: false})
		client := server.Client()
		attrs, err := client.Bucket(bucketName).Update(context.TODO(), storage.BucketAttrsToUpdate{DefaultEventBasedHold: true})
		if err != nil {
			t.Fatal(err)
		}
		if attrs.Name != bucketName {
			t.Errorf("expected bucket name %q in update response, got %q", bucketName, attrs.Name)
		}
		if !attrs.DefaultEventBasedHold {
			t.Errorf("expected default event based hold to be true, instead got: %v", attrs.DefaultEventBasedHold)
		}
	})
	runServersTest(t, runServersOptions{}, func(t *testing.T, server *Server) {
		const bucketName = "best-bucket-ever"
		server.CreateBucketWithOpts(CreateBucketOpts{Name: bucketName, VersioningEnabled: false})
		client := server.Client()
		attrs, err := client.Bucket(bucketName).Update(context.TODO(), storage.BucketAttrsToUpdate{VersioningEnabled: true})
		if err != nil {
			t.Fatal(err)
		}
		if attrs.Name != bucketName {
			t.Errorf("expected bucket name %q in update response, got %q", bucketName, attrs.Name)
		}
		if !attrs.VersioningEnabled {
			t.Errorf("expected VersioningEnabled hold to be true, instead got: %v", attrs.VersioningEnabled)
		}
	})
}

// A bucket update only carries the fields being changed, so the fields it
// leaves out must keep their stored value.
func TestServerClientUpdateBucketAttrsKeepsOtherFields(t *testing.T) {
	runServersTest(t, runServersOptions{}, func(t *testing.T, server *Server) {
		const bucketName = "versioned-bucket"
		server.CreateBucketWithOpts(CreateBucketOpts{Name: bucketName, VersioningEnabled: true})
		attrs, err := server.Client().Bucket(bucketName).Update(context.Background(), storage.BucketAttrsToUpdate{DefaultEventBasedHold: true})
		if err != nil {
			t.Fatal(err)
		}
		if !attrs.VersioningEnabled {
			t.Error("versioning was turned off by an update that did not set it")
		}
		if !attrs.DefaultEventBasedHold {
			t.Error("expected default event based hold to be true")
		}
	})
	runServersTest(t, runServersOptions{enableFSBackend: true}, func(t *testing.T, server *Server) {
		const bucketName = "hold-bucket"
		server.CreateBucketWithOpts(CreateBucketOpts{Name: bucketName, DefaultEventBasedHold: true})
		var update storage.BucketAttrsToUpdate
		update.SetLabel("env", "test")
		attrs, err := server.Client().Bucket(bucketName).Update(context.Background(), update)
		if err != nil {
			t.Fatal(err)
		}
		if !attrs.DefaultEventBasedHold {
			t.Error("default event based hold was cleared by an update that did not set it")
		}
	})
}

func TestServerClientBucketLabels(t *testing.T) {
	runServersTest(t, runServersOptions{enableFSBackend: true}, func(t *testing.T, server *Server) {
		const bucketName = "labeled-bucket"
		ctx := context.Background()
		bucket := server.Client().Bucket(bucketName)
		err := bucket.Create(ctx, "project", &storage.BucketAttrs{Labels: map[string]string{"env": "dev", "team": "storage"}})
		if err != nil {
			t.Fatal(err)
		}
		attrs, err := bucket.Attrs(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if want := map[string]string{"env": "dev", "team": "storage"}; !reflect.DeepEqual(attrs.Labels, want) {
			t.Errorf("labels after create: got %v, want %v", attrs.Labels, want)
		}

		var update storage.BucketAttrsToUpdate
		update.SetLabel("env", "prod")
		update.SetLabel("owner", "me")
		update.DeleteLabel("team")
		attrs, err = bucket.Update(ctx, update)
		if err != nil {
			t.Fatal(err)
		}
		want := map[string]string{"env": "prod", "owner": "me"}
		if !reflect.DeepEqual(attrs.Labels, want) {
			t.Errorf("labels in update response: got %v, want %v", attrs.Labels, want)
		}
		attrs, err = bucket.Attrs(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(attrs.Labels, want) {
			t.Errorf("labels after update: got %v, want %v", attrs.Labels, want)
		}
	})
}

func TestServerClientBucketACL(t *testing.T) {
	runServersTest(t, runServersOptions{enableFSBackend: true}, func(t *testing.T, server *Server) {
		const bucketName = "acl-bucket"
		server.CreateBucketWithOpts(CreateBucketOpts{Name: bucketName})
		ctx := context.Background()
		aclHandle := server.Client().Bucket(bucketName).ACL()

		rules, err := aclHandle.List(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(rules) != 0 {
			t.Errorf("expected no bucket ACL rules initially, got %d: %+v", len(rules), rules)
		}

		// Grant public read, as s3proxy does for a public-read bucket ACL.
		if err := aclHandle.Set(ctx, storage.AllUsers, storage.RoleReader); err != nil {
			t.Fatal(err)
		}
		rules, err = aclHandle.List(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if !hasACLRule(rules, storage.AllUsers, storage.RoleReader) {
			t.Errorf("expected allUsers READER after Set, got %+v", rules)
		}

		// Revoke it again.
		if err := aclHandle.Delete(ctx, storage.AllUsers); err != nil {
			t.Fatal(err)
		}
		rules, err = aclHandle.List(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range rules {
			if r.Entity == storage.AllUsers {
				t.Errorf("expected allUsers removed after Delete, got %+v", rules)
			}
		}
	})
}

// TestServerClientBucketACLSurvivesBucketUpdate ensures that updating
// unrelated bucket attributes does not discard the bucket's ACL. Bucket
// updates only carry the attributes being changed, so backends must merge
// them into the existing attributes rather than replace them wholesale.
func TestServerClientBucketACLSurvivesBucketUpdate(t *testing.T) {
	runServersTest(t, runServersOptions{enableFSBackend: true}, func(t *testing.T, server *Server) {
		const bucketName = "acl-update-bucket"
		server.CreateBucketWithOpts(CreateBucketOpts{Name: bucketName})
		ctx := context.Background()
		bucket := server.Client().Bucket(bucketName)

		if err := bucket.ACL().Set(ctx, storage.AllUsers, storage.RoleReader); err != nil {
			t.Fatal(err)
		}

		// An update that says nothing about the ACL must not affect it.
		if _, err := bucket.Update(ctx, storage.BucketAttrsToUpdate{DefaultEventBasedHold: true}); err != nil {
			t.Fatal(err)
		}

		rules, err := bucket.ACL().List(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if !hasACLRule(rules, storage.AllUsers, storage.RoleReader) {
			t.Errorf("expected allUsers READER to survive bucket update, got %+v", rules)
		}
	})
}

func hasACLRule(rules []storage.ACLRule, entity storage.ACLEntity, role storage.ACLRole) bool {
	for _, r := range rules {
		if r.Entity == entity && r.Role == role {
			return true
		}
	}
	return false
}

func TestServerClientUpdateBucketNotFound(t *testing.T) {
	runServersTest(t, runServersOptions{}, func(t *testing.T, server *Server) {
		client := server.Client()
		_, err := client.Bucket("non-existent-bucket").Update(context.Background(), storage.BucketAttrsToUpdate{VersioningEnabled: true})
		if err == nil {
			t.Error("expected error, got nil")
		}
		var apiErr *googleapi.Error
		if !errors.As(err, &apiErr) {
			t.Fatalf("expected googleapi.Error, got %T", err)
		}
		if apiErr.Code != 404 {
			t.Errorf("expected status 404, got %d", apiErr.Code)
		}
	})
}

func TestServerClientStoreAndRetrieveBucketAttrs(t *testing.T) {
	for _, defaultEventBasedHold := range []bool{true, false} {
		defaultEventBasedHold := defaultEventBasedHold

		runServersTest(t, runServersOptions{enableFSBackend: true}, func(t *testing.T, server *Server) {
			const bucketName = "best-bucket-ever"
			server.CreateBucketWithOpts(CreateBucketOpts{Name: bucketName, DefaultEventBasedHold: defaultEventBasedHold})
			client := server.Client()
			attrs, err := client.Bucket(bucketName).Attrs(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if attrs.DefaultEventBasedHold != defaultEventBasedHold {
				t.Errorf("expected default event based hold to be: %v", defaultEventBasedHold)
			}
		})
	}
}

func TestServerClientBucketAlreadyExists(t *testing.T) {
	objs := []Object{
		{ObjectAttrs: ObjectAttrs{BucketName: "some-bucket", Name: "img/hi-res/party-01.jpg"}},
	}
	runServersTest(t, runServersOptions{objs: objs}, func(t *testing.T, server *Server) {
		client := server.Client()
		err := client.Bucket("some-bucket").Create(context.Background(), "whatever", nil)
		if err == nil {
			t.Errorf("expected a 409 error")
		}
		apiErr := new(googleapi.Error)
		if !errors.As(err, &apiErr) {
			t.Errorf("expected a google API error, got %T", err)
		}
		if apiErr.Code != 409 {
			t.Errorf("expected a google API error with code 409, got %v", apiErr.Code)
		}
	})
}

func TestServerClientBucketAttrs(t *testing.T) {
	objs := []Object{
		{ObjectAttrs: ObjectAttrs{BucketName: "some-bucket", Name: "img/hi-res/party-01.jpg"}},
		{ObjectAttrs: ObjectAttrs{BucketName: "some-bucket", Name: "img/hi-res/party-02.jpg"}},
		{ObjectAttrs: ObjectAttrs{BucketName: "some-bucket", Name: "img/hi-res/party-03.jpg"}},
		{ObjectAttrs: ObjectAttrs{BucketName: "other_bucket", Name: "static/css/website.css"}},
		{ObjectAttrs: ObjectAttrs{BucketName: "dot.bucket", Name: "static/js/app.js"}},
	}
	startTime := time.Now()
	runServersTest(t, runServersOptions{objs: objs}, func(t *testing.T, server *Server) {
		client := server.Client()
		attrs, err := client.Bucket("some-bucket").Attrs(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		expectedName := "some-bucket"
		if attrs.Name != expectedName {
			t.Errorf("wrong bucket name returned\nwant %q\ngot  %q", expectedName, attrs.Name)
		}
		if attrs.VersioningEnabled != false {
			t.Errorf("wrong bucket props for %q\nexpecting no versioning by default, got it enabled", expectedName)
		}
		if attrs.Created.Before(startTime.Truncate(time.Second)) || time.Now().Before(attrs.Created) {
			t.Errorf("expecting bucket creation date between test start time %v and now %v, got %v", startTime, time.Now(), attrs.Created)
		}
		// TODO: Test `attrs.Updated` as soon as it is available in the [`storage.BucketAttrs`][1] type
		//       (not available as of cloud.google.com/go/storage v1.31.0)
		//       [1]: https://pkg.go.dev/cloud.google.com/go/storage#BucketAttrs
		if attrs.StorageClass != "STANDARD" {
			t.Errorf("wrong bucket storage class returned\nwant %q\ngot  %q", "STANDARD", attrs.StorageClass)
		}
		if attrs.ProjectNumber != 0 {
			t.Errorf("wrong bucket project number returned\nwant %#v\ngot  %#v", "0", attrs.ProjectNumber)
		}
		if attrs.MetaGeneration != 1 {
			t.Errorf("wrong bucket metageneration returned\nwant %#v\ngot  %#v", "1", attrs.MetaGeneration)
		}
		if attrs.Etag != "RVRhZw==" {
			t.Errorf("wrong bucket etag returned\nwant %q\ngot  %q", "RVRhZw==", attrs.Etag)
		}
		if attrs.LocationType != "region" {
			t.Errorf("wrong bucket location type returned\nwant %q\ngot  %q", "region", attrs.LocationType)
		}
	})
}

func TestServerClientBucketAttrsAfterCreateBucket(t *testing.T) {
	for _, versioningEnabled := range []bool{true, false} {
		versioningEnabled := versioningEnabled
		runServersTest(t, runServersOptions{}, func(t *testing.T, server *Server) {
			const bucketName = "best-bucket-ever"
			server.CreateBucketWithOpts(CreateBucketOpts{Name: bucketName, VersioningEnabled: versioningEnabled})
			client := server.Client()
			attrs, err := client.Bucket(bucketName).Attrs(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if attrs.Name != bucketName {
				t.Errorf("wrong bucket name returned\nwant %q\ngot  %q", bucketName, attrs.Name)
			}
			if attrs.VersioningEnabled != versioningEnabled {
				t.Errorf("wrong bucket props for %q:\nwant versioningEnabled: %t\ngot versioningEnabled: %t", bucketName, versioningEnabled, attrs.VersioningEnabled)
			}
		})
	}
}

func TestServerClientDeleteBucket(t *testing.T) {
	t.Run("it deletes empty buckets", func(t *testing.T) {
		const bucketName = "bucket-to-delete"
		runServersTest(t, runServersOptions{enableFSBackend: true}, func(t *testing.T, server *Server) {
			server.CreateBucketWithOpts(CreateBucketOpts{Name: bucketName})
			client := server.Client()
			err := client.Bucket(bucketName).Delete(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			attrs, err := client.Bucket(bucketName).Attrs(context.Background())
			if err == nil {
				t.Error("unexpected <nil> error")
			}
			if attrs != nil {
				t.Errorf("unexpected non-nil attrs: %#v", attrs)
			}
		})
	})

	t.Run("it returns an error for non-empty buckets", func(t *testing.T) {
		const bucketName = "non-empty-bucket"
		objs := []Object{{ObjectAttrs: ObjectAttrs{BucketName: bucketName, Name: "static/js/app.js"}}}
		runServersTest(t, runServersOptions{objs: objs, enableFSBackend: true}, func(t *testing.T, server *Server) {
			client := server.Client()
			err := client.Bucket(bucketName).Delete(context.Background())
			if err == nil {
				t.Fatal(err)
			}
		})
	})

	t.Run("it returns an error for unknown buckets", func(t *testing.T) {
		const bucketName = "non-existent-bucket"
		runServersTest(t, runServersOptions{enableFSBackend: true}, func(t *testing.T, server *Server) {
			client := server.Client()
			err := client.Bucket(bucketName).Delete(context.Background())
			if err == nil {
				t.Fatal(err)
			}
		})
	})
}

func TestServerClientBucketAttrsAfterCreateBucketByPost(t *testing.T) {
	t.Parallel()
	for _, versioningEnabled := range []bool{true, false} {
		versioningEnabled := versioningEnabled
		runServersTest(t, runServersOptions{}, func(t *testing.T, server *Server) {
			const bucketName = "post-bucket"
			client := server.Client()
			bucket := client.Bucket(bucketName)

			bucketAttrs := storage.BucketAttrs{
				VersioningEnabled: versioningEnabled,
			}
			if err := bucket.Create(context.Background(), "whatever", &bucketAttrs); err != nil {
				t.Fatal(err)
			}
			attrs, err := client.Bucket(bucketName).Attrs(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if attrs.Name != bucketName {
				t.Errorf("wrong bucket name returned\nwant %q\ngot  %q", bucketName, attrs.Name)
			}

			if attrs.VersioningEnabled != bucketAttrs.VersioningEnabled {
				t.Errorf("wrong bucket props for %q:\nwant versioningEnabled: %t\ngot versioningEnabled: %t", bucketName, bucketAttrs.VersioningEnabled, attrs.VersioningEnabled)
			}
		})
	}
}

func TestServerClientBucketAttrsAfterCreateBucketWithACL(t *testing.T) {
	t.Parallel()
	tests := []struct {
		testCase     string
		bucketName   string
		attrs        storage.BucketAttrs
		expectedACL  []storage.ACLRule
		expectFailed bool
	}{
		{
			testCase:    "predefined publicRead",
			bucketName:  "predefined-public-read",
			attrs:       storage.BucketAttrs{PredefinedACL: "publicRead"},
			expectedACL: []storage.ACLRule{{Entity: "allUsers", Role: "READER"}},
		},
		{
			testCase:    "predefined authenticatedRead",
			bucketName:  "predefined-authenticated-read",
			attrs:       storage.BucketAttrs{PredefinedACL: "authenticatedRead"},
			expectedACL: []storage.ACLRule{{Entity: "allAuthenticatedUsers", Role: "READER"}},
		},
		{
			testCase:    "predefined private",
			bucketName:  "predefined-private",
			attrs:       storage.BucketAttrs{PredefinedACL: "private"},
			expectedACL: nil,
		},
		{
			testCase:    "explicit acl",
			bucketName:  "explicit-acl",
			attrs:       storage.BucketAttrs{ACL: []storage.ACLRule{{Entity: "allUsers", Role: "READER"}}},
			expectedACL: []storage.ACLRule{{Entity: "allUsers", Role: "READER"}},
		},
		{
			testCase:    "no acl",
			bucketName:  "no-acl",
			attrs:       storage.BucketAttrs{},
			expectedACL: nil,
		},
		{
			testCase:     "predefined and explicit acl are exclusive",
			bucketName:   "both-acls",
			attrs:        storage.BucketAttrs{PredefinedACL: "publicRead", ACL: []storage.ACLRule{{Entity: "allUsers", Role: "READER"}}},
			expectFailed: true,
		},
		{
			testCase:     "unknown predefined acl",
			bucketName:   "unknown-predefined-acl",
			attrs:        storage.BucketAttrs{PredefinedACL: "someUnknownValue"},
			expectFailed: true,
		},
	}

	for _, test := range tests {
		test := test
		t.Run(test.testCase, func(t *testing.T) {
			runServersTest(t, runServersOptions{}, func(t *testing.T, server *Server) {
				client := server.Client()
				bucket := client.Bucket(test.bucketName)
				err := bucket.Create(context.Background(), "whatever", &test.attrs)
				if test.expectFailed {
					if err == nil {
						t.Fatal("unexpected <nil> error")
					}
					return
				}
				if err != nil {
					t.Fatal(err)
				}

				acls, err := bucket.ACL().List(context.Background())
				if err != nil {
					t.Fatal(err)
				}
				if len(acls) != len(test.expectedACL) {
					t.Fatalf("wrong number of ACL rules\nwant %d\ngot  %d", len(test.expectedACL), len(acls))
				}
				for i, expected := range test.expectedACL {
					if acls[i].Entity != expected.Entity || acls[i].Role != expected.Role {
						t.Errorf("wrong ACL rule at %d\nwant %v %v\ngot  %v %v", i, expected.Entity, expected.Role, acls[i].Entity, acls[i].Role)
					}
				}
			})
		})
	}
}

func TestServerClientBucketCreateValidation(t *testing.T) {
	bucketNames := []string{
		"..what-is-this",
		"-hostname-cant-start-with-dash",
		"_hostname-cant-start-with-underscore",
		"hostname-cant-end-with-dash-",
		"hostname-cant-end-with-underscore_",
		".host.name.cant.start.with.dot",
		"host.name.cant.end.with.dot.",
		"or spaces",
		"don't even try",
		"no/slashes/either",
		"uppercaseNOTallowed",
	}

	for _, bucketName := range bucketNames {
		bucketName := bucketName
		runServersTest(t, runServersOptions{}, func(t *testing.T, server *Server) {
			client := server.Client()
			err := client.Bucket(bucketName).Create(context.Background(), "whatever", nil)
			if err == nil {
				t.Error("unexpected <nil> error")
			}
		})
	}
}

func TestServerClientBucketAttrsNotFound(t *testing.T) {
	runServersTest(t, runServersOptions{}, func(t *testing.T, server *Server) {
		client := server.Client()
		attrs, err := client.Bucket("some-bucket").Attrs(context.Background())
		if err == nil {
			t.Error("unexpected <nil> error")
		}
		if attrs != nil {
			t.Errorf("unexpected non-nil attrs: %#v", attrs)
		}
	})
}

func TestServerClientListBuckets(t *testing.T) {
	objs := []Object{
		{ObjectAttrs: ObjectAttrs{BucketName: "some-bucket", Name: "img/hi-res/party-01.jpg"}},
		{ObjectAttrs: ObjectAttrs{BucketName: "some-bucket", Name: "img/hi-res/party-02.jpg"}},
		{ObjectAttrs: ObjectAttrs{BucketName: "some-bucket", Name: "img/hi-res/party-03.jpg"}},
		{ObjectAttrs: ObjectAttrs{BucketName: "other_bucket", Name: "static/css/website.css"}},
		{ObjectAttrs: ObjectAttrs{BucketName: "dot.bucket", Name: "static/js/app.js"}},
	}

	runServersTest(t, runServersOptions{objs: objs}, func(t *testing.T, server *Server) {
		client := server.Client()
		const versionedBucketName = "post-bucket-with-versioning"
		versionedBucketAttrs := storage.BucketAttrs{
			VersioningEnabled: true,
		}
		if err := client.Bucket(versionedBucketName).Create(context.Background(), "whatever", &versionedBucketAttrs); err != nil {
			t.Fatal(err)
		}
		it := client.Buckets(context.Background(), "whatever")
		expectedBuckets := map[string]bool{
			"other_bucket": false, "dot.bucket": false, "some-bucket": false, versionedBucketName: true,
		}
		b, err := it.Next()
		numberOfBuckets := 0
		for ; err == nil; b, err = it.Next() {
			numberOfBuckets++
			versioning, found := expectedBuckets[b.Name]
			if !found {
				t.Errorf("unexpected bucket found\nname %s", b.Name)
				continue
			}
			if versioning != b.VersioningEnabled {
				t.Errorf("unexpected versioning value for %s\nwant %t\ngot  %t", b.Name, versioning, b.VersioningEnabled)
			}
		}
		if err != iterator.Done {
			t.Fatal(err)
		}

		if len(expectedBuckets) != numberOfBuckets {
			t.Errorf("wrong number of buckets returned\nwant %d\ngot  %d", len(expectedBuckets), numberOfBuckets)
		}
	})
}

func TestServerClientListBucketsPaginated(t *testing.T) {
	runServersTest(t, runServersOptions{}, func(t *testing.T, server *Server) {
		client := server.Client()
		for _, name := range []string{"pager-bucket-c", "pager-bucket-a", "pager-bucket-b", "other-bucket"} {
			if err := client.Bucket(name).Create(context.Background(), "whatever", nil); err != nil {
				t.Fatal(err)
			}
		}

		names := func(page []*storage.BucketAttrs) []string {
			result := make([]string, len(page))
			for i, attrs := range page {
				result[i] = attrs.Name
			}
			return result
		}
		prefixed := func() *storage.BucketIterator {
			it := client.Buckets(context.Background(), "whatever")
			it.Prefix = "pager-bucket-"
			return it
		}

		var firstPage []*storage.BucketAttrs
		nextPageToken, err := iterator.NewPager(prefixed(), 2, "").NextPage(&firstPage)
		if err != nil {
			t.Fatal(err)
		}
		if want := []string{"pager-bucket-a", "pager-bucket-b"}; !reflect.DeepEqual(names(firstPage), want) {
			t.Errorf("wrong first page\nwant %v\ngot  %v", want, names(firstPage))
		}
		if nextPageToken == "" {
			t.Fatal("expected a nextPageToken while more buckets remain")
		}

		var secondPage []*storage.BucketAttrs
		nextPageToken, err = iterator.NewPager(prefixed(), 2, nextPageToken).NextPage(&secondPage)
		if err != nil {
			t.Fatal(err)
		}
		if want := []string{"pager-bucket-c"}; !reflect.DeepEqual(names(secondPage), want) {
			t.Errorf("wrong second page\nwant %v\ngot  %v", want, names(secondPage))
		}
		if nextPageToken != "" {
			t.Errorf("unexpected nextPageToken after the last page: %q", nextPageToken)
		}

		// A page the listing exactly fills carries no token to a next one.
		var exactPage []*storage.BucketAttrs
		nextPageToken, err = iterator.NewPager(prefixed(), 3, "").NextPage(&exactPage)
		if err != nil {
			t.Fatal(err)
		}
		if len(exactPage) != 3 {
			t.Errorf("wrong number of buckets returned\nwant 3\ngot  %d", len(exactPage))
		}
		if nextPageToken != "" {
			t.Errorf("unexpected nextPageToken on an exactly-filled page: %q", nextPageToken)
		}
	})
}

func TestServerClientListObjects(t *testing.T) {
	objects := []Object{
		{ObjectAttrs: ObjectAttrs{BucketName: "some-bucket", Name: "img/hi-res/party-01.jpg"}},
		{ObjectAttrs: ObjectAttrs{BucketName: "some-bucket", Name: "img/hi-res/party-02.jpg"}},
		{ObjectAttrs: ObjectAttrs{BucketName: "some-bucket", Name: "img/hi-res/party-03.jpg"}},
	}
	dir, err := os.MkdirTemp("", "fakestorage-test-root-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)

	serverOptions := []Options{
		{InitialObjects: objects},
		{InitialObjects: objects, StorageRoot: dir},
		{InitialObjects: objects, NoListener: true},
		{InitialObjects: objects, NoListener: true, StorageRoot: dir},
	}
	for _, options := range serverOptions {
		options := options
		t.Run("", func(t *testing.T) {
			server, err := NewServerWithOptions(options)
			if err != nil {
				t.Fatal(err)
			}
			defer server.Stop()
			client := server.Client()
			seenFiles := map[string]struct{}{}
			it := client.Bucket("some-bucket").Objects(context.Background(), nil)
			objAttrs, err := it.Next()
			for ; err == nil; objAttrs, err = it.Next() {
				seenFiles[objAttrs.Name] = struct{}{}
				t.Logf("seen file %s", objAttrs.Name)
			}
			if len(objects) != len(seenFiles) {
				t.Errorf("wrong number of files\nwant %d\ngot %d", len(objects), len(seenFiles))
			}
		})
	}
}

func TestGetBucketStorageLayout(t *testing.T) {
	t.Parallel()
	server, err := NewServerWithOptions(Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Stop()
	const bucketName = "test-bucket"
	server.CreateBucketWithOpts(CreateBucketOpts{Name: bucketName})
	client := server.HTTPClient()

	t.Run("existing bucket", func(t *testing.T) {
		req, err := http.NewRequest(http.MethodGet, server.URL()+"/storage/v1/b/"+bucketName+"/storageLayout", nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("wrong status code\nwant %d\ngot  %d", http.StatusOK, resp.StatusCode)
		}
		var layout bucketStorageLayoutResponse
		if err := json.NewDecoder(resp.Body).Decode(&layout); err != nil {
			t.Fatal(err)
		}
		if layout.Kind != "storage#storageLayout" {
			t.Errorf("wrong kind\nwant %q\ngot  %q", "storage#storageLayout", layout.Kind)
		}
		if layout.Bucket != bucketName {
			t.Errorf("wrong bucket\nwant %q\ngot  %q", bucketName, layout.Bucket)
		}
		if layout.LocationType != "region" {
			t.Errorf("wrong locationType\nwant %q\ngot  %q", "region", layout.LocationType)
		}
		if layout.HierarchicalNamespace == nil || layout.HierarchicalNamespace.Enabled {
			t.Errorf("expected hierarchicalNamespace.enabled = false")
		}
	})

	t.Run("non-existent bucket", func(t *testing.T) {
		req, err := http.NewRequest(http.MethodGet, server.URL()+"/storage/v1/b/does-not-exist/storageLayout", nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("wrong status code\nwant %d\ngot  %d", http.StatusNotFound, resp.StatusCode)
		}
	})
}
