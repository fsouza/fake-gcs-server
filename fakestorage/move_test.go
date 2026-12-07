// Copyright 2026 Francisco Souza. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package fakestorage

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"reflect"
	"sync"
	"testing"

	"cloud.google.com/go/storage"
	"github.com/fsouza/fake-gcs-server/internal/notification"
	"google.golang.org/api/googleapi"
)

func TestServerMoveObject(t *testing.T) {
	runServersTest(t, runServersOptions{enableFSBackend: true}, func(t *testing.T, server *Server) {
		const bucketName = "move-bucket"
		server.CreateBucketWithOpts(CreateBucketOpts{Name: bucketName})
		ctx := context.Background()
		bucket := server.Client().Bucket(bucketName)

		t.Run("preserves data and metadata", func(t *testing.T) {
			content := []byte("hello atomic move")
			acl := []storage.ACLRule{{Entity: storage.AllUsers, Role: storage.RoleReader}}
			server.CreateObject(Object{
				ObjectAttrs: ObjectAttrs{
					BucketName:         bucketName,
					Name:               "pets/my dog.txt",
					ContentType:        "text/plain",
					ContentEncoding:    "identity",
					ContentDisposition: "inline",
					ContentLanguage:    "en",
					CacheControl:       "no-cache",
					Metadata:           map[string]string{"owner": "alice"},
					ACL:                acl,
				},
				Content: content,
			})

			srcHandle := bucket.Object("pets/my dog.txt")
			srcAttrs, err := srcHandle.Attrs(ctx)
			if err != nil {
				t.Fatal(err)
			}

			dstAttrs, err := srcHandle.Move(ctx, storage.MoveObjectDestination{
				Object: "animals/my cat.txt",
			})
			if err != nil {
				t.Fatal(err)
			}

			if dstAttrs.Name != "animals/my cat.txt" {
				t.Errorf("wrong name\nwant %q\ngot  %q", "animals/my cat.txt", dstAttrs.Name)
			}
			if dstAttrs.Bucket != bucketName {
				t.Errorf("wrong bucket\nwant %q\ngot  %q", bucketName, dstAttrs.Bucket)
			}
			if dstAttrs.Generation == srcAttrs.Generation {
				t.Errorf("expected a new generation, got the same %d", dstAttrs.Generation)
			}
			if dstAttrs.Metageneration != objectMetageneration {
				t.Errorf("wrong metageneration\nwant %d\ngot  %d", objectMetageneration, dstAttrs.Metageneration)
			}
			if dstAttrs.ContentType != "text/plain" {
				t.Errorf("wrong content type\nwant %q\ngot  %q", "text/plain", dstAttrs.ContentType)
			}
			if dstAttrs.ContentEncoding != "identity" {
				t.Errorf("wrong content encoding\nwant %q\ngot  %q", "identity", dstAttrs.ContentEncoding)
			}
			if dstAttrs.ContentDisposition != "inline" {
				t.Errorf("wrong content disposition\nwant %q\ngot  %q", "inline", dstAttrs.ContentDisposition)
			}
			if dstAttrs.ContentLanguage != "en" {
				t.Errorf("wrong content language\nwant %q\ngot  %q", "en", dstAttrs.ContentLanguage)
			}
			if dstAttrs.CacheControl != "no-cache" {
				t.Errorf("wrong cache control\nwant %q\ngot  %q", "no-cache", dstAttrs.CacheControl)
			}
			if !reflect.DeepEqual(dstAttrs.Metadata, map[string]string{"owner": "alice"}) {
				t.Errorf("wrong metadata\nwant %v\ngot  %v", map[string]string{"owner": "alice"}, dstAttrs.Metadata)
			}
			if dstAttrs.CRC32C != srcAttrs.CRC32C || !bytes.Equal(dstAttrs.MD5, srcAttrs.MD5) {
				t.Errorf("checksums changed across move: src=(%d,%x) dst=(%d,%x)",
					srcAttrs.CRC32C, srcAttrs.MD5, dstAttrs.CRC32C, dstAttrs.MD5)
			}

			if _, err := srcHandle.Attrs(ctx); !errors.Is(err, storage.ErrObjectNotExist) {
				t.Errorf("expected source object to be gone, got err=%v", err)
			}

			r, err := bucket.Object("animals/my cat.txt").NewReader(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			gotData, err := io.ReadAll(r)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(gotData, content) {
				t.Errorf("wrong content\nwant %q\ngot  %q", content, gotData)
			}
		})

		t.Run("destination named acl is not hijacked by acl route", func(t *testing.T) {
			server.CreateObject(Object{
				ObjectAttrs: ObjectAttrs{BucketName: bucketName, Name: "to-acl.txt"},
				Content:     []byte("acl-named-object"),
			})

			attrs, err := bucket.Object("to-acl.txt").Move(ctx, storage.MoveObjectDestination{
				Object: "acl",
			})
			if err != nil {
				t.Fatal(err)
			}
			if attrs.Name != "acl" {
				t.Errorf("wrong name\nwant %q\ngot  %q", "acl", attrs.Name)
			}
		})

		t.Run("overwrites existing destination by default", func(t *testing.T) {
			server.CreateObject(Object{
				ObjectAttrs: ObjectAttrs{BucketName: bucketName, Name: "overwrite-src.txt"},
				Content:     []byte("new content"),
			})
			server.CreateObject(Object{
				ObjectAttrs: ObjectAttrs{BucketName: bucketName, Name: "overwrite-dst.txt"},
				Content:     []byte("old content"),
			})

			_, err := bucket.Object("overwrite-src.txt").Move(ctx, storage.MoveObjectDestination{
				Object: "overwrite-dst.txt",
			})
			if err != nil {
				t.Fatal(err)
			}

			if _, err := bucket.Object("overwrite-src.txt").Attrs(ctx); !errors.Is(err, storage.ErrObjectNotExist) {
				t.Errorf("expected source to be removed, got %v", err)
			}

			r, err := bucket.Object("overwrite-dst.txt").NewReader(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			got, err := io.ReadAll(r)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, []byte("new content")) {
				t.Errorf("wrong content\nwant %q\ngot  %q", "new content", got)
			}
		})

		t.Run("same source and destination returns 400", func(t *testing.T) {
			handle, _ := seedObject(t, server, bucketName, "same-name.txt")
			_, err := handle.Move(ctx, storage.MoveObjectDestination{Object: "same-name.txt"})
			assertAPIErrorCode(t, err, http.StatusBadRequest)
			if _, err := handle.Attrs(ctx); err != nil {
				t.Errorf("source object should still exist: %v", err)
			}
		})

		t.Run("missing source returns 404", func(t *testing.T) {
			_, err := bucket.Object("does-not-exist.txt").Move(ctx, storage.MoveObjectDestination{
				Object: "never-created.txt",
			})
			if !errors.Is(err, storage.ErrObjectNotExist) {
				t.Errorf("expected ErrObjectNotExist, got %v", err)
			}
		})

		t.Run("missing bucket returns 404", func(t *testing.T) {
			_, err := server.Client().Bucket("missing-bucket").Object("a.txt").Move(ctx, storage.MoveObjectDestination{
				Object: "b.txt",
			})
			if !errors.Is(err, storage.ErrObjectNotExist) {
				t.Errorf("expected ErrObjectNotExist for missing bucket, got %v", err)
			}
		})
	})
}

func TestServerMoveObjectPreconditions(t *testing.T) {
	runServersTest(t, runServersOptions{enableFSBackend: true}, func(t *testing.T, server *Server) {
		const bucketName = "move-precond-bucket"
		server.CreateBucketWithOpts(CreateBucketOpts{Name: bucketName})
		ctx := context.Background()
		bucket := server.Client().Bucket(bucketName)

		t.Run("source generation mismatch leaves both untouched", func(t *testing.T) {
			src, srcGen := seedObject(t, server, bucketName, "src-gen-mismatch.txt")
			_, err := src.If(storage.Conditions{GenerationMatch: srcGen + 1}).Move(ctx, storage.MoveObjectDestination{
				Object: "src-gen-mismatch-dst.txt",
			})
			assertPreconditionFailed(t, err)
			if _, err := src.Attrs(ctx); err != nil {
				t.Errorf("source disappeared after failed precondition: %v", err)
			}
			if _, err := bucket.Object("src-gen-mismatch-dst.txt").Attrs(ctx); !errors.Is(err, storage.ErrObjectNotExist) {
				t.Errorf("destination created after failed precondition: %v", err)
			}
		})

		t.Run("source metageneration mismatch", func(t *testing.T) {
			src, _ := seedObject(t, server, bucketName, "src-metagen-mismatch.txt")
			_, err := src.If(storage.Conditions{MetagenerationMatch: objectMetageneration + 1}).Move(ctx, storage.MoveObjectDestination{
				Object: "src-metagen-mismatch-dst.txt",
			})
			assertPreconditionFailed(t, err)
		})

		t.Run("destination DoesNotExist fails when destination exists", func(t *testing.T) {
			src, _ := seedObject(t, server, bucketName, "dst-exists-src.txt")
			dst, dstGen := seedObject(t, server, bucketName, "dst-exists-dst.txt")
			_, err := src.Move(ctx, storage.MoveObjectDestination{
				Object:     "dst-exists-dst.txt",
				Conditions: &storage.Conditions{DoesNotExist: true},
			})
			assertPreconditionFailed(t, err)
			if _, err := src.Attrs(ctx); err != nil {
				t.Errorf("source disappeared after failed precondition: %v", err)
			}
			attrs, err := dst.Attrs(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if attrs.Generation != dstGen {
				t.Errorf("destination was overwritten despite DoesNotExist precondition")
			}
		})

		t.Run("destination generation mismatch", func(t *testing.T) {
			src, _ := seedObject(t, server, bucketName, "dst-gen-mismatch-src.txt")
			_, dstGen := seedObject(t, server, bucketName, "dst-gen-mismatch-dst.txt")
			_, err := src.Move(ctx, storage.MoveObjectDestination{
				Object:     "dst-gen-mismatch-dst.txt",
				Conditions: &storage.Conditions{GenerationMatch: dstGen + 1},
			})
			assertPreconditionFailed(t, err)
		})

		t.Run("destination generation must not match", func(t *testing.T) {
			src, _ := seedObject(t, server, bucketName, "dst-gen-notmatch-src.txt")
			_, dstGen := seedObject(t, server, bucketName, "dst-gen-notmatch-dst.txt")
			_, err := src.Move(ctx, storage.MoveObjectDestination{
				Object:     "dst-gen-notmatch-dst.txt",
				Conditions: &storage.Conditions{GenerationNotMatch: dstGen},
			})
			assertPreconditionFailed(t, err)
		})

		t.Run("source and destination conditions that hold", func(t *testing.T) {
			src, srcGen := seedObject(t, server, bucketName, "both-ok-src.txt")
			attrs, err := src.If(storage.Conditions{
				GenerationMatch:     srcGen,
				MetagenerationMatch: objectMetageneration,
			}).Move(ctx, storage.MoveObjectDestination{
				Object:     "both-ok-dst.txt",
				Conditions: &storage.Conditions{DoesNotExist: true},
			})
			if err != nil {
				t.Fatal(err)
			}
			if attrs.Name != "both-ok-dst.txt" {
				t.Errorf("wrong name: want %q, got %q", "both-ok-dst.txt", attrs.Name)
			}
			if _, err := src.Attrs(ctx); !errors.Is(err, storage.ErrObjectNotExist) {
				t.Errorf("expected source to be removed, got %v", err)
			}
		})
	})
}

func TestServerMoveObjectQueryValidationAndProjection(t *testing.T) {
	server, err := NewServerWithOptions(Options{NoListener: true})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Stop()

	const bucketName = "move-http-bucket"
	server.CreateBucketWithOpts(CreateBucketOpts{Name: bucketName})
	acl := []storage.ACLRule{{Entity: storage.AllUsers, Role: storage.RoleReader}}

	postMove := func(src, dst, rawQuery string) *http.Response {
		t.Helper()
		u := fmt.Sprintf(
			"https://storage.googleapis.com/storage/v1/b/%s/o/%s/moveTo/o/%s",
			url.PathEscape(bucketName),
			url.PathEscape(src),
			url.PathEscape(dst),
		)
		if rawQuery != "" {
			u += "?" + rawQuery
		}
		req, err := http.NewRequest(http.MethodPost, u, nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := server.HTTPClient().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}

	t.Run("default projection omits acl", func(t *testing.T) {
		server.CreateObject(Object{
			ObjectAttrs: ObjectAttrs{BucketName: bucketName, Name: "proj-default.txt", ACL: acl},
			Content:     []byte("data"),
		})
		resp := postMove("proj-default.txt", "proj-default-dst.txt", "")
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("wrong status: want 200, got %d", resp.StatusCode)
		}
		var obj objectResponse
		if err := json.NewDecoder(resp.Body).Decode(&obj); err != nil {
			t.Fatal(err)
		}
		if len(obj.ACL) != 0 {
			t.Errorf("expected ACL to be omitted with default projection, got %+v", obj.ACL)
		}
	})

	t.Run("full projection includes acl", func(t *testing.T) {
		server.CreateObject(Object{
			ObjectAttrs: ObjectAttrs{BucketName: bucketName, Name: "proj-full.txt", ACL: acl},
			Content:     []byte("data"),
		})
		resp := postMove("proj-full.txt", "proj-full-dst.txt", "projection=full")
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("wrong status: want 200, got %d", resp.StatusCode)
		}
		var obj objectResponse
		if err := json.NewDecoder(resp.Body).Decode(&obj); err != nil {
			t.Fatal(err)
		}
		if len(obj.ACL) != 1 || obj.ACL[0].Entity != string(storage.AllUsers) {
			t.Errorf("expected ACL with full projection, got %+v", obj.ACL)
		}
	})

	t.Run("invalid query parameters return 400", func(t *testing.T) {
		server.CreateObject(Object{
			ObjectAttrs: ObjectAttrs{BucketName: bucketName, Name: "invalid-params.txt"},
			Content:     []byte("data"),
		})
		cases := []struct {
			name  string
			query string
		}{
			{"invalid projection", "projection=bogus"},
			{"invalid destination generation", "ifGenerationMatch=notanint"},
			{"invalid source generation", "ifSourceGenerationMatch=notanint"},
			{"mutually exclusive destination generation", "ifGenerationMatch=0&ifGenerationNotMatch=0"},
			{"mutually exclusive destination metageneration", "ifMetagenerationMatch=1&ifMetagenerationNotMatch=1"},
			{"mutually exclusive source generation", "ifSourceGenerationMatch=1&ifSourceGenerationNotMatch=2"},
			{"mutually exclusive source metageneration", "ifSourceMetagenerationMatch=1&ifSourceMetagenerationNotMatch=2"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				resp := postMove("invalid-params.txt", "invalid-params-dst.txt", tc.query)
				resp.Body.Close()
				if resp.StatusCode != http.StatusBadRequest {
					t.Errorf("wrong status for %q: want %d, got %d", tc.query, http.StatusBadRequest, resp.StatusCode)
				}
			})
		}
	})
}

func TestServerMoveObjectNotifications(t *testing.T) {
	server, err := NewServerWithOptions(Options{NoListener: true})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Stop()

	const bucketName = "move-events-bucket"
	server.CreateBucketWithOpts(CreateBucketOpts{Name: bucketName})
	server.CreateObject(Object{
		ObjectAttrs: ObjectAttrs{BucketName: bucketName, Name: "a.txt"},
		Content:     []byte("a"),
	})
	server.CreateObject(Object{
		ObjectAttrs: ObjectAttrs{BucketName: bucketName, Name: "b.txt"},
		Content:     []byte("b"),
	})

	eventManager := &fakeEventManager{}
	server.eventManager = eventManager

	ctx := context.Background()
	bucket := server.Client().Bucket(bucketName)

	// Move without overwrite: FINALIZE on dest + DELETE on source
	if _, err := bucket.Object("a.txt").Move(ctx, storage.MoveObjectDestination{Object: "c.txt"}); err != nil {
		t.Fatal(err)
	}
	want := []fakeEvent{
		{obj: fakeEventFields{BucketName: bucketName, Name: "c.txt"}, eventType: notification.EventFinalize},
		{obj: fakeEventFields{BucketName: bucketName, Name: "a.txt"}, eventType: notification.EventDelete},
	}
	if !reflect.DeepEqual(eventManager.events, want) {
		t.Errorf("unexpected events without overwrite\nwant %+v\ngot  %+v", want, eventManager.events)
	}

	// Move with overwrite: DELETE on replaced dest + FINALIZE on new dest + DELETE on source
	eventManager.events = nil
	if _, err := bucket.Object("c.txt").Move(ctx, storage.MoveObjectDestination{Object: "b.txt"}); err != nil {
		t.Fatal(err)
	}
	wantOverwrite := []fakeEvent{
		{obj: fakeEventFields{BucketName: bucketName, Name: "b.txt"}, eventType: notification.EventDelete},
		{obj: fakeEventFields{BucketName: bucketName, Name: "b.txt"}, eventType: notification.EventFinalize},
		{obj: fakeEventFields{BucketName: bucketName, Name: "c.txt"}, eventType: notification.EventDelete},
	}
	if !reflect.DeepEqual(eventManager.events, wantOverwrite) {
		t.Errorf("unexpected events with overwrite\nwant %+v\ngot  %+v", wantOverwrite, eventManager.events)
	}
}

func TestServerMoveObjectConcurrentAtomicity(t *testing.T) {
	runServersTest(t, runServersOptions{enableFSBackend: true}, func(t *testing.T, server *Server) {
		const bucketName = "move-race-bucket"
		server.CreateBucketWithOpts(CreateBucketOpts{Name: bucketName})
		server.CreateObject(Object{
			ObjectAttrs: ObjectAttrs{BucketName: bucketName, Name: "shared.txt"},
			Content:     []byte("only-one-winner"),
		})

		ctx := context.Background()
		bucket := server.Client().Bucket(bucketName)

		const workers = 4
		var wg sync.WaitGroup
		results := make(chan error, workers)
		for i := range workers {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				_, err := bucket.Object("shared.txt").Move(ctx, storage.MoveObjectDestination{
					Object: fmt.Sprintf("winner-%d.txt", id),
				})
				results <- err
			}(i)
		}
		wg.Wait()
		close(results)

		successes := 0
		notFounds := 0
		for err := range results {
			switch {
			case err == nil:
				successes++
			case errors.Is(err, storage.ErrObjectNotExist):
				notFounds++
			default:
				t.Errorf("unexpected concurrent move error: %v", err)
			}
		}
		if successes != 1 || notFounds != workers-1 {
			t.Errorf("expected exactly 1 winner and %d not-found errors, got %d successes and %d not-found",
				workers-1, successes, notFounds)
		}
	})
}

func assertAPIErrorCode(t *testing.T, err error, wantCode int) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected HTTP %d error, got nil", wantCode)
	}
	var apiErr *googleapi.Error
	if !errors.As(err, &apiErr) {
		t.Fatalf("expected *googleapi.Error, got %T: %v", err, err)
	}
	if apiErr.Code != wantCode {
		t.Errorf("wrong HTTP status\nwant %d\ngot  %d (%s)", wantCode, apiErr.Code, apiErr.Message)
	}
}
