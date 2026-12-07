// Copyright 2023 Francisco Souza. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package backend

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/google/go-cmp/cmp"
)

func TestGetAttributes(t *testing.T) {
	t.Parallel()

	tempDir := t.TempDir()
	testBucket := filepath.Join(tempDir, "some-bucket")
	bucketAttrs := BucketAttrs{
		DefaultEventBasedHold: false,
		VersioningEnabled:     true,
	}
	data, _ := json.Marshal(bucketAttrs)
	err := os.WriteFile(testBucket+bucketMetadataSuffix, data, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	notABucket := filepath.Join(tempDir, "not-a-bucket")
	err = os.WriteFile(notABucket+bucketMetadataSuffix, []byte("this is not valid json"), 0o644)
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name          string
		inputPath     string
		expectedAttrs BucketAttrs
		expectErr     bool
	}{
		{
			name:      "file not found",
			inputPath: filepath.Join(tempDir, "unknown-bucket"),
		},
		{
			name:          "existing bucket",
			inputPath:     testBucket,
			expectedAttrs: bucketAttrs,
		},
		{
			name:      "invalid file",
			inputPath: notABucket,
			expectErr: true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			attrs, err := getBucketAttributes(test.inputPath)
			if test.expectErr && err == nil {
				t.Fatal("expected error, but got <nil>")
			}

			if !test.expectErr && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			if diff := cmp.Diff(attrs, test.expectedAttrs); diff != "" {
				t.Errorf("incorrect attributes returned\nwant: %#v\ngot:  %#v\ndiff: %s", test.expectedAttrs, attrs, diff)
			}
		})
	}
}

func TestMoveObjectMetadataFile(t *testing.T) {
	t.Parallel()

	rootDir := t.TempDir()
	s := &storageFS{rootDir: rootDir, mh: metadataFile{}}
	if err := s.CreateBucket("b", BucketAttrs{}); err != nil {
		t.Fatal(err)
	}
	created, err := s.CreateObject(Object{
		ObjectAttrs: ObjectAttrs{
			BucketName:  "b",
			Name:        "old.txt",
			ContentType: "text/plain",
			Metadata:    map[string]string{"a": "1"},
		},
		Content: []byte("hello"),
	}.StreamingObject(), NoConditions{})
	if err != nil {
		t.Fatal(err)
	}
	created.Close()

	res, err := s.MoveObject("b", "old.txt", "sub/new.txt", NoConditions{}, NoConditions{})
	if err != nil {
		t.Fatal(err)
	}
	res.Object.Close()

	oldMetaPath := filepath.Join(rootDir, "b", "old.txt"+metadataSuffix)
	if _, err := os.Stat(oldMetaPath); !os.IsNotExist(err) {
		t.Errorf("expected old metadata file to be removed, got err=%v", err)
	}
	newMetaPath := filepath.Join(rootDir, "b", "sub", "new.txt"+metadataSuffix)
	if _, err := os.Stat(newMetaPath); err != nil {
		t.Errorf("expected new metadata file to exist, got err=%v", err)
	}

	got, err := s.GetObject("b", "sub/new.txt")
	if err != nil {
		t.Fatal(err)
	}
	got.Close()
	if got.Metadata["a"] != "1" || got.Generation != res.Object.Generation {
		t.Errorf("unexpected moved metadata: %+v", got.ObjectAttrs)
	}
}
