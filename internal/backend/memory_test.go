// Copyright 2026 Francisco Souza. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package backend

import (
	"testing"
	"testing/synctest"
)

func TestMemoryGenerationsAreUniqueWithinClockTick(t *testing.T) {
	// The clock in the bubble stands still while the test runs.
	synctest.Test(t, func(t *testing.T) {
		const bucketName = "some-bucket"
		storage, err := NewStorageMemory(nil)
		noError(t, err)
		noError(t, storage.CreateBucket(bucketName, BucketAttrs{VersioningEnabled: true}))

		contents := []string{"first", "second", "third"}
		var generations []int64
		for _, content := range contents {
			obj := Object{
				ObjectAttrs: ObjectAttrs{BucketName: bucketName, Name: "object"},
				Content:     []byte(content),
			}
			created, err := storage.CreateObject(obj.StreamingObject(), NoConditions{})
			noError(t, err)
			if n := len(generations); n > 0 && created.Generation <= generations[n-1] {
				t.Errorf("generation %d does not follow %d", created.Generation, generations[n-1])
			}
			generations = append(generations, created.Generation)
		}

		versions, err := storage.ListObjects(bucketName, "", true)
		noError(t, err)
		if len(versions) != len(contents) {
			t.Errorf("wrong number of versions\nwant %d\ngot  %d", len(contents), len(versions))
		}
		for i, generation := range generations {
			streaming, err := storage.GetObjectWithGeneration(bucketName, "object", generation)
			noError(t, err)
			obj, err := streaming.BufferedObject()
			noError(t, err)
			if string(obj.Content) != contents[i] {
				t.Errorf("wrong content for generation %d\nwant %q\ngot  %q", generation, contents[i], obj.Content)
			}
		}
	})
}
