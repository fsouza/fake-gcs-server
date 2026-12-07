// Copyright 2018 Francisco Souza. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package backend

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"reflect"
	"runtime"
	"testing"
	"time"

	"cloud.google.com/go/storage"
	"github.com/fsouza/fake-gcs-server/internal/checksum"
)

func makeStorageBackends(t *testing.T) (map[string]Storage, func()) {
	tempDir, err := os.MkdirTemp("", "fakegcstest")
	if err != nil {
		t.Fatal(err)
	}
	storageFS, err := NewStorageFS(nil, tempDir)
	if err != nil {
		t.Fatal(err)
	}
	storageMemory, err := NewStorageMemory(nil)
	if err != nil {
		t.Fatal(err)
	}
	backends := map[string]Storage{
		"memory":     storageMemory,
		"filesystem": storageFS,
	}
	cleanup := func() {
		err := os.RemoveAll(tempDir)
		if err != nil {
			t.Fatal(err)
		}
	}
	return backends, cleanup
}

func testForStorageBackends(t *testing.T, test func(t *testing.T, storage Storage)) {
	backends, cleanup := makeStorageBackends(t)
	defer cleanup()
	for backendName, storage := range backends {
		storage := storage
		t.Run(fmt.Sprintf("storage backend %s", backendName), func(t *testing.T) {
			test(t, storage)
		})
	}
}

func noError(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("should not error, but got: %v", err)
	}
}

func shouldError(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		t.Fatal("should error, but error is nil")
	}
}

func uploadAndCompare(t *testing.T, storage Storage, obj Object) int64 {
	isFSStorage := reflect.TypeOf(storage) == reflect.TypeOf(&storageFS{})
	newObject, err := storage.CreateObject(obj.StreamingObject(), NoConditions{})
	if isFSStorage && obj.Generation != 0 {
		t.Log("FS should not support objects generation")
		shouldError(t, err)
		obj.Generation = 0
		newObject, err = storage.CreateObject(obj.StreamingObject(), NoConditions{})
	}
	noError(t, err)
	newObject.Close()
	activeObj, err := storage.GetObject(obj.BucketName, obj.Name)
	noError(t, err)
	if activeObj.Generation == 0 {
		t.Errorf("generation is empty, but we expect a unique int")
	}
	if err := compareStreamingObjects(activeObj, obj.StreamingObject()); err != nil {
		t.Errorf("object retrieved differs from the created one. Descr: %v", err)
	}
	activeObj.Close()
	objFromGeneration, err := storage.GetObjectWithGeneration(obj.BucketName, obj.Name, activeObj.Generation)
	noError(t, err)
	if err := compareStreamingObjects(objFromGeneration, obj.StreamingObject()); err != nil {
		t.Errorf("object retrieved differs from the created one. Descr: %v", err)
	}
	objFromGeneration.Close()
	return activeObj.Generation
}

func TestObjectCRUD(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("time resolution on Windows makes this test flaky on that platform")
	}

	const bucketName = "prod-bucket"
	const objectName = "video/hi-res/best_video_1080p.mp4"
	content1 := []byte("content1")
	crc1 := checksum.EncodedCrc32cChecksum(content1)
	md51 := checksum.EncodedMd5Hash(content1)
	content2 := []byte("content2")
	crc2 := checksum.EncodedCrc32cChecksum(content2)
	md52 := checksum.EncodedMd5Hash(content2)
	for _, versioningEnabled := range []bool{true, false} {
		versioningEnabled := versioningEnabled
		testForStorageBackends(t, func(t *testing.T, storage Storage) {
			// Get in non-existent case
			_, err := storage.GetObject(bucketName, objectName)
			shouldError(t, err)
			// Delete in non-existent case
			err = storage.DeleteObject(bucketName, objectName)
			shouldError(t, err)
			err = storage.CreateBucket(bucketName, BucketAttrs{VersioningEnabled: versioningEnabled})
			if reflect.TypeOf(storage) == reflect.TypeOf(&storageFS{}) && versioningEnabled {
				t.Log("FS storage type should not implement versioning")
				shouldError(t, err)
				return
			}

			initialObject := Object{
				ObjectAttrs: ObjectAttrs{
					BucketName: bucketName,
					Name:       objectName,
					Crc32c:     crc1,
					Md5Hash:    md51,
				},
				Content: content1,
			}
			t.Logf("create an initial object on an empty bucket with versioning %t", versioningEnabled)
			initialGeneration := uploadAndCompare(t, storage, initialObject)

			t.Logf("create (update) in existent case with explicit generation and versioning %t", versioningEnabled)
			secondVersionWithGeneration := Object{
				ObjectAttrs: ObjectAttrs{
					BucketName: bucketName,
					Name:       objectName,
					Generation: 1234,
					Crc32c:     crc2,
					Md5Hash:    md52,
				},
				Content: content2,
			}
			uploadAndCompare(t, storage, secondVersionWithGeneration)

			initialObjectFromGeneration, err := storage.GetObjectWithGeneration(initialObject.BucketName, initialObject.Name, initialGeneration)
			if !versioningEnabled {
				shouldError(t, err)
			} else {
				noError(t, err)
				if err := compareStreamingObjects(initialObjectFromGeneration, initialObject.StreamingObject()); err != nil {
					t.Errorf("get initial generation - object retrieved differs from the created one. Descr: %v", err)
				}
			}

			t.Logf("checking active object is the expected one when versioning is %t", versioningEnabled)
			objs, err := storage.ListObjects(bucketName, "", false)
			noError(t, err)
			if len(objs) != 1 {
				t.Errorf("wrong number of objects returned\nwant 1\ngot  %d", len(objs))
			}
			if objs[0].Name != objectName {
				t.Errorf("wrong object name\nwant %q\ngot  %q", objectName, objs[0].Name)
			}

			t.Logf("checking all object listing is the expected one when versioning is %t", versioningEnabled)
			objs, err = storage.ListObjects(bucketName, "", true)
			noError(t, err)
			if versioningEnabled && len(objs) != 2 {
				t.Errorf("wrong number of objects returned\nwant 2\ngot  %d", len(objs))
			}
			if !versioningEnabled && len(objs) != 1 {
				t.Errorf("wrong number of objects returned\nwant 1\ngot  %d", len(objs))
			}

			err = storage.DeleteObject(bucketName, objectName)
			noError(t, err)

			_, err = storage.GetObject(bucketName, objectName)
			shouldError(t, err)

			retrievedObject, err := storage.GetObjectWithGeneration(secondVersionWithGeneration.BucketName, secondVersionWithGeneration.Name, secondVersionWithGeneration.Generation)
			if !versioningEnabled {
				shouldError(t, err)
				return
			}
			noError(t, err)
			if err := compareStreamingObjects(retrievedObject, secondVersionWithGeneration.StreamingObject()); err != nil {
				t.Errorf("get object by generation after removal - object retrieved differs from the created one. Descr: %v", err)
			}
		})
	}
}

func TestDeleteObjectWithGeneration(t *testing.T) {
	const bucketName = "some-bucket"
	const objectName = "versioned/object.txt"
	storage, err := NewStorageMemory(nil)
	if err != nil {
		t.Fatal(err)
	}
	noError(t, storage.CreateBucket(bucketName, BucketAttrs{VersioningEnabled: true}))

	makeObject := func(content string, generation int64) Object {
		return Object{
			ObjectAttrs: ObjectAttrs{BucketName: bucketName, Name: objectName, Generation: generation},
			Content:     []byte(content),
		}
	}
	first, err := storage.CreateObject(makeObject("first", 1111).StreamingObject(), NoConditions{})
	noError(t, err)
	first.Close()
	second, err := storage.CreateObject(makeObject("second", 2222).StreamingObject(), NoConditions{})
	noError(t, err)
	second.Close()

	t.Log("deleting a missing generation errors")
	shouldError(t, storage.DeleteObjectWithGeneration(bucketName, objectName, 9999))

	t.Log("deleting an archived generation removes it outright and keeps the live object")
	noError(t, storage.DeleteObjectWithGeneration(bucketName, objectName, 1111))
	_, err = storage.GetObjectWithGeneration(bucketName, objectName, 1111)
	shouldError(t, err)
	live, err := storage.GetObject(bucketName, objectName)
	noError(t, err)
	if live.Generation != 2222 {
		t.Errorf("wrong live generation\nwant 2222\ngot  %d", live.Generation)
	}
	live.Close()

	t.Log("deleting the live generation removes it outright rather than archiving it")
	noError(t, storage.DeleteObjectWithGeneration(bucketName, objectName, 2222))
	_, err = storage.GetObject(bucketName, objectName)
	shouldError(t, err)
	objs, err := storage.ListObjects(bucketName, "", true)
	noError(t, err)
	if len(objs) != 0 {
		t.Errorf("wrong number of versions remaining\nwant 0\ngot  %d", len(objs))
	}
}

func TestObjectQueryErrors(t *testing.T) {
	for _, versioningEnabled := range []bool{true, false} {
		versioningEnabled := versioningEnabled
		testForStorageBackends(t, func(t *testing.T, storage Storage) {
			const bucketName = "random-bucket"
			err := storage.CreateBucket(bucketName, BucketAttrs{VersioningEnabled: versioningEnabled})
			if reflect.TypeOf(storage) == reflect.TypeOf(&storageFS{}) && versioningEnabled {
				t.Log("FS storage type should not implement versioning")
				shouldError(t, err)
				return
			}
			validObject := Object{
				ObjectAttrs: ObjectAttrs{
					BucketName: bucketName,
					Name:       "random-object",
				},
				Content: []byte("random-content"),
			}
			obj, err := storage.CreateObject(validObject.StreamingObject(), NoConditions{})
			noError(t, err)
			obj.Close()
			_, err = storage.GetObjectWithGeneration(validObject.BucketName, validObject.Name, 33333)
			shouldError(t, err)
		})
	}
}

func TestComposeObjectNewGeneration(t *testing.T) {
	const bucketName = "some-bucket"
	storage, err := NewStorageMemory(nil)
	if err != nil {
		t.Fatal(err)
	}
	noError(t, storage.CreateBucket(bucketName, BucketAttrs{VersioningEnabled: true}))

	dest, err := storage.CreateObject(Object{
		ObjectAttrs: ObjectAttrs{BucketName: bucketName, Name: "dest", Generation: 1111},
		Content:     []byte("old"),
	}.StreamingObject(), NoConditions{})
	noError(t, err)
	dest.Close()
	source, err := storage.CreateObject(Object{
		ObjectAttrs: ObjectAttrs{BucketName: bucketName, Name: "source"},
		Content:     []byte("source"),
	}.StreamingObject(), NoConditions{})
	noError(t, err)
	source.Close()

	composed, err := storage.ComposeObject(bucketName, []string{"source"}, "dest", nil, "text/plain", "", "", "", "", "", nil)
	noError(t, err)
	composed.Close()
	if composed.Generation == dest.Generation {
		t.Errorf("compose reused the destination's generation %d", dest.Generation)
	}

	objs, err := storage.ListObjects(bucketName, "dest", true)
	noError(t, err)
	if len(objs) != 2 {
		t.Errorf("wrong number of versions after compose\nwant 2\ngot  %d", len(objs))
	}
	generations := make(map[int64]bool)
	for _, o := range objs {
		if generations[o.Generation] {
			t.Errorf("duplicate generation %d in versioned listing", o.Generation)
		}
		generations[o.Generation] = true
	}
}

func TestBucketAttrsUpdateVersioning(t *testing.T) {
	testForStorageBackends(t, func(t *testing.T, storage Storage) {
		bucketName := "randombucket"
		initBucketAttrs := BucketAttrs{VersioningEnabled: false}
		updatedBucketAttrs := BucketAttrs{VersioningEnabled: true}
		err := storage.CreateBucket(bucketName, initBucketAttrs)
		if err != nil {
			t.Fatal(err)
		}
		err = storage.UpdateBucket(bucketName, updatedBucketAttrs)
		if reflect.TypeOf(storage) == reflect.TypeOf(&storageFS{}) {
			if err == nil {
				t.Fatal("fs storage should not accept updating buckets with versioning, but it's not failing")
			}
		} else {
			if err != nil {
				t.Fatal(err)
			} else {
				bucket, err := storage.GetBucket(bucketName)
				if err != nil {
					t.Fatal(err)
				}
				if bucket.VersioningEnabled != updatedBucketAttrs.VersioningEnabled {
					t.Errorf("Expected versioning enabled to be %v, instead got %v", updatedBucketAttrs.VersioningEnabled, bucket.VersioningEnabled)
				}
			}
		}
	})
}

func TestPatchObjectDoesNotArchive(t *testing.T) {
	const bucketName = "some-bucket"
	storage, err := NewStorageMemory(nil)
	if err != nil {
		t.Fatal(err)
	}
	noError(t, storage.CreateBucket(bucketName, BucketAttrs{VersioningEnabled: true}))

	obj, err := storage.CreateObject(Object{
		ObjectAttrs: ObjectAttrs{BucketName: bucketName, Name: "patched", Generation: 1111},
		Content:     []byte("content"),
	}.StreamingObject(), NoConditions{})
	noError(t, err)
	obj.Close()

	t.Log("a metadata update reusing the live generation does not archive a copy")
	patched, err := storage.PatchObject(bucketName, "patched", ObjectAttrs{Metadata: map[string]string{"foo": "bar"}})
	noError(t, err)
	patched.Close()
	if patched.Generation != obj.Generation {
		t.Errorf("patch minted a new generation\nwant %d\ngot  %d", obj.Generation, patched.Generation)
	}
	objs, err := storage.ListObjects(bucketName, "", true)
	noError(t, err)
	if len(objs) != 1 {
		t.Errorf("wrong number of versions after patch\nwant 1\ngot  %d", len(objs))
	}
}

func TestBucketAttrsStoreRetrieveUpdate(t *testing.T) {
	testForStorageBackends(t, func(t *testing.T, storage Storage) {
		bucketName := "randombucket"
		initBucketAttrs := BucketAttrs{DefaultEventBasedHold: true, VersioningEnabled: false}
		updatedBucketAttrs := BucketAttrs{DefaultEventBasedHold: false}
		err := storage.CreateBucket(bucketName, initBucketAttrs)
		if err != nil {
			t.Fatal(err)
		}
		bucket, err := storage.GetBucket(bucketName)
		if err != nil {
			t.Fatal(err)
		}
		if bucket.DefaultEventBasedHold != initBucketAttrs.DefaultEventBasedHold {
			t.Errorf("Expected bucket default event based hold to be true")
		}
		err = storage.UpdateBucket(bucketName, updatedBucketAttrs)
		if err != nil {
			t.Fatal(err)
		}
		bucket, err = storage.GetBucket(bucketName)
		if err != nil {
			t.Fatal(err)
		}
		if bucket.DefaultEventBasedHold != updatedBucketAttrs.DefaultEventBasedHold {
			t.Errorf("Expected bucket default event based hold to be false")
		}
	})
}

func TestBucketCreateGetListDelete(t *testing.T) {
	testForStorageBackends(t, func(t *testing.T, storage Storage) {
		buckets, err := storage.ListBuckets()
		if err != nil {
			t.Fatal(err)
		}
		if len(buckets) != 0 {
			t.Fatalf("more than zero buckets found: %d, and expecting zero when starting the test", len(buckets))
		}
		bucketsToTest := []Bucket{
			{"prod-bucket", false, time.Time{}, false, nil},
			{"prod-bucket-with-versioning", true, time.Time{}, false, nil},
		}
		for _, bucket := range bucketsToTest {
			_, err := storage.GetBucket(bucket.Name)
			if err == nil {
				t.Fatalf("bucket %s, exists before being created", bucket.Name)
			}
			timeBeforeCreation := time.Now()
			err = storage.CreateBucket(bucket.Name, BucketAttrs{VersioningEnabled: bucket.VersioningEnabled})
			timeAfterCreation := time.Now()
			if reflect.TypeOf(storage) == reflect.TypeOf(&storageFS{}) && bucket.VersioningEnabled {
				if err == nil {
					t.Fatal("fs storage should not accept creating buckets with versioning, but it's not failing")
				}
				continue
			}
			if err != nil {
				t.Fatal(err)
			}
			bucketFromStorage, err := storage.GetBucket(bucket.Name)
			if err != nil {
				t.Fatal(err)
			}
			if !isBucketEquivalentTo(bucketFromStorage, bucket, timeBeforeCreation, timeAfterCreation) {
				t.Errorf("bucket %v does not have the expected props after retrieving. Expected %v and time roughly between %v and %v",
					bucketFromStorage, bucket, timeBeforeCreation, timeAfterCreation)
			}
			buckets, err = storage.ListBuckets()
			if err != nil {
				t.Fatal(err)
			}
			if len(buckets) != 1 {
				t.Errorf("found unexpected number of buckets. Expected 1, found %d", len(buckets))
			}
			if buckets[0].Name != bucket.Name {
				t.Errorf("listed bucket has unexpected name. Expected %s, actual: %v", bucket.Name, buckets[0].Name)
			}
			if !isTimeRoughlyInRange(buckets[0].TimeCreated, timeBeforeCreation, timeAfterCreation) {
				t.Errorf("listed bucket has unexpected creation time. Expected roughly between %v and %v, actual: %v", timeBeforeCreation, timeAfterCreation, buckets[0].TimeCreated)
			}
			err = storage.DeleteBucket(bucket.Name)
			if err != nil {
				t.Fatal(err)
			}
		}
	})
}

func isBucketEquivalentTo(a, b Bucket, before, after time.Time) bool {
	return a.Name == b.Name &&
		a.VersioningEnabled == b.VersioningEnabled &&
		isTimeRoughlyInRange(a.TimeCreated, before, after)
}

func isTimeRoughlyInRange(t, before, after time.Time) bool {
	// The FS backend uses filesystem timestamps to store bucket creation time.
	// Use a large +/- 5 second window to allow for an imperfectly synchronized
	// clock generating the filesystem timestamp and to reduce test flakes.
	earliest := before.Add(-5 * time.Second)
	latest := after.Add(5 * time.Second)
	return t.After(earliest) && t.Before(latest)
}

func TestBucketDuplication(t *testing.T) {
	const bucketName = "prod-bucket"
	testForStorageBackends(t, func(t *testing.T, storage Storage) {
		err := storage.CreateBucket(bucketName, BucketAttrs{VersioningEnabled: false})
		if err != nil {
			t.Fatal(err)
		}

		err = storage.CreateBucket(bucketName, BucketAttrs{VersioningEnabled: true})
		if err == nil {
			t.Fatal("we were expecting a bucket duplication error")
		}
	})
}

// TestBucketListReportsAttrs ensures ListBuckets reports the same bucket
// attributes as GetBucket, rather than dropping the ones that live in the
// bucket metadata.
func TestBucketListReportsAttrs(t *testing.T) {
	const bucketName = "attrs-bucket"
	acl := []storage.ACLRule{{Entity: storage.AllUsers, Role: storage.RoleReader}}
	testForStorageBackends(t, func(t *testing.T, storageBackend Storage) {
		if err := storageBackend.CreateBucket(bucketName, BucketAttrs{DefaultEventBasedHold: true}); err != nil {
			t.Fatal(err)
		}
		if err := storageBackend.UpdateBucketACL(bucketName, acl); err != nil {
			t.Fatal(err)
		}

		fromGet, err := storageBackend.GetBucket(bucketName)
		if err != nil {
			t.Fatal(err)
		}
		buckets, err := storageBackend.ListBuckets()
		if err != nil {
			t.Fatal(err)
		}

		var fromList *Bucket
		for i, bucket := range buckets {
			if bucket.Name == bucketName {
				fromList = &buckets[i]
			}
		}
		if fromList == nil {
			t.Fatalf("bucket %s missing from ListBuckets", bucketName)
		}
		if !reflect.DeepEqual(fromList.ACL, fromGet.ACL) {
			t.Errorf("ListBuckets ACL differs from GetBucket:\nlist %+v\nget  %+v", fromList.ACL, fromGet.ACL)
		}
		if fromList.DefaultEventBasedHold != fromGet.DefaultEventBasedHold {
			t.Errorf("ListBuckets DefaultEventBasedHold differs from GetBucket:\nlist %v\nget  %v",
				fromList.DefaultEventBasedHold, fromGet.DefaultEventBasedHold)
		}
	})
}

type generationMatchCondition int64

func (c generationMatchCondition) ConditionsMet(activeGeneration int64) bool {
	return activeGeneration == int64(c)
}

func TestMoveObject(t *testing.T) {
	const bucketName = "move-bucket"
	content := []byte("moved payload")
	acl := []storage.ACLRule{{Entity: storage.AllUsers, Role: storage.RoleReader}}

	testForStorageBackends(t, func(t *testing.T, storageBackend Storage) {
		noError(t, storageBackend.CreateBucket(bucketName, BucketAttrs{}))

		src, err := storageBackend.CreateObject(Object{
			ObjectAttrs: ObjectAttrs{
				BucketName:  bucketName,
				Name:        "dir/source.txt",
				ContentType: "text/plain",
				Metadata:    map[string]string{"k": "v"},
				ACL:         acl,
			},
			Content: content,
		}.StreamingObject(), NoConditions{})
		noError(t, err)
		srcGen := src.Generation
		src.Close()

		// Non-existent bucket / source
		_, err = storageBackend.MoveObject("no-such-bucket", "dir/source.txt", "dest.txt", NoConditions{}, NoConditions{})
		if err != BucketNotFound {
			t.Fatalf("expected BucketNotFound, got %v", err)
		}
		_, err = storageBackend.MoveObject(bucketName, "no-such-object", "dest.txt", NoConditions{}, NoConditions{})
		if err != ObjectNotFound {
			t.Fatalf("expected ObjectNotFound, got %v", err)
		}

		// Failed source precondition leaves source untouched
		_, err = storageBackend.MoveObject(bucketName, "dir/source.txt", "nested/dest.txt", generationMatchCondition(srcGen+1), NoConditions{})
		if err != PreConditionFailed {
			t.Fatalf("expected PreConditionFailed on source, got %v", err)
		}

		// Successful move into a nested path
		res, err := storageBackend.MoveObject(bucketName, "dir/source.txt", "nested/dest.txt", generationMatchCondition(srcGen), generationMatchCondition(0))
		noError(t, err)
		defer res.Object.Close()

		if res.ReplacedDest != nil {
			t.Errorf("expected nil ReplacedDest, got %+v", res.ReplacedDest)
		}
		if res.Source.Name != "dir/source.txt" || res.Source.Generation != srcGen {
			t.Errorf("unexpected source attrs: %+v", res.Source)
		}
		if res.Object.Name != "nested/dest.txt" {
			t.Errorf("wrong destination name: want %q, got %q", "nested/dest.txt", res.Object.Name)
		}
		if res.Object.Generation <= srcGen {
			t.Errorf("expected new generation > %d, got %d", srcGen, res.Object.Generation)
		}
		if res.Object.ContentType != "text/plain" || res.Object.Metadata["k"] != "v" || !reflect.DeepEqual(res.Object.ACL, acl) {
			t.Errorf("metadata/ACL not preserved: %+v", res.Object.ObjectAttrs)
		}
		gotContent, err := io.ReadAll(res.Object.Content)
		noError(t, err)
		if !bytes.Equal(gotContent, content) {
			t.Errorf("wrong content: want %q, got %q", content, gotContent)
		}

		// Source no longer exists
		if _, err := storageBackend.GetObject(bucketName, "dir/source.txt"); err == nil {
			t.Error("expected source object to be deleted after move")
		}

		// Overwrite existing destination object
		other, err := storageBackend.CreateObject(Object{
			ObjectAttrs: ObjectAttrs{
				BucketName:  bucketName,
				Name:        "other.txt",
				ContentType: "application/octet-stream",
			},
			Content: []byte("replacement"),
		}.StreamingObject(), NoConditions{})
		noError(t, err)
		other.Close()

		// Precondition requiring destination absent must fail
		_, err = storageBackend.MoveObject(bucketName, "other.txt", "nested/dest.txt", NoConditions{}, generationMatchCondition(0))
		if err != PreConditionFailed {
			t.Fatalf("expected PreConditionFailed on destination, got %v", err)
		}

		// Unconditional move overwrites destination
		destGenBefore := res.Object.Generation
		res2, err := storageBackend.MoveObject(bucketName, "other.txt", "nested/dest.txt", NoConditions{}, NoConditions{})
		noError(t, err)
		defer res2.Object.Close()

		if res2.ReplacedDest == nil || res2.ReplacedDest.Generation != destGenBefore {
			t.Errorf("expected ReplacedDest with generation %d, got %+v", destGenBefore, res2.ReplacedDest)
		}
		if res2.Object.Generation <= destGenBefore {
			t.Errorf("expected new generation > %d, got %d", destGenBefore, res2.Object.Generation)
		}
		gotContent2, err := io.ReadAll(res2.Object.Content)
		noError(t, err)
		if !bytes.Equal(gotContent2, []byte("replacement")) {
			t.Errorf("wrong overwritten content: want %q, got %q", "replacement", gotContent2)
		}
		if _, err := storageBackend.GetObject(bucketName, "other.txt"); err == nil {
			t.Error("expected overwritten move source to be deleted")
		}
	})
}

func TestMoveObjectVersioning(t *testing.T) {
	storageBackend, err := NewStorageMemory(nil)
	noError(t, err)

	const bucketName = "versioned-move-bucket"
	noError(t, storageBackend.CreateBucket(bucketName, BucketAttrs{VersioningEnabled: true}))

	src, err := storageBackend.CreateObject(Object{
		ObjectAttrs: ObjectAttrs{BucketName: bucketName, Name: "src.txt"},
		Content:     []byte("src-v1"),
	}.StreamingObject(), NoConditions{})
	noError(t, err)
	srcGen := src.Generation
	src.Close()

	dst, err := storageBackend.CreateObject(Object{
		ObjectAttrs: ObjectAttrs{BucketName: bucketName, Name: "dst.txt"},
		Content:     []byte("dst-v1"),
	}.StreamingObject(), NoConditions{})
	noError(t, err)
	dstGen := dst.Generation
	dst.Close()

	res, err := storageBackend.MoveObject(bucketName, "src.txt", "dst.txt", NoConditions{}, NoConditions{})
	noError(t, err)
	defer res.Object.Close()

	// Live list should contain only dst.txt at the new generation
	live, err := storageBackend.ListObjects(bucketName, "", false)
	noError(t, err)
	if len(live) != 1 || live[0].Name != "dst.txt" || live[0].Generation != res.Object.Generation {
		t.Fatalf("unexpected live objects: %+v", live)
	}

	// Versioned list should include archived src.txt and archived dst.txt
	all, err := storageBackend.ListObjects(bucketName, "", true)
	noError(t, err)
	if len(all) != 3 {
		t.Fatalf("expected 3 object versions (1 live + 2 archived), got %d: %+v", len(all), all)
	}

	archivedSrc, err := storageBackend.GetObjectWithGeneration(bucketName, "src.txt", srcGen)
	noError(t, err)
	archivedSrc.Close()

	archivedDst, err := storageBackend.GetObjectWithGeneration(bucketName, "dst.txt", dstGen)
	noError(t, err)
	archivedDst.Close()
}

func compareStreamingObjects(o1, o2 StreamingObject) error {
	if o1.BucketName != o2.BucketName {
		return fmt.Errorf("bucket name differs:\nmain %q\narg  %q", o1.BucketName, o2.BucketName)
	}
	if o1.Name != o2.Name {
		return fmt.Errorf("wrong object name:\nmain %q\narg  %q", o1.Name, o2.Name)
	}
	if o1.ContentType != o2.ContentType {
		return fmt.Errorf("wrong object contenttype:\nmain %q\narg  %q", o1.ContentType, o2.ContentType)
	}
	if o1.Crc32c != o2.Crc32c {
		return fmt.Errorf("wrong crc:\nmain %q\narg  %q", o1.Crc32c, o2.Crc32c)
	}
	if o1.Md5Hash != o2.Md5Hash {
		return fmt.Errorf("wrong md5:\nmain %q\narg  %q", o1.Md5Hash, o2.Md5Hash)
	}
	if o1.Generation != 0 && o2.Generation != 0 && o1.Generation != o2.Generation {
		return fmt.Errorf("generations different from 0, but not equal:\nmain %#v\narg  %#v", o1.Generation, o2.Generation)
	}
	content1, err := io.ReadAll(o1.Content)
	if err != nil {
		return fmt.Errorf("count not read content from o1: %w", err)
	}
	content2, err := io.ReadAll(o2.Content)
	if err != nil {
		return fmt.Errorf("count not read content from o2: %w", err)
	}
	if !bytes.Equal(content1, content2) {
		return fmt.Errorf("wrong object content:\nmain %q\narg  %q", content1, content2)
	}
	return nil
}
