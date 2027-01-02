package fakestorage

import (
	"encoding/json"
	"io"
	"net/http"
	"reflect"
	"sort"
	"testing"
)

func getJSONResponse(t *testing.T, server *Server, path string) (int, map[string]any) {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, server.URL()+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := server.HTTPClient().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(body, &decoded); err != nil {
		t.Fatalf("invalid JSON response %q: %v", body, err)
	}
	return resp.StatusCode, decoded
}

func TestJSONFieldsSelection(t *testing.T) {
	t.Parallel()
	opts := Options{
		InitialObjects: []Object{
			{
				ObjectAttrs: ObjectAttrs{
					BucketName: "some-bucket",
					Name:       "img/brand.jpg",
				},
				Content: []byte("brand"),
			},
			{
				ObjectAttrs: ObjectAttrs{
					BucketName: "some-bucket",
					Name:       "img/nested/icon.png",
				},
				Content: []byte("icon"),
			},
			{
				ObjectAttrs: ObjectAttrs{
					BucketName: "some-bucket",
					Name:       "files/txt/text-01.txt",
				},
				Content: []byte("text"),
			},
		},
	}
	server, err := NewServerWithOptions(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Stop()
	server.CreateBucketWithOpts(CreateBucketOpts{Name: "empty-bucket"})

	const listPath = "/storage/v1/b/some-bucket/o?prefix=img/&delimiter=/"

	t.Run("prefixes only", func(t *testing.T) {
		status, body := getJSONResponse(t, server, listPath+"&fields=prefixes")
		if status != http.StatusOK {
			t.Fatalf("want status 200, got %d: %v", status, body)
		}
		want := map[string]any{"prefixes": []any{"img/nested/"}}
		if !reflect.DeepEqual(body, want) {
			t.Errorf("want %#v, got %#v", want, body)
		}
	})

	t.Run("items name only", func(t *testing.T) {
		status, body := getJSONResponse(t, server, listPath+"&fields=items(name)")
		if status != http.StatusOK {
			t.Fatalf("want status 200, got %d: %v", status, body)
		}
		items, ok := body["items"].([]any)
		if !ok || len(items) != 1 {
			t.Fatalf("want one item, got %#v", body)
		}
		if len(body) != 1 {
			t.Errorf("want only items in response, got %#v", body)
		}
		item, ok := items[0].(map[string]any)
		if !ok {
			t.Fatalf("want object item, got %#v", items[0])
		}
		want := map[string]any{"name": "img/brand.jpg"}
		if !reflect.DeepEqual(item, want) {
			t.Errorf("want %#v, got %#v", want, item)
		}
	})

	t.Run("items with multiple fields", func(t *testing.T) {
		status, body := getJSONResponse(t, server, listPath+"&fields=items(name,size)")
		if status != http.StatusOK {
			t.Fatalf("want status 200, got %d: %v", status, body)
		}
		items, ok := body["items"].([]any)
		if !ok || len(items) != 1 {
			t.Fatalf("want one item, got %#v", body)
		}
		item, ok := items[0].(map[string]any)
		if !ok {
			t.Fatalf("want object item, got %#v", items[0])
		}
		if item["name"] != "img/brand.jpg" || item["size"] != "5" {
			t.Errorf("unexpected item: %#v", item)
		}
		if len(item) != 2 {
			t.Errorf("want only name and size, got %#v", item)
		}
	})

	t.Run("merged selectors and wildcard", func(t *testing.T) {
		status, body := getJSONResponse(t, server, listPath+"&fields=items(name),items(name),*")
		if status != http.StatusOK {
			t.Fatalf("want status 200, got %d: %v", status, body)
		}
		_, baseline := getJSONResponse(t, server, listPath)
		if !reflect.DeepEqual(body, baseline) {
			t.Errorf("wildcard should return full response\nwant %#v\ngot  %#v", baseline, body)
		}
	})

	t.Run("single object fields", func(t *testing.T) {
		status, body := getJSONResponse(t, server, "/storage/v1/b/some-bucket/o/files/txt/text-01.txt?fields=name,size")
		if status != http.StatusOK {
			t.Fatalf("want status 200, got %d: %v", status, body)
		}
		want := map[string]any{"name": "files/txt/text-01.txt", "size": "4"}
		if !reflect.DeepEqual(body, want) {
			t.Errorf("want %#v, got %#v", want, body)
		}
	})

	t.Run("bucket list items name", func(t *testing.T) {
		status, body := getJSONResponse(t, server, "/storage/v1/b?fields=items(name)")
		if status != http.StatusOK {
			t.Fatalf("want status 200, got %d: %v", status, body)
		}
		items, ok := body["items"].([]any)
		if !ok {
			t.Fatalf("want items list, got %#v", body)
		}
		var names []string
		for _, raw := range items {
			item := raw.(map[string]any)
			if len(item) != 1 {
				t.Errorf("want only name in bucket item, got %#v", item)
			}
			names = append(names, item["name"].(string))
		}
		sort.Strings(names)
		if !reflect.DeepEqual(names, []string{"empty-bucket", "some-bucket"}) {
			t.Errorf("unexpected bucket names: %#v", names)
		}
	})

	t.Run("unknown field", func(t *testing.T) {
		status, body := getJSONResponse(t, server, listPath+"&fields=FOOBARR")
		if status != http.StatusBadRequest {
			t.Fatalf("want status 400, got %d: %v", status, body)
		}
		errObj, ok := body["error"].(map[string]any)
		if !ok {
			t.Fatalf("want error object, got %#v", body)
		}
		if errObj["message"] != "Invalid field selection FOOBARR" {
			t.Errorf("unexpected error message: %#v", errObj)
		}
	})

	t.Run("unknown nested field", func(t *testing.T) {
		status, body := getJSONResponse(t, server, listPath+"&fields=items(FOOBARR)")
		if status != http.StatusBadRequest {
			t.Fatalf("want status 400, got %d: %v", status, body)
		}
	})

	t.Run("empty bucket rejects unknown nested field", func(t *testing.T) {
		for _, fields := range []string{"items(FOOBARR)", "items,items(FOOBARR)"} {
			status, body := getJSONResponse(t, server, "/storage/v1/b/empty-bucket/o?fields="+fields)
			if status != http.StatusBadRequest {
				t.Errorf("fields %q: want status 400, got %d: %v", fields, status, body)
			}
		}
	})

	t.Run("non-empty list rejects unknown field behind whole-field selector", func(t *testing.T) {
		status, body := getJSONResponse(t, server, listPath+"&fields=items,items(FOOBARR)")
		if status != http.StatusBadRequest {
			t.Fatalf("want status 400, got %d: %v", status, body)
		}
	})

	t.Run("path separators and nested wildcard", func(t *testing.T) {
		for _, fields := range []string{"items/name", "items.name"} {
			status, body := getJSONResponse(t, server, listPath+"&fields="+fields)
			if status != http.StatusOK {
				t.Errorf("fields %q: want status 200, got %d: %v", fields, status, body)
			}
			items, ok := body["items"].([]any)
			if !ok || len(items) != 1 {
				t.Errorf("fields %q: want one item, got %#v", fields, body)
				continue
			}
			item := items[0].(map[string]any)
			if len(item) != 1 || item["name"] != "img/brand.jpg" {
				t.Errorf("fields %q: unexpected item %#v", fields, item)
			}
		}
		status, body := getJSONResponse(t, server, listPath+"&fields=items(*)")
		if status != http.StatusOK {
			t.Fatalf("fields items(*): want status 200, got %d: %v", status, body)
		}
		_, baseline := getJSONResponse(t, server, listPath)
		if !reflect.DeepEqual(body["items"], baseline["items"]) {
			t.Errorf("items(*) should return full items\nwant %#v\ngot  %#v", baseline["items"], body["items"])
		}
	})

	t.Run("nil slice rejects unknown nested field", func(t *testing.T) {
		for _, path := range []string{
			"/storage/v1/b/empty-bucket/o?fields=prefixes(FOOBARR)",
			"/storage/v1/b/some-bucket/o/files/txt/text-01.txt?projection=noacl&fields=acl(FOOBARR)",
		} {
			status, body := getJSONResponse(t, server, path)
			if status != http.StatusBadRequest {
				t.Errorf("%s: want status 400, got %d: %v", path, status, body)
			}
		}
	})

	t.Run("nil struct pointer rejects unknown nested field", func(t *testing.T) {
		status, body := getJSONResponse(t, server, "/storage/v1/b/some-bucket/o/files/txt/text-01.txt?fields=retention(FOOBARR)")
		if status != http.StatusBadRequest {
			t.Fatalf("want status 400, got %d: %v", status, body)
		}
	})

	t.Run("trailing comma is rejected", func(t *testing.T) {
		for _, fields := range []string{"name,", "items(name,)"} {
			status, body := getJSONResponse(t, server, listPath+"&fields="+fields)
			if status != http.StatusBadRequest {
				t.Errorf("fields %q: want status 400, got %d: %v", fields, status, body)
			}
		}
	})

	t.Run("invalid syntax", func(t *testing.T) {
		for _, fields := range []string{"items(", "items()", "items(name", "items(,name)", ","} {
			status, body := getJSONResponse(t, server, listPath+"&fields="+fields)
			if status != http.StatusBadRequest {
				t.Errorf("fields %q: want status 400, got %d: %v", fields, status, body)
			}
		}
	})
}
