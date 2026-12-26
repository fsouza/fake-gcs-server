// Copyright 2017 Francisco Souza. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package fakestorage

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"cloud.google.com/go/storage"
	"github.com/fsouza/fake-gcs-server/internal/backend"
	"github.com/gorilla/mux"
)

// https://cloud.google.com/storage/docs/buckets#naming
const (
	minBucketNameLength      = 3
	maxBucketNameLength      = 222
	maxBucketComponentLength = 63
)

// Each of the components that dots separate has to match.
var (
	bucketComponentRegexp = regexp.MustCompile(`^[a-z0-9]([a-z0-9_-]*[a-z0-9])?$`)
	numberRegexp          = regexp.MustCompile(`^[0-9]+$`)
)

// CreateBucket creates a bucket inside the server, so any API calls that
// require the bucket name will recognize this bucket.
//
// If the bucket already exists, this method does nothing.
//
// Deprecated: use CreateBucketWithOpts.
func (s *Server) CreateBucket(name string) {
	err := s.backend.CreateBucket(name, backend.BucketAttrs{VersioningEnabled: false, DefaultEventBasedHold: false})
	if err != nil {
		panic(err)
	}
}

func (s *Server) updateBucket(r *http.Request) jsonResponse {
	bucketName := unescapeMuxVars(mux.Vars(r))["bucketName"]
	attrsToUpdate, err := getBucketAttrsToUpdate(r.Body)
	if err != nil {
		return jsonResponse{errorMessage: err.Error(), status: http.StatusBadRequest}
	}
	err = s.backend.UpdateBucket(bucketName, attrsToUpdate)
	if err == backend.BucketNotFound {
		return jsonResponse{status: http.StatusNotFound}
	}
	if err != nil {
		return jsonResponse{errorMessage: err.Error(), status: http.StatusInternalServerError}
	}
	bucket, err := s.backend.GetBucket(bucketName)
	if err != nil {
		return jsonResponse{errorMessage: err.Error(), status: http.StatusInternalServerError}
	}
	return jsonResponse{data: newBucketResponse(bucket, s.options.BucketsLocation, s.externalURL)}
}

func getBucketAttrsToUpdate(body io.ReadCloser) (backend.BucketAttrs, error) {
	var data struct {
		DefaultEventBasedHold bool             `json:"defaultEventBasedHold,omitempty"`
		Versioning            bucketVersioning `json:"versioning,omitempty"`
	}
	err := json.NewDecoder(body).Decode(&data)
	if err != nil {
		return backend.BucketAttrs{}, err
	}
	attrsToUpdate := backend.BucketAttrs{
		DefaultEventBasedHold: data.DefaultEventBasedHold,
		VersioningEnabled:     data.Versioning.Enabled,
	}
	return attrsToUpdate, nil
}

// CreateBucketOpts defines the properties of a bucket you can create with
// CreateBucketWithOpts.
type CreateBucketOpts struct {
	Name                  string
	VersioningEnabled     bool
	DefaultEventBasedHold bool
}

// CreateBucketWithOpts creates a bucket inside the server, so any API calls that
// require the bucket name will recognize this bucket. Use CreateBucketOpts to
// customize the options for this bucket
//
// If the underlying backend returns an error, this method panics.
func (s *Server) CreateBucketWithOpts(opts CreateBucketOpts) {
	err := s.backend.CreateBucket(opts.Name, backend.BucketAttrs{VersioningEnabled: opts.VersioningEnabled, DefaultEventBasedHold: opts.DefaultEventBasedHold})
	if err != nil {
		panic(err)
	}
}

// bucketACLFromRequest resolves the ACL a bucket is created with. The
// predefinedAcl query parameter and an explicit acl list are mutually
// exclusive, as they are in the real API.
func bucketACLFromRequest(predefinedACL string, acl []aclRule) ([]storage.ACLRule, error) {
	if predefinedACL != "" && len(acl) > 0 {
		return nil, errors.New("cannot provide both predefinedAcl and acl")
	}
	if predefinedACL != "" {
		return predefinedBucketACL(predefinedACL)
	}
	rules := make([]storage.ACLRule, 0, len(acl))
	for _, rule := range acl {
		rules = append(rules, storage.ACLRule(rule))
	}
	return rules, nil
}

// predefinedBucketACL expands the predefined ACLs buckets.insert accepts.
// Only the entries naming a public or authenticated scope are represented;
// the project-scoped roles the real API adds have no meaning here, since the
// emulator does not model projects.
func predefinedBucketACL(predefinedACL string) ([]storage.ACLRule, error) {
	switch predefinedACL {
	case "publicRead":
		return []storage.ACLRule{{Entity: "allUsers", Role: "READER"}}, nil
	case "publicReadWrite":
		return []storage.ACLRule{{Entity: "allUsers", Role: "WRITER"}}, nil
	case "authenticatedRead":
		return []storage.ACLRule{{Entity: "allAuthenticatedUsers", Role: "READER"}}, nil
	case "private", "projectPrivate":
		return nil, nil
	default:
		return nil, fmt.Errorf("invalid predefinedAcl: %q", predefinedACL)
	}
}

func (s *Server) createBucketByPost(r *http.Request) jsonResponse {
	// Minimal version of Bucket from google.golang.org/api/storage/v1

	var data struct {
		Name                  string            `json:"name,omitempty"`
		Versioning            *bucketVersioning `json:"versioning,omitempty"`
		DefaultEventBasedHold bool              `json:"defaultEventBasedHold,omitempty"`
		ACL                   []aclRule         `json:"acl,omitempty"`
	}

	// Read the bucket props from the request body JSON
	decoder := json.NewDecoder(r.Body)
	if err := decoder.Decode(&data); err != nil {
		return jsonResponse{errorMessage: err.Error(), status: http.StatusBadRequest}
	}
	name := data.Name
	versioning := false
	if data.Versioning != nil {
		versioning = data.Versioning.Enabled
	}
	defaultEventBasedHold := data.DefaultEventBasedHold
	if err := validateBucketName(name); err != nil {
		return jsonResponse{errorMessage: err.Error(), status: http.StatusBadRequest}
	}

	acl, err := bucketACLFromRequest(r.URL.Query().Get("predefinedAcl"), data.ACL)
	if err != nil {
		return jsonResponse{errorMessage: err.Error(), status: http.StatusBadRequest}
	}

	_, err = s.backend.GetBucket(name)
	if err == nil {
		return jsonResponse{
			errorMessage: fmt.Sprintf(
				"A Cloud Storage bucket named '%s' already exists. "+
					"Try another name. Bucket names must be globally unique "+
					"across all Google Cloud projects, including those "+
					"outside of your organization.", name),
			status: http.StatusConflict,
		}
	}

	// Create the named bucket
	if err := s.backend.CreateBucket(name, backend.BucketAttrs{VersioningEnabled: versioning, DefaultEventBasedHold: defaultEventBasedHold, ACL: acl}); err != nil {
		return jsonResponse{errorMessage: err.Error()}
	}

	// Return the created bucket:
	bucket, err := s.backend.GetBucket(name)
	if err != nil {
		return jsonResponse{errorMessage: err.Error()}
	}
	return jsonResponse{data: newBucketResponse(bucket, s.options.BucketsLocation, s.externalURL)}
}

func (s *Server) listBuckets(r *http.Request) jsonResponse {
	var maxResults int
	var err error
	if maxResultsStr := r.URL.Query().Get("maxResults"); maxResultsStr != "" {
		maxResults, err = strconv.Atoi(maxResultsStr)
		if err != nil || maxResults < 0 {
			return jsonResponse{
				status:       http.StatusBadRequest,
				errorMessage: fmt.Sprintf("invalid value for maxResults: %q", maxResultsStr),
			}
		}
	}
	buckets, err := s.backend.ListBuckets()
	if err != nil {
		return jsonResponse{errorMessage: err.Error()}
	}
	slices.SortFunc(buckets, func(left, right backend.Bucket) int {
		return strings.Compare(left.Name, right.Name)
	})
	prefix := r.URL.Query().Get("prefix")
	// The page token names the first bucket of the requested page, as the
	// object listing's tokens do.
	pageToken := r.URL.Query().Get("pageToken")
	var respBuckets []backend.Bucket
	for _, bucket := range buckets {
		if !strings.HasPrefix(bucket.Name, prefix) {
			continue
		}
		if pageToken != "" && bucket.Name < pageToken {
			continue
		}
		respBuckets = append(respBuckets, bucket)
	}
	nextPageToken := ""
	if maxResults > 0 && len(respBuckets) > maxResults {
		nextPageToken = respBuckets[maxResults].Name
		respBuckets = respBuckets[:maxResults]
	}
	return jsonResponse{data: newListBucketsResponse(respBuckets, s.options.BucketsLocation, s.externalURL, nextPageToken)}
}

func (s *Server) getBucket(r *http.Request) jsonResponse {
	bucketName := unescapeMuxVars(mux.Vars(r))["bucketName"]
	bucket, err := s.backend.GetBucket(bucketName)
	if err != nil {
		return jsonResponse{status: http.StatusNotFound}
	}
	return jsonResponse{data: newBucketResponse(bucket, s.options.BucketsLocation, s.externalURL)}
}

func (s *Server) getBucketStorageLayout(r *http.Request) jsonResponse {
	bucketName := unescapeMuxVars(mux.Vars(r))["bucketName"]
	_, err := s.backend.GetBucket(bucketName)
	if err != nil {
		return jsonResponse{status: http.StatusNotFound}
	}
	return jsonResponse{data: newBucketStorageLayoutResponse(bucketName, s.options.BucketsLocation)}
}

func (s *Server) deleteBucket(r *http.Request) jsonResponse {
	bucketName := unescapeMuxVars(mux.Vars(r))["bucketName"]
	err := s.backend.DeleteBucket(bucketName)
	if err == backend.BucketNotFound {
		return jsonResponse{status: http.StatusNotFound}
	}
	if err == backend.BucketNotEmpty {
		return jsonResponse{status: http.StatusPreconditionFailed, errorMessage: err.Error()}
	}
	if err != nil {
		return jsonResponse{status: http.StatusInternalServerError, errorMessage: err.Error()}
	}
	s.notificationRegistry.DeleteBucket(bucketName)
	return jsonResponse{}
}

func validateBucketName(bucketName string) error {
	if len(bucketName) < minBucketNameLength || len(bucketName) > maxBucketNameLength {
		return fmt.Errorf("invalid bucket name: must have %d to %d characters", minBucketNameLength, maxBucketNameLength)
	}
	components := strings.Split(bucketName, ".")
	for _, component := range components {
		if !bucketComponentRegexp.MatchString(component) {
			return errors.New("invalid bucket name")
		}
		if len(component) > maxBucketComponentLength {
			return fmt.Errorf("invalid bucket name: more than %d characters without a dot", maxBucketComponentLength)
		}
	}
	// A name with dots is a domain name, whose last component is never a
	// number. This covers IP addresses too.
	if len(components) > 1 && numberRegexp.MatchString(components[len(components)-1]) {
		return errors.New("invalid bucket name: contains a dot but is not a domain name")
	}
	if strings.HasPrefix(bucketName, "goog") || strings.Contains(bucketName, "google") || strings.Contains(bucketName, "g00gle") {
		return errors.New("invalid bucket name: use of this name is restricted")
	}
	return nil
}

func (s *Server) listBucketACL(r *http.Request) jsonResponse {
	bucketName := unescapeMuxVars(mux.Vars(r))["bucketName"]
	bucket, err := s.backend.GetBucket(bucketName)
	if err != nil {
		return jsonResponse{status: http.StatusNotFound}
	}
	return jsonResponse{data: newBucketACLListResponse(bucket)}
}

func (s *Server) setBucketACL(r *http.Request) jsonResponse {
	vars := unescapeMuxVars(mux.Vars(r))
	bucketName := vars["bucketName"]
	bucket, err := s.backend.GetBucket(bucketName)
	if err != nil {
		return jsonResponse{status: http.StatusNotFound}
	}

	var data struct {
		Entity string
		Role   string
	}
	if err := json.NewDecoder(r.Body).Decode(&data); err != nil {
		return jsonResponse{status: http.StatusBadRequest, errorMessage: err.Error()}
	}
	// The entity may also be supplied as a path variable (PUT .../acl/{entity}).
	if entity := vars["entity"]; entity != "" {
		data.Entity = entity
	}

	rule := storage.ACLRule{
		Entity: storage.ACLEntity(data.Entity),
		Role:   storage.ACLRole(data.Role),
	}
	acl := make([]storage.ACLRule, 0, len(bucket.ACL)+1)
	for _, existing := range bucket.ACL {
		if existing.Entity != rule.Entity {
			acl = append(acl, existing)
		}
	}
	acl = append(acl, rule)
	if err := s.backend.UpdateBucketACL(bucketName, acl); err != nil {
		return errToJsonResponse(err)
	}
	return jsonResponse{data: newBucketAccessControl(bucketName, rule)}
}

func (s *Server) getBucketACL(r *http.Request) jsonResponse {
	vars := unescapeMuxVars(mux.Vars(r))
	bucket, err := s.backend.GetBucket(vars["bucketName"])
	if err != nil {
		return jsonResponse{status: http.StatusNotFound}
	}
	entity := vars["entity"]
	for _, rule := range bucket.ACL {
		if string(rule.Entity) == entity {
			return jsonResponse{data: newBucketAccessControl(bucket.Name, rule)}
		}
	}
	return jsonResponse{status: http.StatusNotFound}
}

func (s *Server) deleteBucketACL(r *http.Request) jsonResponse {
	vars := unescapeMuxVars(mux.Vars(r))
	bucketName := vars["bucketName"]
	bucket, err := s.backend.GetBucket(bucketName)
	if err != nil {
		return jsonResponse{status: http.StatusNotFound}
	}
	entity := vars["entity"]
	var acl []storage.ACLRule
	for _, rule := range bucket.ACL {
		if string(rule.Entity) != entity {
			acl = append(acl, rule)
		}
	}
	if err := s.backend.UpdateBucketACL(bucketName, acl); err != nil {
		return errToJsonResponse(err)
	}
	return jsonResponse{status: http.StatusOK}
}
