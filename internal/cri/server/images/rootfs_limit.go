/*
   Copyright The containerd Authors.

   Licensed under the Apache License, Version 2.0 (the "License");
   you may not use this file except in compliance with the License.
   You may obtain a copy of the License at

       http://www.apache.org/licenses/LICENSE-2.0

   Unless required by applicable law or agreed to in writing, software
   distributed under the License is distributed on an "AS IS" BASIS,
   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
   See the License for the specific language governing permissions and
   limitations under the License.
*/

package images

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"

	"github.com/containerd/errdefs"
	"github.com/containerd/platforms"
	imagespec "github.com/opencontainers/image-spec/specs-go/v1"

	"github.com/containerd/containerd/v2/core/content"
	containerdimages "github.com/containerd/containerd/v2/core/images"
	"github.com/containerd/containerd/v2/core/remotes"
	criconfig "github.com/containerd/containerd/v2/internal/cri/config"
)

// A rootfs limit is the size of the disk a container gets: it holds the image
// as it is distributed (the sizes of the layers in the manifest of the
// platform, compressed) and what the container writes. The limit of a
// container is an annotation of its pod, "<prefix>/<container name>", in
// bytes. The feature is off while the prefix is empty.

// maxManifestSize bounds what is read of a manifest or an index before an
// image is pulled. Registries limit manifests to 4 MiB.
const maxManifestSize = 16 << 20

// RootfsLimitEnabled tells whether containers have a rootfs limit.
func RootfsLimitEnabled(cfg criconfig.ImageConfig) bool {
	return cfg.RootfsLimitAnnotationPrefix != ""
}

func rootfsLimitKey(cfg criconfig.ImageConfig, container string) string {
	return strings.TrimSuffix(cfg.RootfsLimitAnnotationPrefix, "/") + "/" + container
}

func parseRootfsLimit(key, value string) (int64, error) {
	limit, err := strconv.ParseInt(value, 10, 64)
	if err != nil || limit <= 0 {
		return 0, fmt.Errorf("annotation %s=%q is not a positive number of bytes: %w", key, value, errdefs.ErrInvalidArgument)
	}
	return limit, nil
}

// ContainerRootfsLimit returns the rootfs limit of a container from the
// annotations of its pod, or the default one when it has none.
func ContainerRootfsLimit(cfg criconfig.ImageConfig, podAnnotations map[string]string, container string) (int64, error) {
	key := rootfsLimitKey(cfg, container)
	if value, ok := podAnnotations[key]; ok {
		return parseRootfsLimit(key, value)
	}
	return cfg.RootfsLimitDefault, nil
}

// PodRootfsLimit returns the largest rootfs limit among the containers of a
// pod. An image is pulled for a pod, not for a container, so an image that
// does not fit this limit fits no container of the pod. A pod gives a limit
// either to each of its containers or to none, and with none the default one
// applies.
func PodRootfsLimit(cfg criconfig.ImageConfig, podAnnotations map[string]string) (int64, error) {
	var (
		prefix = strings.TrimSuffix(cfg.RootfsLimitAnnotationPrefix, "/") + "/"
		limit  int64
	)
	for key, value := range podAnnotations {
		if !strings.HasPrefix(key, prefix) {
			continue
		}
		l, err := parseRootfsLimit(key, value)
		if err != nil {
			return 0, err
		}
		limit = max(limit, l)
	}
	if limit == 0 {
		return cfg.RootfsLimitDefault, nil
	}
	return limit, nil
}

// LayersSize returns the size of an image as it is distributed: the sum of
// the sizes its manifest gives for its layers. A layer without a size makes
// the sum meaningless, and even an empty layer has one when compressed.
func LayersSize(manifest imagespec.Manifest) (int64, error) {
	var total int64
	for i, layer := range manifest.Layers {
		if layer.Size <= 0 {
			return 0, fmt.Errorf("layer %d (%s) of the image has no valid size (%d): %w", i, layer.Digest, layer.Size, errdefs.ErrInvalidArgument)
		}
		if layer.Size > math.MaxInt64-total {
			return 0, fmt.Errorf("the sizes of the layers of the image overflow: %w", errdefs.ErrInvalidArgument)
		}
		total += layer.Size
	}
	return total, nil
}

// formatSize writes a size with one decimal, in GiB from 1 GiB on and in MiB
// below, where a GiB with one decimal says nothing.
func formatSize(n int64) (string, string) {
	if n < 1<<30 {
		return strconv.FormatFloat(float64(n)/(1<<20), 'f', 1, 64), "Mi"
	}
	return strconv.FormatFloat(float64(n)/(1<<30), 'f', 1, 64), "Gi"
}

// formatLimit writes a limit the way it is set: without a decimal it does not
// need.
func formatLimit(limit int64) string {
	value, unit := formatSize(limit)
	return strings.TrimSuffix(value, ".0") + unit
}

// limitFor returns the smallest limit, in whole units, that leaves an image
// of the size something to write.
func limitFor(imageSize int64) string {
	if imageSize < 1<<30-1<<20 {
		return strconv.FormatInt(imageSize>>20+1, 10) + "Mi"
	}
	return strconv.FormatInt(imageSize>>30+1, 10) + "Gi"
}

// WritableSize returns what is left of a rootfs limit for the container to
// write once the image is taken out of it. An image that leaves nothing is an
// error, with action being what could not be done with the image.
func WritableSize(action string, limit, imageSize int64) (int64, error) {
	if imageSize >= limit {
		value, unit := formatSize(imageSize)
		return 0, fmt.Errorf("The image could not be %s: it is %s %sB compressed, and the container's ephemeral-storage limit of %s holds the image and what the container writes. Set a limit of %s or more: %w", //nolint:revive,staticcheck // shown to the user as it is
			action, value, unit, formatLimit(limit), limitFor(imageSize), errdefs.ErrFailedPrecondition)
	}
	return limit - imageSize, nil
}

// fetchProvider reads manifests, indexes and image configs from a registry.
type fetchProvider struct {
	fetcher remotes.Fetcher
}

type bytesReaderAt struct {
	*bytes.Reader
}

func (bytesReaderAt) Close() error { return nil }

func (p fetchProvider) ReaderAt(ctx context.Context, desc imagespec.Descriptor) (content.ReaderAt, error) {
	if desc.Size < 0 || desc.Size > maxManifestSize {
		return nil, fmt.Errorf("%s is %d bytes, more than is read before an image is pulled: %w", desc.Digest, desc.Size, errdefs.ErrInvalidArgument)
	}
	rc, err := p.fetcher.Fetch(ctx, desc)
	if err != nil {
		return nil, err
	}
	defer rc.Close()
	b, err := io.ReadAll(io.LimitReader(rc, maxManifestSize+1))
	if err != nil {
		return nil, err
	}
	if len(b) > maxManifestSize {
		return nil, fmt.Errorf("%s is more than %d bytes: %w", desc.Digest, maxManifestSize, errdefs.ErrInvalidArgument)
	}
	if desc.Digest != "" {
		if err := desc.Digest.Validate(); err != nil {
			return nil, err
		}
		if got := desc.Digest.Algorithm().FromBytes(b); got != desc.Digest {
			return nil, fmt.Errorf("%s was served as %s: %w", desc.Digest, got, errdefs.ErrInvalidArgument)
		}
	}
	return bytesReaderAt{bytes.NewReader(b)}, nil
}

// remoteLayersSize returns the size of an image in its registry, for the
// platform it would be pulled for, having read no more than its manifest.
func remoteLayersSize(ctx context.Context, resolver remotes.Resolver, ref string, platform platforms.MatchComparer) (int64, error) {
	name, desc, err := resolver.Resolve(ctx, ref)
	if err != nil {
		return 0, fmt.Errorf("failed to resolve reference %q: %w", ref, err)
	}
	fetcher, err := resolver.Fetcher(ctx, name)
	if err != nil {
		return 0, fmt.Errorf("failed to get fetcher for %q: %w", name, err)
	}
	manifest, err := containerdimages.Manifest(ctx, fetchProvider{fetcher}, desc, platform)
	if err != nil {
		return 0, fmt.Errorf("failed to read the manifest of %q: %w", ref, err)
	}
	return LayersSize(manifest)
}

// checkPullFitsRootfsLimit refuses an image that leaves the containers of the
// pod it is pulled for nothing to write, before any of its layers is fetched.
// The image a container is created from is checked again, against the limit
// of that container: it may have been pulled for another pod, or have changed
// in its registry since.
func (c *CRIImageService) checkPullFitsRootfsLimit(ctx context.Context, resolver remotes.Resolver, ref string, platform platforms.MatchComparer, podAnnotations map[string]string) error {
	limit, err := PodRootfsLimit(c.config, podAnnotations)
	if err != nil {
		return err
	}
	size, err := remoteLayersSize(ctx, resolver, ref, platform)
	if err != nil {
		return err
	}
	_, err = WritableSize("pulled", limit, size)
	return err
}
