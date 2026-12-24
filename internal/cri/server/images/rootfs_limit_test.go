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
	"encoding/json"
	"io"
	"testing"

	"github.com/containerd/errdefs"
	"github.com/containerd/platforms"
	"github.com/opencontainers/go-digest"
	imagespec "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/containerd/containerd/v2/core/remotes"
	criconfig "github.com/containerd/containerd/v2/internal/cri/config"
)

const testGiB = int64(1) << 30

func rootfsLimitConfig() criconfig.ImageConfig {
	return criconfig.ImageConfig{
		RootfsLimitAnnotationPrefix: "rootfs-limit.example.com",
		RootfsLimitDefault:          10 * testGiB,
	}
}

func TestRootfsLimitEnabled(t *testing.T) {
	assert.False(t, RootfsLimitEnabled(criconfig.ImageConfig{RootfsLimitDefault: 10 * testGiB}))
	assert.True(t, RootfsLimitEnabled(rootfsLimitConfig()))
}

func TestContainerRootfsLimit(t *testing.T) {
	cfg := rootfsLimitConfig()
	annotations := map[string]string{
		"rootfs-limit.example.com/app":     "2147483648",
		"rootfs-limit.example.com/sidecar": "1073741824",
		"rootfs-limit.example.com/broken":  "2Gi",
		"rootfs-limit.example.com/zero":    "0",
		"other.example.com/app":            "1",
	}

	limit, err := ContainerRootfsLimit(cfg, annotations, "app")
	require.NoError(t, err)
	assert.Equal(t, 2*testGiB, limit)

	limit, err = ContainerRootfsLimit(cfg, annotations, "sidecar")
	require.NoError(t, err)
	assert.Equal(t, testGiB, limit)

	// A container the pod gives no limit has the default one.
	limit, err = ContainerRootfsLimit(cfg, annotations, "init")
	require.NoError(t, err)
	assert.Equal(t, 10*testGiB, limit)

	// A limit that cannot be read is an error, not the default one.
	for _, name := range []string{"broken", "zero"} {
		_, err = ContainerRootfsLimit(cfg, annotations, name)
		assert.ErrorIs(t, err, errdefs.ErrInvalidArgument, name)
	}

	// A prefix written with its slash is the same prefix.
	cfg.RootfsLimitAnnotationPrefix = "rootfs-limit.example.com/"
	limit, err = ContainerRootfsLimit(cfg, annotations, "app")
	require.NoError(t, err)
	assert.Equal(t, 2*testGiB, limit)
}

func TestPodRootfsLimit(t *testing.T) {
	cfg := rootfsLimitConfig()

	limit, err := PodRootfsLimit(cfg, map[string]string{
		"rootfs-limit.example.com/app":     "1073741824",
		"rootfs-limit.example.com/sidecar": "3221225472",
		"other.example.com/app":            "99999999999999",
		// Not under the prefix: the prefix ends at its slash.
		"rootfs-limit.example.com.evil/app": "99999999999999",
	})
	require.NoError(t, err)
	assert.Equal(t, 3*testGiB, limit)

	for _, annotations := range []map[string]string{nil, {"other.example.com/app": "1"}} {
		limit, err = PodRootfsLimit(cfg, annotations)
		require.NoError(t, err)
		assert.Equal(t, 10*testGiB, limit)
	}

	_, err = PodRootfsLimit(cfg, map[string]string{
		"rootfs-limit.example.com/app":     "1073741824",
		"rootfs-limit.example.com/sidecar": "-1",
	})
	assert.ErrorIs(t, err, errdefs.ErrInvalidArgument)
}

func TestLayersSize(t *testing.T) {
	layer := func(size int64) imagespec.Descriptor {
		return imagespec.Descriptor{MediaType: imagespec.MediaTypeImageLayerGzip, Size: size}
	}

	size, err := LayersSize(imagespec.Manifest{
		// The config is not part of the size.
		Config: imagespec.Descriptor{Size: 1 << 40},
		Layers: []imagespec.Descriptor{layer(100), layer(32), layer(testGiB)},
	})
	require.NoError(t, err)
	assert.Equal(t, testGiB+132, size)

	size, err = LayersSize(imagespec.Manifest{})
	require.NoError(t, err)
	assert.Zero(t, size)

	for name, layers := range map[string][]imagespec.Descriptor{
		"missing":  {layer(100), layer(0)},
		"negative": {layer(100), layer(-1)},
		"overflow": {layer(1 << 62), layer(1 << 62)},
	} {
		_, err = LayersSize(imagespec.Manifest{Layers: layers})
		assert.ErrorIs(t, err, errdefs.ErrInvalidArgument, name)
	}
}

func TestWritableSize(t *testing.T) {
	writable, err := WritableSize("pulled", 10*testGiB, 3*testGiB)
	require.NoError(t, err)
	assert.Equal(t, 7*testGiB, writable)

	writable, err = WritableSize("pulled", 10*testGiB, 0)
	require.NoError(t, err)
	assert.Equal(t, 10*testGiB, writable)

	// An image of exactly the limit leaves nothing to write.
	_, err = WritableSize("pulled", 10*testGiB, 10*testGiB)
	require.ErrorIs(t, err, errdefs.ErrFailedPrecondition)
	assert.Contains(t, err.Error(), "The image could not be pulled: it is 10.0 GiB compressed, and the container's ephemeral-storage limit of 10Gi holds the image and what the container writes. Set a limit of 11Gi or more")

	_, err = WritableSize("used", 2*testGiB+testGiB/2, 12*testGiB+testGiB*3/4)
	require.ErrorIs(t, err, errdefs.ErrFailedPrecondition)
	assert.Contains(t, err.Error(), "The image could not be used: it is 12.8 GiB compressed, and the container's ephemeral-storage limit of 2.5Gi holds")
	assert.Contains(t, err.Error(), "Set a limit of 13Gi or more")

	// Below 1 GiB the sizes are in MiB.
	const testMiB = int64(1) << 20
	_, err = WritableSize("used", 10*testMiB, 16975414)
	require.ErrorIs(t, err, errdefs.ErrFailedPrecondition)
	assert.Contains(t, err.Error(), "it is 16.2 MiB compressed, and the container's ephemeral-storage limit of 10Mi holds")
	assert.Contains(t, err.Error(), "Set a limit of 17Mi or more")

	_, err = WritableSize("pulled", 100*testMiB, 408767360)
	require.ErrorIs(t, err, errdefs.ErrFailedPrecondition)
	assert.Contains(t, err.Error(), "it is 389.8 MiB compressed, and the container's ephemeral-storage limit of 100Mi holds")
	assert.Contains(t, err.Error(), "Set a limit of 390Mi or more")

	// The limit asked for is never one the image fills: 1023.5 MiB needs
	// more than 1024Mi would say in GiB.
	_, err = WritableSize("pulled", 100*testMiB, testGiB-testMiB/2)
	require.ErrorIs(t, err, errdefs.ErrFailedPrecondition)
	assert.Contains(t, err.Error(), "it is 1023.5 MiB compressed")
	assert.Contains(t, err.Error(), "Set a limit of 1Gi or more")

	_, err = WritableSize("pulled", 1536*testMiB, 2*testGiB)
	require.ErrorIs(t, err, errdefs.ErrFailedPrecondition)
	assert.Contains(t, err.Error(), "limit of 1.5Gi holds")
	assert.Contains(t, err.Error(), "Set a limit of 3Gi or more")
}

// fakeRegistry serves the blobs it was given and counts what it was asked for.
type fakeRegistry struct {
	target  imagespec.Descriptor
	blobs   map[digest.Digest][]byte
	fetched []digest.Digest
}

func (r *fakeRegistry) add(mediaType string, v any) imagespec.Descriptor {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	if r.blobs == nil {
		r.blobs = map[digest.Digest][]byte{}
	}
	dgst := digest.FromBytes(b)
	r.blobs[dgst] = b
	return imagespec.Descriptor{MediaType: mediaType, Digest: dgst, Size: int64(len(b))}
}

func (r *fakeRegistry) Resolve(ctx context.Context, ref string) (string, imagespec.Descriptor, error) {
	return ref, r.target, nil
}

func (r *fakeRegistry) Fetcher(ctx context.Context, ref string) (remotes.Fetcher, error) {
	return r, nil
}

func (r *fakeRegistry) Pusher(ctx context.Context, ref string) (remotes.Pusher, error) {
	return nil, errdefs.ErrNotImplemented
}

func (r *fakeRegistry) Fetch(ctx context.Context, desc imagespec.Descriptor) (io.ReadCloser, error) {
	r.fetched = append(r.fetched, desc.Digest)
	b, ok := r.blobs[desc.Digest]
	if !ok {
		return nil, errdefs.ErrNotFound
	}
	return io.NopCloser(bytes.NewReader(b)), nil
}

// image adds an image of the platform with layers of the sizes given, which
// are in no blob: the size of an image is read from its manifest alone.
func (r *fakeRegistry) image(platform imagespec.Platform, layerSizes ...int64) imagespec.Descriptor {
	config := r.add(imagespec.MediaTypeImageConfig, imagespec.Image{Platform: platform})
	manifest := imagespec.Manifest{MediaType: imagespec.MediaTypeImageManifest, Config: config}
	manifest.SchemaVersion = 2
	for i, size := range layerSizes {
		manifest.Layers = append(manifest.Layers, imagespec.Descriptor{
			MediaType: imagespec.MediaTypeImageLayerGzip,
			Digest:    digest.FromString(platforms.Format(platform) + string(rune('a'+i))),
			Size:      size,
		})
	}
	desc := r.add(imagespec.MediaTypeImageManifest, manifest)
	desc.Platform = &platform
	return desc
}

func TestRemoteLayersSize(t *testing.T) {
	amd64 := imagespec.Platform{OS: "linux", Architecture: "amd64"}
	arm64 := imagespec.Platform{OS: "linux", Architecture: "arm64"}

	t.Run("manifest", func(t *testing.T) {
		r := &fakeRegistry{}
		r.target = r.image(amd64, 3*testGiB, 100)
		r.target.Platform = nil

		size, err := remoteLayersSize(context.Background(), r, "example.com/image:tag", platforms.Only(amd64))
		require.NoError(t, err)
		assert.Equal(t, 3*testGiB+100, size)
	})

	t.Run("index", func(t *testing.T) {
		r := &fakeRegistry{}
		index := imagespec.Index{MediaType: imagespec.MediaTypeImageIndex}
		index.SchemaVersion = 2
		index.Manifests = []imagespec.Descriptor{r.image(arm64, 9*testGiB), r.image(amd64, testGiB, 5)}
		r.target = r.add(imagespec.MediaTypeImageIndex, index)

		size, err := remoteLayersSize(context.Background(), r, "example.com/image:tag", platforms.Only(amd64))
		require.NoError(t, err)
		assert.Equal(t, testGiB+5, size)

		size, err = remoteLayersSize(context.Background(), r, "example.com/image:tag", platforms.Only(arm64))
		require.NoError(t, err)
		assert.Equal(t, 9*testGiB, size)

		// No layer was fetched: only blobs the registry holds were asked for.
		for _, dgst := range r.fetched {
			assert.Contains(t, r.blobs, dgst)
		}
	})

	t.Run("layer without a size", func(t *testing.T) {
		r := &fakeRegistry{}
		r.target = r.image(amd64, testGiB, 0)

		_, err := remoteLayersSize(context.Background(), r, "example.com/image:tag", platforms.Only(amd64))
		assert.ErrorIs(t, err, errdefs.ErrInvalidArgument)
	})

	t.Run("manifest served with other content", func(t *testing.T) {
		r := &fakeRegistry{}
		r.target = r.image(amd64, testGiB)
		r.blobs[r.target.Digest] = append(r.blobs[r.target.Digest], ' ')

		_, err := remoteLayersSize(context.Background(), r, "example.com/image:tag", platforms.Only(amd64))
		assert.Error(t, err)
	})

	t.Run("manifest too large to read", func(t *testing.T) {
		r := &fakeRegistry{}
		r.target = r.image(amd64, testGiB)
		r.target.Size = maxManifestSize + 1

		_, err := remoteLayersSize(context.Background(), r, "example.com/image:tag", platforms.Only(amd64))
		assert.ErrorIs(t, err, errdefs.ErrInvalidArgument)
		assert.Empty(t, r.fetched)
	})
}

func TestCheckPullFitsRootfsLimit(t *testing.T) {
	amd64 := imagespec.Platform{OS: "linux", Architecture: "amd64"}
	r := &fakeRegistry{}
	r.target = r.image(amd64, 3*testGiB)
	c := &CRIImageService{config: rootfsLimitConfig()}
	check := func(annotations map[string]string) error {
		return c.checkPullFitsRootfsLimit(context.Background(), r, "example.com/image:tag", platforms.Only(amd64), annotations)
	}

	// The default limit holds the image.
	require.NoError(t, check(nil))

	// The image fits one container of the pod: whether it fits the one that
	// uses it is checked when that container is created.
	require.NoError(t, check(map[string]string{
		"rootfs-limit.example.com/app":     "1073741824",
		"rootfs-limit.example.com/sidecar": "4294967296",
	}))

	// The image fits no container of the pod.
	err := check(map[string]string{
		"rootfs-limit.example.com/app":     "1073741824",
		"rootfs-limit.example.com/sidecar": "3221225472",
	})
	require.ErrorIs(t, err, errdefs.ErrFailedPrecondition)
	assert.Contains(t, err.Error(), "it is 3.0 GiB compressed, and the container's ephemeral-storage limit of 3Gi holds")
	assert.Contains(t, err.Error(), "Set a limit of 4Gi or more")

	// A limit that cannot be read is refused before the registry is asked.
	r.fetched = nil
	err = check(map[string]string{"rootfs-limit.example.com/app": "lots"})
	require.ErrorIs(t, err, errdefs.ErrInvalidArgument)
	assert.Empty(t, r.fetched)
}
