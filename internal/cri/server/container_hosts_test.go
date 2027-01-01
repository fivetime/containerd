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

package server

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	runtime "k8s.io/cri-api/pkg/apis/runtime/v1"
)

const (
	testHostsPrefix = "[0-9]{6}-"
	// testHostsHeader is what the kubelet begins a pod's hosts file with.
	testHostsHeader = "# Kubernetes-managed hosts file.\n" +
		"127.0.0.1\tlocalhost\n" +
		"::1\tlocalhost ip6-localhost ip6-loopback\n" +
		"fe00::0\tip6-localnet\n"
)

func TestNamespaceWithoutPrefix(t *testing.T) {
	for _, test := range []struct {
		prefix    string
		namespace string
		expected  string
		ok        bool
	}{
		{testHostsPrefix, "100002-kz-nacos", "kz-nacos", true},
		{testHostsPrefix, "kz-nacos", "", false},
		// The prefix is one of the start of the namespace.
		{testHostsPrefix, "kz-100002-nacos", "", false},
		// It leaves a namespace.
		{testHostsPrefix, "100002-", "", false},
		{"tenant-|", "tenant-a", "a", true},
		{"", "100002-kz-nacos", "", false},
	} {
		namespace, ok, err := namespaceWithoutPrefix(test.prefix, test.namespace)
		require.NoError(t, err)
		assert.Equal(t, test.ok, ok, "%q of %q", test.prefix, test.namespace)
		assert.Equal(t, test.expected, namespace, "%q of %q", test.prefix, test.namespace)
	}
	_, _, err := namespaceWithoutPrefix("[0-9", "100002-kz-nacos")
	assert.Error(t, err)
}

func TestHostsWithNamespace(t *testing.T) {
	const (
		namespace = "100002-kz-nacos"
		short     = "kz-nacos"
		aliases   = "\n# Entries added by HostAliases.\n" +
			"10.0.0.9\tt-nacos-0.t-nacos-headless.100002-kz-nacos.svc.cluster.local\tt-nacos-0\n" +
			"10.0.0.10\tregistry.internal\tregistry\n"
	)
	for desc, test := range map[string]struct {
		hosts    string
		expected string
	}{
		"a pod with a subdomain": {
			hosts:    testHostsHeader + "10.1.2.3\tt-nacos-0.t-nacos-headless.100002-kz-nacos.svc.cluster.local\tt-nacos-0\n",
			expected: testHostsHeader + "10.1.2.3\tt-nacos-0.t-nacos-headless.kz-nacos.svc.cluster.local\tt-nacos-0\n",
		},
		"both addresses of a pod with two": {
			hosts: testHostsHeader +
				"10.1.2.3\tt-nacos-0.t-nacos-headless.100002-kz-nacos.svc.cluster.local\tt-nacos-0\n" +
				"fd00::3\tt-nacos-0.t-nacos-headless.100002-kz-nacos.svc.cluster.local\tt-nacos-0\n",
			expected: testHostsHeader +
				"10.1.2.3\tt-nacos-0.t-nacos-headless.kz-nacos.svc.cluster.local\tt-nacos-0\n" +
				"fd00::3\tt-nacos-0.t-nacos-headless.kz-nacos.svc.cluster.local\tt-nacos-0\n",
		},
		"a pod without a subdomain": {
			hosts:    testHostsHeader + "10.1.2.3\tt-nacos-0\n",
			expected: testHostsHeader + "10.1.2.3\tt-nacos-0\n",
		},
		"the aliases of the pod are kept": {
			hosts:    testHostsHeader + "10.1.2.3\tt-nacos-0.t-nacos-headless.100002-kz-nacos.svc.cluster.local\tt-nacos-0\n" + aliases,
			expected: testHostsHeader + "10.1.2.3\tt-nacos-0.t-nacos-headless.kz-nacos.svc.cluster.local\tt-nacos-0\n" + aliases,
		},
		"the name of another pod is kept": {
			hosts:    testHostsHeader + "10.1.2.4\tt-nacos-1.t-nacos-headless.100002-kz-nacos.svc.cluster.local\tt-nacos-1\n",
			expected: testHostsHeader + "10.1.2.4\tt-nacos-1.t-nacos-headless.100002-kz-nacos.svc.cluster.local\tt-nacos-1\n",
		},
		"a file without a last newline": {
			hosts:    "10.1.2.3 t-nacos-0.t-nacos-headless.100002-kz-nacos.svc.cluster.local  t-nacos-0",
			expected: "10.1.2.3 t-nacos-0.t-nacos-headless.kz-nacos.svc.cluster.local  t-nacos-0",
		},
		"an empty file": {},
	} {
		t.Run(desc, func(t *testing.T) {
			assert.Equal(t, test.expected, hostsWithNamespace(test.hosts, "t-nacos-0", namespace, short))
		})
	}
	// A pod of which no hostname is known keeps its file.
	hosts := testHostsHeader + "10.1.2.3\tt-nacos-0.t-nacos-headless.100002-kz-nacos.svc.cluster.local\tt-nacos-0\n"
	assert.Equal(t, hosts, hostsWithNamespace(hosts, "", namespace, short))
}

func TestRewriteHostsMount(t *testing.T) {
	const (
		hosts     = testHostsHeader + "10.1.2.3\tt-nacos-0.t-nacos-headless.100002-kz-nacos.svc.cluster.local\tt-nacos-0\n"
		rewritten = testHostsHeader + "10.1.2.3\tt-nacos-0.t-nacos-headless.kz-nacos.svc.cluster.local\tt-nacos-0\n"
	)
	sandbox := func(namespace string) *runtime.PodSandboxConfig {
		return &runtime.PodSandboxConfig{
			Hostname: "t-nacos-0",
			Metadata: &runtime.PodSandboxMetadata{Name: "t-nacos-0", Namespace: namespace},
		}
	}
	// The directory of a pod as the kubelet lays it out, with the hosts file
	// the kubelet manages and a volume of the pod that is a hosts file too.
	pod := filepath.Join(t.TempDir(), "pods", "6e1f7ac5-1d35-4d2f-9a4e-0c1f6f6f3a10")
	kubelets := filepath.Join(pod, "etc-hosts")
	own := filepath.Join(pod, "volumes", "kubernetes.io~configmap", "hosts", "etc-hosts")
	require.NoError(t, os.MkdirAll(filepath.Dir(own), 0755))
	require.NoError(t, os.WriteFile(kubelets, []byte(hosts), 0644))
	require.NoError(t, os.WriteFile(own, []byte(hosts), 0644))

	read := func(path string) string {
		content, err := os.ReadFile(path)
		require.NoError(t, err)
		return string(content)
	}

	t.Run("the file of the kubelet", func(t *testing.T) {
		container := t.TempDir()
		mounts := []*runtime.Mount{
			{ContainerPath: "/data", HostPath: filepath.Join(pod, "volumes", "data")},
			{ContainerPath: "/etc/hosts", HostPath: kubelets},
		}
		require.NoError(t, rewriteHostsMount(testHostsPrefix, container, sandbox("100002-kz-nacos"), mounts))
		assert.Equal(t, filepath.Join(container, "hosts"), mounts[1].HostPath)
		assert.Equal(t, rewritten, read(mounts[1].HostPath))
		assert.Equal(t, filepath.Join(pod, "volumes", "data"), mounts[0].HostPath)
		// The kubelet's own file is as it was.
		assert.Equal(t, hosts, read(kubelets))

		// A container that takes the place of this one gets its own copy,
		// of what the kubelet has written by then.
		require.NoError(t, os.WriteFile(kubelets, []byte(hosts+"# later\n"), 0644))
		next := t.TempDir()
		mounts = []*runtime.Mount{{ContainerPath: "/etc/hosts", HostPath: kubelets}}
		require.NoError(t, rewriteHostsMount(testHostsPrefix, next, sandbox("100002-kz-nacos"), mounts))
		assert.Equal(t, rewritten+"# later\n", read(filepath.Join(next, "hosts")))
		assert.Equal(t, rewritten, read(filepath.Join(container, "hosts")))
		require.NoError(t, os.WriteFile(kubelets, []byte(hosts), 0644))
	})

	for desc, test := range map[string]struct {
		prefix    string
		namespace string
		mount     *runtime.Mount
	}{
		"a hosts file that the pod mounts itself": {
			prefix:    testHostsPrefix,
			namespace: "100002-kz-nacos",
			mount:     &runtime.Mount{ContainerPath: "/etc/hosts", HostPath: own},
		},
		"the file of the kubelet at another path of the container": {
			prefix:    testHostsPrefix,
			namespace: "100002-kz-nacos",
			mount:     &runtime.Mount{ContainerPath: "/etc/hosts.pod", HostPath: kubelets},
		},
		"a namespace without the prefix": {
			prefix:    testHostsPrefix,
			namespace: "kz-nacos",
			mount:     &runtime.Mount{ContainerPath: "/etc/hosts", HostPath: kubelets},
		},
		"no prefix": {
			namespace: "100002-kz-nacos",
			mount:     &runtime.Mount{ContainerPath: "/etc/hosts", HostPath: kubelets},
		},
	} {
		t.Run(desc, func(t *testing.T) {
			container := t.TempDir()
			source := test.mount.HostPath
			require.NoError(t, rewriteHostsMount(test.prefix, container, sandbox(test.namespace), []*runtime.Mount{test.mount}))
			assert.Equal(t, source, test.mount.HostPath)
			assert.Equal(t, hosts, read(source))
			entries, err := os.ReadDir(container)
			require.NoError(t, err)
			assert.Empty(t, entries)
		})
	}

	// A copy that cannot be written, or a file of the kubelet that cannot be
	// read, fails the container: it does not start with the other names.
	t.Run("a copy that cannot be written", func(t *testing.T) {
		mount := &runtime.Mount{ContainerPath: "/etc/hosts", HostPath: kubelets}
		missing := filepath.Join(t.TempDir(), "missing")
		assert.Error(t, rewriteHostsMount(testHostsPrefix, missing, sandbox("100002-kz-nacos"), []*runtime.Mount{mount}))
		assert.Equal(t, kubelets, mount.HostPath)
	})
	t.Run("a file of the kubelet that cannot be read", func(t *testing.T) {
		gone := filepath.Join(t.TempDir(), "pods", "uid", "etc-hosts")
		mount := &runtime.Mount{ContainerPath: "/etc/hosts", HostPath: gone}
		assert.Error(t, rewriteHostsMount(testHostsPrefix, t.TempDir(), sandbox("100002-kz-nacos"), []*runtime.Mount{mount}))
		assert.Equal(t, gone, mount.HostPath)
	})
}
