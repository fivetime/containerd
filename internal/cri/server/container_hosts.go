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
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	runtime "k8s.io/cri-api/pkg/apis/runtime/v1"
)

const (
	hostsContainerPath = "/etc/hosts"
	// kubeletHostsFile is the hosts file of a pod in the kubelet's directory
	// of it, pods/<uid>/etc-hosts.
	kubeletHostsFile = "etc-hosts"
	// hostAliasesHeader begins what the kubelet writes for the pod's
	// hostAliases, which are the pod's to choose.
	hostAliasesHeader = "# Entries added by HostAliases"
	// hostsFileMaxSize is more than any hosts file the kubelet writes.
	hostsFileMaxSize = 1 << 20
)

// isKubeletHostsFile is whether a path is the hosts file that the kubelet
// manages for a pod. One that a pod mounts itself is a volume of the pod,
// elsewhere in the kubelet's directory or outside of it.
func isKubeletHostsFile(path string) bool {
	pod := filepath.Dir(path)
	return filepath.Base(path) == kubeletHostsFile && filepath.Base(filepath.Dir(pod)) == "pods"
}

// namespaceWithoutPrefix is the namespace without what the prefix matches at
// its start, if it matches and leaves a namespace.
func namespaceWithoutPrefix(prefix, namespace string) (string, bool, error) {
	if prefix == "" {
		return "", false, nil
	}
	re, err := regexp.Compile("^(?:" + prefix + ")")
	if err != nil {
		return "", false, fmt.Errorf("invalid `hosts_namespace_prefix`: %w", err)
	}
	at := re.FindStringIndex(namespace)
	if at == nil || at[1] == 0 || at[1] == len(namespace) {
		return "", false, nil
	}
	return namespace[at[1]:], true, nil
}

// hostsWithNamespace gives the pod's names in a hosts file another namespace.
// The names of the pod are those of the lines the kubelet writes for the pod's
// addresses: the pod's hostname follows them.
func hostsWithNamespace(hosts, hostname, namespace, replacement string) string {
	if hostname == "" {
		return hosts
	}
	from := "." + namespace + ".svc."
	to := "." + replacement + ".svc."
	lines := strings.SplitAfter(hosts, "\n")
	for i, line := range lines {
		if strings.HasPrefix(line, hostAliasesHeader) {
			break
		}
		if strings.HasPrefix(strings.TrimSpace(line), "#") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 3 || fields[len(fields)-1] != hostname {
			continue
		}
		for _, name := range fields[1 : len(fields)-1] {
			if strings.HasPrefix(name, hostname+".") && strings.Contains(name, from) {
				line = strings.Replace(line, name, strings.Replace(name, from, to, 1), 1)
			}
		}
		lines[i] = line
	}
	return strings.Join(lines, "")
}

// rewriteHostsMount gives a container a hosts file in which the pod's names
// have the namespace without the prefix, where the prefix matches the pod's
// namespace: a copy of the kubelet's file in the container's directory, which
// takes the place of the kubelet's in the mounts. The kubelet writes its file
// again whenever a container of the pod starts; the copy is written whenever a
// container is created, and goes with the container.
func rewriteHostsMount(prefix, containerRootDir string, sandboxConfig *runtime.PodSandboxConfig, mounts []*runtime.Mount) error {
	namespace := sandboxConfig.GetMetadata().GetNamespace()
	replacement, ok, err := namespaceWithoutPrefix(prefix, namespace)
	if err != nil || !ok {
		return err
	}
	for _, m := range mounts {
		if m.GetContainerPath() != hostsContainerPath || !isKubeletHostsFile(m.GetHostPath()) {
			continue
		}
		f, err := os.Open(m.GetHostPath())
		if err != nil {
			return err
		}
		hosts, err := io.ReadAll(io.LimitReader(f, hostsFileMaxSize+1))
		f.Close()
		if err != nil {
			return err
		}
		if len(hosts) > hostsFileMaxSize {
			return fmt.Errorf("%s is larger than a hosts file", m.GetHostPath())
		}
		copied := filepath.Join(containerRootDir, "hosts")
		rewritten := hostsWithNamespace(string(hosts), sandboxConfig.GetHostname(), namespace, replacement)
		if err := os.WriteFile(copied, []byte(rewritten), 0644); err != nil {
			return err
		}
		m.HostPath = copied
	}
	return nil
}
