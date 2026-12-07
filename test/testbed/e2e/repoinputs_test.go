//go:build testbed

package e2e

import (
	"strings"
	"testing"

	"google.golang.org/protobuf/encoding/protojson"

	envv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/environments/v1alpha1"
	metav1 "github.com/YukinaMochizuki/tower/gen/go/tower/meta/v1"
	"github.com/YukinaMochizuki/tower/internal/testutil"
)

// repoInputsPlaybook reads the file of its repository its golden tracks,
// in its golden phase and in each machine's configure phase.
const repoInputsPlaybook = `- hosts: all
  gather_facts: false
  tasks:
    - name: the tracked file, in the golden
      become: false
      ansible.builtin.shell: cp /opt/tower/repo/README ~/golden-readme
    - name: the tracked file, in each machine
      tags: [configure]
      become: false
      ansible.builtin.shell: cp /opt/tower/repo/README ~/configure-readme
`

// TestAMachineReadsItsRepositorysFiles: a blueprint whose inputs name a
// file of a repository converges on a Cloud Hypervisor VM with that file
// of the repository's head checked out into its golden's builder, the
// run_as user's, and nothing else of the checkout left; each machine
// cloned from the golden has it.
func TestAMachineReadsItsRepositorysFiles(t *testing.T) {
	w := newWorld(t)
	m := &envv1alpha1.Machine{
		ApiVersion: "environments.tower.hangarlab.cloud/v1alpha1", Kind: "Machine",
		Metadata: &metav1.ObjectMeta{Name: "inputs"},
		Spec: &envv1alpha1.MachineSpec{
			Workstream: "ws1",
			Blueprint: &envv1alpha1.Blueprint{
				Name: "inputs", Content: repoInputsPlaybook, BaseImage: "ubuntu-24.04",
				RunAs:  &envv1alpha1.RunAs{User: "tbuser"},
				Inputs: &envv1alpha1.BlueprintInputs{Repository: "api", Paths: []string{"README"}},
			},
			Resources: &envv1alpha1.Resources{Cpu: "2", Memory: "2Gi", Disk: "10Gi"},
		},
	}
	mJSON, err := protojson.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	w.admin.must(manifests(t)+"---\n"+string(mJSON)+"\n", "apply", "-f", "-", "-p", "web")
	w.host = w.runHostd()
	w.admin.must("", "wait", "machine", "inputs", "-p", "web", "--for", "condition=Ready", "--timeout", "30m")

	const script = `set -e
h=$(getent passwd tbuser | cut -d: -f6)
echo "golden=$(cat "$h/golden-readme")"
echo "configure=$(cat "$h/configure-readme")"
echo "owner=$(stat -c %U /opt/tower/repo/README)"
echo "kept=$(ls -A /opt/tower/repo | tr '\n' ' ')"
test ! -e /opt/tower/checkout && echo "checkout=gone"`
	out, code, err := execIn(t.Context(), w.envs, machineEnv("inputs"), "sh", "-c", script)
	if err != nil || code != 0 {
		t.Fatalf("reading the machine: %q, exit %d, %v", out, code, err)
	}
	for _, want := range []string{"golden=Hello World!", "configure=Hello World!", "owner=tbuser", "kept=README ", "checkout=gone"} {
		if !strings.Contains(out, want+"\n") {
			t.Errorf("the machine says %q, not %q", out, want)
		}
	}
	got := w.admin.must("", "get", "golden", "-p", "web", "-o", "yaml")
	if !strings.Contains(got, "repository: api") || !strings.Contains(got, "filesHash:") {
		t.Errorf("the machine's golden does not say what of its repository it was built of: %s", got)
	}

	w.admin.must("", "delete", "project", "web")
	testutil.EventuallyWithin(t, slow, "the host empty", hostEmpty)
}
