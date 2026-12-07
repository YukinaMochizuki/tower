//go:build testbed

package e2e

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	envv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/environments/v1alpha1"
	metav1 "github.com/YukinaMochizuki/tower/gen/go/tower/meta/v1"
	targetsv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/targets/v1alpha1"
	"github.com/YukinaMochizuki/tower/internal/apiserver"
	"github.com/YukinaMochizuki/tower/internal/testutil"
)

// baseImagePlaybook is a trivial blueprint written for a user with
// passwordless sudo, as runAsPlaybook is: its become task runs as root
// through the image's sudo (sudo-rs on Ubuntu 26.04), its configure task
// as the user.
const baseImagePlaybook = `- hosts: all
  gather_facts: false
  tasks:
    - name: as root, through sudo
      become: true
      ansible.builtin.shell: id -un > /etc/run-as-become
    - name: into the user's home, in each machine
      tags: [configure]
      become: false
      ansible.builtin.shell: . /etc/os-release && echo "$(id -un) $ID $VERSION_ID" > ~/configure
`

// makingBaseImages bounds hostd making the five base images from nothing:
// each a download and an apt install of ansible-core.
const makingBaseImages = 90 * time.Minute

// osOf is what /etc/os-release says of each base image, as "ID
// VERSION_ID".
var osOf = map[string]string{
	"ubuntu-22.04": "ubuntu 22.04", "ubuntu-24.04": "ubuntu 24.04", "ubuntu-26.04": "ubuntu 26.04",
	"debian-12": "debian 12", "debian-13": "debian 13",
}

// TestEachBaseImageIsMadeFromNothingAndBoots: hostd on the testbed's base
// images directory, the five tower declares deleted from it, makes them
// again, with no operator step, and the target's status lists each with
// its digest. It is the package's first test (its file sorts first), so
// a run makes the five from nothing once and the tests after reuse them;
// run alone, it still makes them from nothing. A
// machine of each, whose run_as names a user, boots it: cloud-init's
// first boot ends, ansible is there, its become task runs as root through
// sudo (sudo-rs on Ubuntu 26.04), its configure phase as the user. A
// machine of a base image tower does not declare is refused with the
// list.
func TestEachBaseImageIsMadeFromNothingAndBoots(t *testing.T) {
	w := newWorld(t)
	for _, d := range apiserver.DeclaredBaseImages() {
		for _, f := range []string{".raw", ".json", ".lock"} {
			if err := os.Remove(filepath.Join(w.baseImages, d.Name+f)); err != nil && !errors.Is(err, fs.ErrNotExist) {
				t.Fatal(err)
			}
		}
	}
	w.admin.must(manifests(t), "apply", "-f", "-", "-p", "web")
	w.host = w.runHostd()

	testutil.EventuallyWithin(t, makingBaseImages, "the five base images on the target, each with its digest", func() (bool, string) {
		out, err := w.admin.run("", "get", "target", "main", "-o", "json")
		if err != nil {
			return false, err.Error()
		}
		tg := &targetsv1alpha1.Target{}
		if err := protojson.Unmarshal([]byte(out), tg); err != nil {
			return false, err.Error()
		}
		have := map[string]string{}
		for _, b := range tg.GetStatus().GetBaseImages() {
			have[b.GetName()] = b.GetDigest()
		}
		for _, d := range apiserver.DeclaredBaseImages() {
			if !strings.HasPrefix(have[d.Name], "sha256:") {
				return false, fmt.Sprint(tg.GetStatus().GetBaseImages())
			}
		}
		return true, ""
	})
	for _, d := range apiserver.DeclaredBaseImages() {
		if _, err := os.Stat(filepath.Join(w.baseImages, d.Name+".raw")); err != nil {
			t.Errorf("the base images directory lacks %s: %v", d.Name, err)
		}
	}

	machineOf := func(image string) *envv1alpha1.Machine {
		name := "m-" + strings.ReplaceAll(image, ".", "-")
		return &envv1alpha1.Machine{
			ApiVersion: "environments.tower.hangarlab.cloud/v1alpha1", Kind: "Machine",
			Metadata: &metav1.ObjectMeta{Name: name},
			Spec: &envv1alpha1.MachineSpec{
				Workstream: "ws1",
				Blueprint: &envv1alpha1.Blueprint{
					Name: name, Content: baseImagePlaybook, BaseImage: image,
					RunAs: &envv1alpha1.RunAs{User: "tbuser"},
					ReadyCheck: &envv1alpha1.ReadyCheck{
						Command: "cloud-init status --wait >/dev/null && ansible --version >/dev/null && grep -q '^tbuser " + osOf[image] + "$' ~/configure",
					},
				},
				Resources: &envv1alpha1.Resources{Cpu: "2", Memory: "2Gi", Disk: "10Gi"},
			},
		}
	}
	var wg sync.WaitGroup
	for _, d := range apiserver.DeclaredBaseImages() {
		m := machineOf(d.Name)
		b, err := protojson.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		w.admin.must(string(b)+"\n", "apply", "-f", "-", "-p", "web")
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := w.admin.run("", "wait", "machine", m.GetMetadata().GetName(), "-p", "web", "--for", "condition=Ready", "--timeout", "45m"); err != nil {
				t.Errorf("%s: %v", d.Name, err)
			}
		}()
	}
	wg.Wait()
	for _, d := range apiserver.DeclaredBaseImages() {
		t.Run(d.Name, func(t *testing.T) {
			out, code, err := execIn(t.Context(), w.envs, machineEnv(machineOf(d.Name).GetMetadata().GetName()), "sh", "-c",
				`echo "become=$(cat /etc/run-as-become)"; echo "configure=$(cat ~/configure)"; echo "user=$(id -un)"; `+
					`cloud-init status | grep -q 'status: done' && echo cloud-init=done; ansible --version >/dev/null && echo ansible=ok; sudo -n true && echo sudo=ok`)
			if err != nil || code != 0 {
				t.Fatalf("reading the machine: %q, exit %d, %v", out, code, err)
			}
			for _, want := range []string{"become=root", "configure=tbuser " + osOf[d.Name], "user=tbuser", "cloud-init=done", "ansible=ok", "sudo=ok"} {
				if !strings.Contains(out, want+"\n") {
					t.Errorf("the machine says %q, not %q", out, want)
				}
			}
		})
	}

	// One of a base image tower does not declare is refused with the list.
	rocky := proto.Clone(machineOf("debian-13")).(*envv1alpha1.Machine)
	rocky.Metadata.Name, rocky.Spec.Blueprint.BaseImage = "rocky", "rocky-9"
	rJSON, err := protojson.Marshal(rocky)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.admin.run(string(rJSON)+"\n", "apply", "-f", "-", "-p", "web"); err == nil ||
		!strings.Contains(err.Error(), `has no base image "rocky-9"; it has ubuntu-22.04, ubuntu-24.04, ubuntu-26.04, debian-12, debian-13`) {
		t.Errorf("a machine of an unknown base image applied: %v", err)
	}

	w.admin.must("", "delete", "project", "web")
	testutil.EventuallyWithin(t, slow, "the host empty", hostEmpty)
}

// TestAnUbuntu2604MachineBecomesRootThroughSudoRs: on Ubuntu 26.04, whose
// sudo is sudo-rs, a blueprint whose run_as names a user converges its
// become task as root through it, the rule tower writes in
// /etc/sudoers.d read as sudo reads it.
func TestAnUbuntu2604MachineBecomesRootThroughSudoRs(t *testing.T) {
	w := newWorld(t)
	m := &envv1alpha1.Machine{
		ApiVersion: "environments.tower.hangarlab.cloud/v1alpha1", Kind: "Machine",
		Metadata: &metav1.ObjectMeta{Name: "resolute"},
		Spec: &envv1alpha1.MachineSpec{
			Workstream: "ws1",
			Blueprint: &envv1alpha1.Blueprint{
				Name: "resolute", Content: baseImagePlaybook, BaseImage: "ubuntu-26.04",
				RunAs:      &envv1alpha1.RunAs{User: "tbuser"},
				ReadyCheck: &envv1alpha1.ReadyCheck{Command: `grep -q '^tbuser ubuntu 26.04$' ~/configure`},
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
	w.admin.must("", "wait", "machine", "resolute", "-p", "web", "--for", "condition=Ready", "--timeout", "60m")
	out, code, err := execIn(t.Context(), w.envs, machineEnv("resolute"), "sh", "-c",
		`echo "become=$(cat /etc/run-as-become)"; sudo --version | head -n 1; sudo -n id -un`)
	if err != nil || code != 0 {
		t.Fatalf("reading the machine: %q, exit %d, %v", out, code, err)
	}
	if !strings.Contains(out, "become=root\n") || !strings.Contains(out, "sudo-rs") || !strings.HasSuffix(out, "root\n") {
		t.Errorf("the machine says %q: want its become task run as root, through sudo-rs", out)
	}
	w.admin.must("", "delete", "project", "web")
	testutil.EventuallyWithin(t, slow, "the host empty", hostEmpty)
}
