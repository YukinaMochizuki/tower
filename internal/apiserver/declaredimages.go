package apiserver

import "slices"

// DeclaredBaseImage is a base image tower declares (Blueprint.base_image):
// a distribution's cloud image, pinned by URL and sha256, and what apt
// installs in it as a hostd host makes it. The base image controller
// (baseimages.go) asks each hostd target for every one through its
// BaseImages; a hangar target maps the names to hangar Images
// (HangarTarget.base_images). See docs/decisions/base-images.md.
type DeclaredBaseImage struct {
	// Name is tower's, such as "debian-13".
	Name string
	// URL is the cloud image, qcow2 or raw, and SHA256 its sha256, as 64
	// lowercase hex digits.
	URL, SHA256 string
	// Packages are installed in it with apt as it is made: ansible-core,
	// which a machine's golden phase runs (docs/decisions/
	// machine-blueprints.md). What run_as needs (sudo, useradd, runuser)
	// every image declared here carries already.
	Packages []string
}

// Source is what an image is made of, as hostd records it
// (BaseImageStatus.source): its URL and sha256.
func (i DeclaredBaseImage) Source() string { return i.URL + "#sha256=" + i.SHA256 }

// declaredBaseImages are the pins. Ubuntu's sha256 are from each
// release's SHA256SUMS. Debian publishes SHA512SUMS alone: its sha256 were
// taken of the files once they matched their SHA512SUMS.
// docs/decisions/base-images.md says how a pin is bumped.
var declaredBaseImages = []DeclaredBaseImage{
	{
		Name:     "ubuntu-22.04",
		URL:      "https://cloud-images.ubuntu.com/releases/jammy/release-20261109/ubuntu-22.04-server-cloudimg-amd64.img",
		SHA256:   "77d19e53656f87c95f1f6c6be59c789083b3f77fa08f9d88011ee04085c61f87",
		Packages: []string{"ansible-core"},
	},
	{
		Name:     "ubuntu-24.04",
		URL:      "https://cloud-images.ubuntu.com/releases/noble/release-20261017/ubuntu-24.04-server-cloudimg-amd64.img",
		SHA256:   "04e8f2461a16a44e78a370284471f29616cdd9baf1893df25807b71f985b6c94",
		Packages: []string{"ansible-core"},
	},
	{
		Name:     "ubuntu-26.04",
		URL:      "https://cloud-images.ubuntu.com/releases/resolute/release-20261129/ubuntu-26.04-server-cloudimg-amd64.img",
		SHA256:   "28e6cfe70a195c262710462f8047639f7948b48adcb4a3f1417fe1a53850ab6d",
		Packages: []string{"ansible-core"},
	},
	{
		Name:     "debian-12",
		URL:      "https://cloud.debian.org/images/cloud/bookworm/20261130-2678/debian-12-genericcloud-amd64-20261130-2678.qcow2",
		SHA256:   "7830dc4929f42b44d4add48fa23a326c25924669bd9628d42f903de45fbf2008",
		Packages: []string{"ansible-core"},
	},
	{
		Name:     "debian-13",
		URL:      "https://cloud.debian.org/images/cloud/trixie/20261130-2678/debian-13-genericcloud-amd64-20261130-2678.qcow2",
		SHA256:   "9f9426098bc304df13ad8e5009529264f99f2ea5a3c9f0fda9759f74d25ee5a0",
		Packages: []string{"ansible-core"},
	},
}

// DeclaredBaseImages are the base images tower declares, as a Config
// that names none takes them.
func DeclaredBaseImages() []DeclaredBaseImage {
	out := slices.Clone(declaredBaseImages)
	for i := range out {
		out[i].Packages = slices.Clone(out[i].Packages)
	}
	return out
}

// declared are the base images the server declares, in their order.
func (s *Server) declared() []DeclaredBaseImage {
	s.baseImagesMu.Lock()
	defer s.baseImagesMu.Unlock()
	return s.baseImages
}

// declaredBaseImage is the image of the name the server declares.
func (s *Server) declaredBaseImage(name string) (DeclaredBaseImage, bool) {
	all := s.declared()
	i := slices.IndexFunc(all, func(d DeclaredBaseImage) bool { return d.Name == name })
	if i < 0 {
		return DeclaredBaseImage{}, false
	}
	return all[i], true
}

// declaredBaseImageNames are the names of the base images the server
// declares, in their order.
func (s *Server) declaredBaseImageNames() []string {
	all := s.declared()
	names := make([]string, len(all))
	for i, d := range all {
		names[i] = d.Name
	}
	return names
}
