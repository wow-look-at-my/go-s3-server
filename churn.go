// Why a package is stored again: what differed between its last uploads.

package main

import (
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// A build that stores a package the cache already held under another key compiled it again.

// churnKind is the label the tracker reports its size under.
const churnKind = "package-churn"

// churnEntryBytes is the fixed cost of one tracked package, beside its strings.
const churnEntryBytes = 160

// churnRecentMax bounds the examples the panel shows.
const churnRecentMax = 40

// churnTopMax bounds the packages the panel ranks.
const churnTopMax = 20

// The change kinds, in the order the panel shows them. The first field that
// differs names the kind, so one re-store has one kind.
const (
	changeGoVersion = "go_version"
	changeToolchain = "toolchain"
	changeTarget    = "target"
	changeSources   = "sources"
	changeModule    = "module_version" // only the version in the module-cache directory differs: the dependency was bumped
	changePath      = "path"           // only the directory the package compiled from differs: another checkout or module cache
	changeInputs    = "inputs"         // every field agrees and the output is the same: an input the metadata does not carry
	changeOutput    = "output"         // every field agrees and the output differs: a file's content, or a dependency
)

var changeKinds = []string{changeGoVersion, changeToolchain, changeTarget, changeSources, changeModule, changePath, changeInputs, changeOutput}

// The build shapes of one package. A CI run compiles a package once for the
// binary, once with its test files and once with coverage counters.
const (
	shapePlain     = "plain"
	shapeTest      = "test"
	shapeCover     = "cover"
	shapeCoverTest = "cover+test"
	// shapeUntrimmed marks a compile that kept its absolute directory.
	shapeUntrimmed = " untrimmed"
)

// buildShape names how an upload was compiled. The client sends the test
// and coverage half as `variant`. An upload without it is read from the
// source names that fit in `src`, which can miss a file past the cap.
func buildShape(meta map[string]string) string {
	shape := meta["variant"]
	if shape == "" {
		shape = shapeFromSources(meta["src"])
	}
	if isAbsoluteDir(meta["src-dir"]) {
		shape += shapeUntrimmed
	}
	return shape
}

func shapeFromSources(src string) string {
	var test, cover bool
	for _, name := range strings.Fields(src) {
		switch {
		case strings.HasSuffix(name, "_test.go"):
			test = true
		case strings.HasSuffix(name, ".cover.go") || name == "covervars.go":
			cover = true
		}
	}
	switch {
	case cover && test:
		return shapeCoverTest
	case cover:
		return shapeCover
	case test:
		return shapeTest
	}
	return shapePlain
}

// isAbsoluteDir reports whether dir is a path on the build machine, of
// either separator. A trimmed compile records an import path or
// module@version, which is neither.
func isAbsoluteDir(dir string) bool {
	if strings.HasPrefix(dir, "/") || strings.HasPrefix(dir, `\\`) {
		return true
	}
	return len(dir) >= 3 && dir[1] == ':' && (dir[2] == '\\' || dir[2] == '/')
}

// moduleVersionOnly reports whether source directories differ in
// nothing but the version after the `@` of a module-cache directory.
func moduleVersionOnly(from, to string) bool {
	a, okA := stripModuleVersion(from)
	b, okB := stripModuleVersion(to)
	return okA && okB && a == b
}

// stripModuleVersion cuts the `@version` element out of dir.
func stripModuleVersion(dir string) (string, bool) {
	at := strings.LastIndexByte(dir, '@')
	if at < 0 {
		return dir, false
	}
	rest := dir[at:]
	if end := strings.IndexAny(rest, `/\`); end >= 0 {
		return dir[:at] + rest[end:], true
	}
	return dir[:at], true
}

// packageRestoresTotal counts packages stored again under a new key, by what
// differed and whether the compiled output did.
var packageRestoresTotal = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "s3_package_restores_total",
	Help: "Packages stored again under a new action id, by the field that differed from the last upload (go_version, toolchain, target, sources, path, inputs, output) and by output (same, changed, unknown).",
}, []string{"change", "output"})

// packageSeen is the last upload or hit of one package.
type packageSeen struct {
	hash      [gbciHashSize]byte
	content   string
	goVersion string
	toolchain string
	target    string
	src       string
	srcDir    string
	project   string
	at        int64
	// restores and sameOutput count the re-stores seen for this package since the server started.
	restores   uint32
	sameOutput uint32
	lastChange string
}

func (p *packageSeen) bytes() int64 {
	return churnEntryBytes + int64(len(p.content)+len(p.goVersion)+len(p.toolchain)+len(p.target)+len(p.src)+len(p.srcDir)+len(p.project)+len(p.lastChange))
}

// fieldDiff is one metadata field that differed between uploads.
type fieldDiff struct {
	Field string `json:"field"`
	From  string `json:"from"`
	To    string `json:"to"`
}

// restoreEvent is one re-store, as the panel lists it.
type restoreEvent struct {
	At         time.Time   `json:"at"`
	Project    string      `json:"project"`
	Package    string      `json:"pkg"`
	Target     string      `json:"target,omitempty"`
	Variant    string      `json:"variant,omitempty"`
	Change     string      `json:"change"`
	Output     string      `json:"output"`
	SameOutput bool        `json:"same_output"`
	Diffs      []fieldDiff `json:"diffs,omitempty"`
}

// churnTracker remembers the last upload of every package it has seen and
// classifies each re-store.
type churnTracker struct {
	entries *lruCache[string, *packageSeen]
	mu      sync.Mutex
	// recent is a ring of the last re-stores, newest last.
	recent   []restoreEvent
	total    uint64
	same     uint64
	unknown  uint64
	byChange map[string]uint64
	now      func() time.Time
}

func newChurnTracker(budget int64) *churnTracker {
	return &churnTracker{
		entries: newLRUCache(budget,
			func(k string) uint32 { return fnv1a(k) },
			func(k string, p *packageSeen) int64 { return int64(len(k)) + p.bytes() }),
		byChange: map[string]uint64{},
		now:      time.Now,
	}
}

// packageChurn is the server's one tracker. NewServer sizes it.
var packageChurn = newChurnTracker(defaultChurnBytes)

// observe records an object that moved. A put of a package the tracker
// knows under another key is a re-store. A hit refreshes what the tracker
// knows, so the next put compares against the newest object the cache
// served, whoever stored it.
func (c *churnTracker) observe(key string, meta map[string]string, put bool, project string) {
	pkg := meta["pkg"]
	if pkg == "" || pkg == "main" || pkg == "command-line-arguments" {
		// A main package of a test or of a directory build carries the same import path as every other one.
		return
	}
	hash, ok := extractActionHash(key)
	if !ok {
		return
	}
	cur := &packageSeen{
		hash:      hash,
		content:   meta["content-id"],
		goVersion: meta["go-version"],
		toolchain: meta["toolchain-version"],
		target:    meta["target"],
		src:       meta["src"],
		srcDir:    meta["src-dir"],
		project:   project,
		at:        c.now().Unix(),
	}
	shape := buildShape(meta)
	k := pkg + "\x00" + cur.target + "\x00" + shape
	c.mu.Lock()
	defer c.mu.Unlock()
	prev, known := c.entries.Get(k)
	if !known {
		c.entries.Put(k, cur)
		return
	}
	cur.restores, cur.sameOutput, cur.lastChange = prev.restores, prev.sameOutput, prev.lastChange
	if prev.hash == hash || !put {
		c.entries.Put(k, cur)
		return
	}
	diffs, change := classifyChange(prev, cur)
	output := outputVerdict(prev, cur)
	same := output == outputSame
	cur.restores++
	cur.lastChange = change
	if same {
		cur.sameOutput++
	}
	c.entries.Put(k, cur)
	c.total++
	c.byChange[change]++
	if same {
		c.same++
	}
	if output == outputUnknown {
		c.unknown++
	}
	packageRestoresTotal.WithLabelValues(change, output).Inc()
	projectTotals.noteRestore(project, same)
	ev := restoreEvent{At: time.Unix(cur.at, 0).UTC(), Project: project, Package: pkg, Target: cur.target, Variant: shape, Change: change, Output: output, SameOutput: same, Diffs: diffs}
	if len(c.recent) >= churnRecentMax {
		copy(c.recent, c.recent[1:])
		c.recent = c.recent[:churnRecentMax-1]
	}
	c.recent = append(c.recent, ev)
}

// The output label of a re-store. cmd/go stamps the action id into every
// archive, so the stored bytes always differ between keys.
const (
	outputSame    = "same"
	outputChanged = "changed"
	outputUnknown = "unknown" // one of the uploads carried no content hash
)

func outputVerdict(prev, cur *packageSeen) string {
	switch {
	case prev.content == "" || cur.content == "":
		return outputUnknown
	case prev.content == cur.content:
		return outputSame
	default:
		return outputChanged
	}
}

// classifyChange lists the fields that differ and names the kind by the
// first of them.
func classifyChange(prev, cur *packageSeen) ([]fieldDiff, string) {
	diffs := []fieldDiff{}
	add := func(field, from, to string) {
		if from != to {
			diffs = append(diffs, fieldDiff{Field: field, From: from, To: to})
		}
	}
	add("go-version", prev.goVersion, cur.goVersion)
	// The compiler ID is what the action id holds. Labels that name one compiler are one toolchain, whatever version text is before the ID.
	if compilerOf(prev.toolchain) != compilerOf(cur.toolchain) {
		add("toolchain-version", prev.toolchain, cur.toolchain)
	}
	add("target", prev.target, cur.target)
	add("src", prev.src, cur.src)
	// An upload from a client older than the field carries no directory, and
	// an absent directory is no evidence that it moved.
	if prev.srcDir != "" && cur.srcDir != "" {
		add("src-dir", prev.srcDir, cur.srcDir)
	}
	switch {
	case len(diffs) > 0 && diffs[0].Field == "src-dir" && moduleVersionOnly(diffs[0].From, diffs[0].To):
		return diffs, changeModule
	case len(diffs) > 0:
		return diffs, map[string]string{"go-version": changeGoVersion, "toolchain-version": changeToolchain, "target": changeTarget, "src": changeSources, "src-dir": changePath}[diffs[0].Field]
	case outputVerdict(prev, cur) == outputSame:
		return diffs, changeInputs
	default:
		return diffs, changeOutput
	}
}

// compilerOf answers the compiler ID a toolchain label carries after "
// compile=".
func compilerOf(label string) string {
	if _, id, ok := strings.Cut(label, " compile="); ok && id != "" {
		return id
	}
	return label
}

// churnCause is one change kind on the panel: the part that moves between
// snapshots. The label and the prose are in the vocabulary.
type churnCause struct {
	Key   string  `json:"key"`
	Count float64 `json:"count"`
	Share float64 `json:"share"`
}

// churnCauseText is the vocabulary entry of a change kind.
type churnCauseText struct {
	Key     string `json:"key"`
	Label   string `json:"label"`
	Explain string `json:"explain"`
	Action  string `json:"action"`
}

// churnCauseVocab is every change kind's text, in display order.
func churnCauseVocab() []churnCauseText {
	out := make([]churnCauseText, 0, len(changeKinds))
	for _, kind := range changeKinds {
		text := churnCauseSpecs[kind]
		text.Key = kind
		out = append(out, text)
	}
	return out
}

// churnPackage is one ranked package.
type churnPackage struct {
	Package    string `json:"pkg"`
	Target     string `json:"target,omitempty"`
	Variant    string `json:"variant,omitempty"`
	Project    string `json:"project"`
	Restores   uint32 `json:"restores"`
	SameOutput uint32 `json:"same_output"`
	LastChange string `json:"last_change"`
}

// dashboardChurn is the WHAT CHANGED panel.
type dashboardChurn struct {
	// Tracked is how many packages the tracker holds a last upload for.
	Tracked int `json:"tracked_packages"`
	// Restores is every package stored again under a new key since the server started.
	Restores uint64 `json:"restores"`
	// SameOutput is how many of those compiled to the identical content.
	SameOutput uint64 `json:"same_output"`
	// UnknownOutput is how many came from a client that sent no content hash, so the question has no answer.
	UnknownOutput uint64         `json:"unknown_output"`
	Causes        []churnCause   `json:"causes"`
	Top           []churnPackage `json:"top"`
	Recent        []restoreEvent `json:"recent"`
	Verdict       string         `json:"verdict"`
}

var churnCauseSpecs = map[string]churnCauseText{
	changeGoVersion: {Label: "Go version changed",
		Explain: "The package was last stored by another Go version. The compiler's own build id is part of every action id, so a new Go recompiles everything once.",
		Action:  "Expected once per Go upgrade. If versions alternate, two fleets build with different toolchains and neither shares with the other."},
	changeToolchain: {Label: "compiler changed",
		Explain: "The upload names another compiler than the last one. The compiler ID is part of every action id, so a new compiler compiles every package of every project one more time. Two labels that carry the same compiler ID are one compiler, and are not counted here.",
		Action:  "Expected once per change to the compiler's own source. The ID names that source, so a toolchain release that leaves the compiler alone keeps every key. If the ID moves on every release, or alternates, compare `go tool compile -V=full` between the two toolchains: a client older than the source-derived ID gets a new one from each change to its platform's runtime."},
	changeTarget: {Label: "target changed",
		Explain: "The same package was stored for another GOOS/GOARCH.",
		Action:  "Expected when a fleet builds for several targets."},
	changeSources: {Label: "source files changed",
		Explain: "A Go file was added to or removed from the package.",
		Action:  "Expected on edited code. The list is the first few names, so a change past them reads as unchanged files."},
	changeModule: {Label: "dependency version changed",
		Explain: "The package comes from the module cache, and only the version of its module differs from the last upload. The compile names its files as module@version, so the version is in the key and in the object. Every package of the module is stored again, also a package whose files did not change.",
		Action:  "Expected once per dependency bump. A dependency that follows a branch gets a new version on every commit to that branch, so each of its packages is compiled again by every consumer."},
	changePath: {Label: "built from another directory",
		Explain: "The Go version, the client, the target and the files agree with the last upload, and the package compiled from another directory: another checkout path, or another GOMODCACHE. A compile without -trimpath writes that absolute path into the object and into its key, so a build from a directory the cache has not seen misses every package it compiles there.",
		Action:  "Upgrade the client. A toolchain that names a main-module package by module path, and a module-cache dependency by module version, compiles each of them one time for every directory. A client older than that rebuilds them for each checkout path and each module cache. A package with cgo keeps its directory in every toolchain."},
	changeInputs: {Label: "same sources, same content, new key",
		Explain: "The Go version, the client, the target and the files all agree with the last upload, and the compiled content is the same. An input the metadata does not carry changed: a build flag, an environment variable, GOFLAGS, a -ldflags stamp, a path without -trimpath, or a dependency's build id.",
		Action:  "This is the pointless re-store. Compare the two builds' go env, GOFLAGS and the flags in the build command; what differs between them is in the action id and not in the output."},
	changeOutput: {Label: "same files, content changed or unknown",
		Explain: "The Go version, the client, the target and the file names agree with the last upload, but the compiled content differs, or one upload carried no content hash. A file's content changed, or a dependency's output changed and this package followed it.",
		Action:  "Expected on edited code. On unchanged code, look for a generated file or a dependency that is stored again on every build. A re-store with an unknown output came from a client older than the content hash; an upgraded client answers it."},
}

// snapshot builds the panel.
func (c *churnTracker) snapshot() dashboardChurn {
	c.mu.Lock()
	out := dashboardChurn{
		Tracked:       c.entries.Len(),
		Restores:      c.total,
		SameOutput:    c.same,
		UnknownOutput: c.unknown,
		Recent:        make([]restoreEvent, 0, len(c.recent)),
	}
	for i := len(c.recent) - 1; i >= 0; i-- {
		out.Recent = append(out.Recent, c.recent[i])
	}
	for _, kind := range changeKinds {
		cause := churnCause{Key: kind, Count: float64(c.byChange[kind])}
		if c.total > 0 {
			cause.Share = cause.Count / float64(c.total)
		}
		out.Causes = append(out.Causes, cause)
	}
	c.mu.Unlock()

	var ranked []churnPackage
	c.entries.Range(func(k string, p *packageSeen) {
		if p.restores == 0 {
			return
		}
		pkg, rest, _ := strings.Cut(k, "\x00")
		target, shape, _ := strings.Cut(rest, "\x00")
		ranked = append(ranked, churnPackage{Package: pkg, Target: target, Variant: shape, Project: p.project, Restores: p.restores, SameOutput: p.sameOutput, LastChange: p.lastChange})
	})
	sort.Slice(ranked, func(i, j int) bool {
		if ranked[i].Restores != ranked[j].Restores {
			return ranked[i].Restores > ranked[j].Restores
		}
		if ranked[i].Package != ranked[j].Package {
			return ranked[i].Package < ranked[j].Package
		}
		return ranked[i].Target+ranked[i].Variant < ranked[j].Target+ranked[j].Variant
	})
	if len(ranked) > churnTopMax {
		ranked = ranked[:churnTopMax]
	}
	out.Top = ranked
	out.Verdict = churnVerdict(out)
	return out
}

// churnVerdict is the sentence the panel leads with.
func churnVerdict(c dashboardChurn) string {
	if c.Restores == 0 {
		return "No package has been stored again under a new key since the server started. The tracker learns a package from its first upload or hit, so this fills as builds run."
	}
	top := c.Causes[0]
	for _, cause := range c.Causes {
		if cause.Count > top.Count {
			top = cause
		}
	}
	lead := formatCount(float64(c.Restores)) + " packages were stored again under a new key, " +
		formatCount(float64(c.SameOutput)) + " of them (" + formatShare(float64(c.SameOutput)/float64(c.Restores)) + ") compiled to the identical content"
	if c.UnknownOutput > 0 {
		lead += ", and " + formatCount(float64(c.UnknownOutput)) + " came from a client that sent no content hash, so for those the question has no answer"
	}
	text := churnCauseSpecs[top.Key]
	lead += ". " + formatShare(top.Share) + " of the re-stores: " + text.Label + ". " + text.Action
	if ex := latestExample(c.Recent, top.Key); ex != "" {
		lead += " Latest: " + ex
	}
	return lead
}

// latestExample names the newest re-store of a kind with the values that differed.
func latestExample(recent []restoreEvent, kind string) string {
	for _, ev := range recent {
		if ev.Change != kind {
			continue
		}
		s := ev.Package
		for _, d := range ev.Diffs {
			s += " " + d.Field + " " + d.From + " -> " + d.To
		}
		if len(ev.Diffs) == 0 {
			s += " (content " + ev.Output + ")"
		}
		return s + "."
	}
	return ""
}
