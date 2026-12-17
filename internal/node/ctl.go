package node

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"sync"
	"time"

	"github.com/progrium/keepsync/internal/api"
	"github.com/progrium/keepsync/internal/config"
	"github.com/progrium/keepsync/internal/ctl"
	"github.com/progrium/keepsync/internal/keeper"
	"github.com/progrium/keepsync/internal/registry"
)

// Control socket methods. The CLI calls these by name.
const (
	MethodStatus     = "status"
	MethodFolderAdd  = "folder.add"
	MethodFolderJoin = "folder.join"
	MethodFolderLs   = "folder.ls"
	MethodFolderRm   = "folder.rm"
	MethodFolderStat = "folder.status"
	MethodKeep       = "keep"
	MethodKeepStatus = "keep.status"
	MethodKeepNow    = "keep.now"
	MethodRestore    = "restore"
	MethodGateway    = "gateway"
	MethodUnkeep     = "unkeep"
	MethodConflicts  = "conflicts"
	MethodResolve    = "conflicts.resolve"
)

// FolderParams is the body of MethodFolderAdd, MethodFolderJoin, and
// MethodFolderRm (which ignores Path).
type FolderParams struct {
	Name string `json:"name"`
	Path string `json:"path,omitempty"`
	// Merge lets folder join attach a directory that already has files,
	// which then sync both ways with the folder's other members. Without
	// it, join refuses a non-empty directory.
	Merge bool `json:"merge,omitempty"`
}

// GatewayInfo is the result of MethodGateway.
type GatewayInfo struct {
	Enabled bool   `json:"enabled"`
	URL     string `json:"url,omitempty"`
	Token   string `json:"token,omitempty"`
}

// RmResult is the result of MethodFolderRm.
type RmResult struct {
	Left    bool   `json:"left"`              // removed from the folder's members
	Warning string `json:"warning,omitempty"` // why the registry was not updated
}

// KeepParams is the body of MethodKeep. Zero Grace and MaxDefer take the
// defaults; zero Expire means never expire.
type KeepParams struct {
	Folder   string        `json:"folder"`
	Grace    time.Duration `json:"grace,omitempty"`
	MaxDefer time.Duration `json:"maxDefer,omitempty"`
	Expire   time.Duration `json:"expire,omitempty"`
}

// KeepResult is the result of MethodKeep.
type KeepResult struct {
	Permanode api.BlobRef    `json:"permanode"`
	Policy    api.KeepPolicy `json:"policy"`
}

// KeepNowParams is the body of MethodKeepNow. An empty Path keeps the
// whole folder; otherwise Path is a file or directory relative to it.
type KeepNowParams struct {
	Folder string `json:"folder"`
	Path   string `json:"path,omitempty"`
}

// KeepNowResult is the result of MethodKeepNow. Files counts the files
// considered; those in none of the lists were already kept.
type KeepNowResult struct {
	Files   int      `json:"files"`
	Kept    []string `json:"kept,omitempty"`
	Lagging []string `json:"lagging,omitempty"`
	Errors  []string `json:"errors,omitempty"`
}

// FolderInfo is one folder in MethodFolderLs and MethodStatus.
type FolderInfo struct {
	Name     string          `json:"name"`
	ID       string          `json:"id"`
	Path     string          `json:"path,omitempty"` // empty: not attached here
	Members  []string        `json:"members"`        // node names
	Keep     *api.KeepPolicy `json:"keep,omitempty"`
	Keeper   bool            `json:"keeper,omitempty"` // this node keeps it
	Attached bool            `json:"attached"`
	// Sync is the folder's sync progress here and on its peers, nil if
	// it is not attached or Syncthing could not tell.
	Sync *api.FolderSync `json:"sync,omitempty"`
}

// FolderStatusParams is the body of MethodFolderStat.
type FolderStatusParams struct {
	Name string `json:"name"`
	// Limit is how many needed files to list; 0 lists none.
	Limit int `json:"limit,omitempty"`
}

// FolderStatus is the result of MethodFolderStat.
type FolderStatus struct {
	Folder FolderInfo `json:"folder"`
	// Peers are the folder's other members, with path and traffic.
	Peers []PeerInfo `json:"peers,omitempty"`
	// Needed are files this node still needs, up to the asked limit,
	// out of NeedTotal.
	Needed    []api.NeedFile `json:"needed,omitempty"`
	NeedTotal int            `json:"needTotal"`
}

// PeerInfo is one peer in MethodStatus.
type PeerInfo struct {
	Name      string       `json:"name"`
	Device    api.DeviceID `json:"device"`
	Connected bool         `json:"connected"`
	// Path is how traffic to the peer travels (direct or which DERP
	// relay) on its busiest tunnel, nil if it could not be told.
	Path *api.Path `json:"path,omitempty"`
	// Tunnels are the open tunnels to the peer, each with its own path.
	Tunnels []api.Tunnel `json:"tunnels,omitempty"`
	// Traffic is the data moved with the peer, nil if none was.
	Traffic *api.Traffic `json:"traffic,omitempty"`
}

// Status is the result of MethodStatus.
type Status struct {
	Name       string       `json:"name"`
	Key        api.NodeKey  `json:"key"`
	Addr       api.Addr     `json:"addr"`
	Device     api.DeviceID `json:"device"`
	Server     api.Addr     `json:"server"`
	Registered bool         `json:"registered"`
	Watching   bool         `json:"watching"`
	ServerErr  string       `json:"serverErr,omitempty"`
	ServerSeen time.Time    `json:"serverSeen,omitzero"`
	Version    uint64       `json:"version"`
	Peers      []PeerInfo   `json:"peers"`
	Folders    []FolderInfo `json:"folders"`
	// ServerSummary is the server's short status, nil if it could not be
	// fetched (SummaryErr says why).
	ServerSummary *registry.ServerSummary `json:"serverSummary,omitempty"`
	SummaryErr    string                  `json:"summaryErr,omitempty"`
}

// summaryTimeout bounds the status call's wait for the server summary, so
// status stays quick when the server is unreachable.
const summaryTimeout = 3 * time.Second

func (n *Node) addServerSummary(ctx context.Context, st *Status) {
	sc, ok := n.reg.(interface {
		ServerSummary(context.Context) (registry.ServerSummary, error)
	})
	if !ok || !st.Watching {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, summaryTimeout)
	defer cancel()
	sum, err := sc.ServerSummary(ctx)
	if err != nil {
		st.SummaryErr = err.Error()
		return
	}
	st.ServerSummary = &sum
}

// addPeerPaths fills in Path for each connected peer, asking the transport
// for all of them at once.
func (n *Node) addPeerPaths(ctx context.Context, st *Status) {
	pr, ok := n.tr.(api.PathReporter)
	if !ok {
		return
	}
	n.mu.Lock()
	byDevice := map[api.DeviceID]api.Node{}
	for _, nd := range n.member.Nodes {
		byDevice[nd.Device] = nd
	}
	n.mu.Unlock()
	var wg sync.WaitGroup
	for i := range st.Peers {
		p := &st.Peers[i]
		nd, ok := byDevice[p.Device]
		if !p.Connected || !ok {
			continue
		}
		wg.Go(func() {
			p.Tunnels = pr.Tunnels(ctx, nd.Key, nd.Addr)
			p.Path = busiestPath(p.Tunnels)
		})
	}
	wg.Wait()
}

// addSync fills in Sync for each attached folder, naming peers from peers
// (the status peer list) or the membership.
func (n *Node) addSync(folders []FolderInfo, peers []PeerInfo) {
	sr, ok := n.sy.(api.SyncStatusReporter)
	if !ok {
		return
	}
	n.mu.Lock()
	names := map[api.DeviceID]string{}
	for _, nd := range n.member.Nodes {
		names[nd.Device] = nd.Name
	}
	connected := maps.Clone(n.connected)
	n.mu.Unlock()
	for _, p := range peers {
		names[p.Device] = p.Name
	}
	for i := range folders {
		f := &folders[i]
		if !f.Attached || f.ID == "" {
			continue
		}
		fs, err := sr.FolderSync(f.ID)
		if err != nil {
			continue
		}
		for j := range fs.Peers {
			p := &fs.Peers[j]
			p.Name, p.Connected = names[p.Device], connected[p.Device]
			if p.Name == "" {
				p.Name = string(p.Device)
			}
		}
		f.Sync = &fs
	}
}

// addTraffic fills in Traffic for each peer the transport moved data with.
func (n *Node) addTraffic(peers []PeerInfo) {
	tr, ok := n.tr.(api.TrafficReporter)
	if !ok {
		return
	}
	n.mu.Lock()
	keys := map[api.DeviceID]api.NodeKey{}
	for _, nd := range n.member.Nodes {
		keys[nd.Device] = nd.Key
	}
	n.mu.Unlock()
	for i := range peers {
		if k, ok := keys[peers[i].Device]; ok {
			if t, ok := tr.Traffic(k); ok {
				peers[i].Traffic = &t
			}
		}
	}
}

// folderStatus is MethodFolderStat: one folder's sync progress, its peers
// and, if asked, the files still needed here.
func (n *Node) folderStatus(ctx context.Context, p FolderStatusParams) (FolderStatus, error) {
	if _, err := n.localFolder(p.Name); err != nil {
		return FolderStatus{}, err
	}
	st := n.status()
	var out FolderStatus
	found := false
	for _, f := range st.Folders {
		if f.Name == p.Name {
			out.Folder, found = f, true
		}
	}
	if !found || out.Folder.ID == "" {
		return FolderStatus{}, fmt.Errorf("folder %q is not in the membership yet", p.Name)
	}
	// The folder's peers, in membership order.
	members := map[string]bool{}
	for _, m := range out.Folder.Members {
		members[m] = true
	}
	for _, pi := range st.Peers {
		if members[pi.Name] {
			out.Peers = append(out.Peers, pi)
		}
	}
	folders := []FolderInfo{out.Folder}
	n.addSync(folders, out.Peers)
	out.Folder = folders[0]
	n.addTraffic(out.Peers)
	n.addPeerPaths(ctx, &Status{Peers: out.Peers})
	if out.Folder.Sync == nil {
		return out, fmt.Errorf("folder %q: Syncthing has no sync state for it yet", p.Name)
	}
	if sr, ok := n.sy.(api.SyncStatusReporter); ok {
		needed, total, err := sr.NeedFiles(out.Folder.ID, p.Limit)
		if err != nil {
			return out, err
		}
		out.Needed, out.NeedTotal = needed, total
	}
	return out, nil
}

// busiestPath is the path of the tunnel moving the most data, or of any
// tunnel with a known path if all are idle.
func busiestPath(tunnels []api.Tunnel) *api.Path {
	var best *api.Path
	bestRate := -1.0
	for _, tn := range tunnels {
		if tn.Path == nil {
			continue
		}
		if r := tn.Traffic.InRate + tn.Traffic.OutRate; r > bestRate {
			best, bestRate = tn.Path, r
		}
	}
	return best
}

// KeepStatus is the result of MethodKeepStatus.
type KeepStatus struct {
	Folder    string         `json:"folder"`
	Keeper    bool           `json:"keeper"`
	Counts    map[string]int `json:"counts"`
	Status    keeper.Status  `json:"status"`
	LastPass  time.Time      `json:"lastPass,omitzero"`
	LastError string         `json:"lastError,omitempty"`
	// Errors are the per-file errors of the last pass, such as a claim
	// the server refused. Those files were not kept or expired.
	Errors []string      `json:"errors,omitempty"`
	Last   keeper.Report `json:"-"`
}

func (n *Node) handlers() {
	ready := func() error {
		if !n.up.Load() {
			return errors.New("node is still starting")
		}
		return nil
	}
	ctl.HandleFunc(n.ctl, MethodStatus, func(ctx context.Context, _ struct{}) (any, error) {
		if err := ready(); err != nil {
			return nil, err
		}
		st := n.status()
		n.addSync(st.Folders, st.Peers)
		n.addTraffic(st.Peers)
		done := make(chan struct{})
		go func() {
			defer close(done)
			n.addPeerPaths(ctx, &st)
		}()
		n.addServerSummary(ctx, &st)
		<-done
		return st, nil
	})
	ctl.HandleFunc(n.ctl, MethodFolderStat, func(ctx context.Context, p FolderStatusParams) (any, error) {
		if err := ready(); err != nil {
			return nil, err
		}
		return n.folderStatus(ctx, p)
	})
	ctl.HandleFunc(n.ctl, MethodFolderAdd, func(ctx context.Context, p FolderParams) (any, error) {
		if err := ready(); err != nil {
			return nil, err
		}
		return n.attach(ctx, p, n.reg.AddFolder)
	})
	ctl.HandleFunc(n.ctl, MethodFolderJoin, func(ctx context.Context, p FolderParams) (any, error) {
		if err := ready(); err != nil {
			return nil, err
		}
		if err := n.checkJoinDir(p); err != nil {
			return nil, err
		}
		return n.attach(ctx, p, n.reg.JoinFolder)
	})
	ctl.HandleFunc(n.ctl, MethodFolderLs, func(ctx context.Context, _ struct{}) (any, error) {
		if err := ready(); err != nil {
			return nil, err
		}
		st := n.status()
		n.addSync(st.Folders, st.Peers)
		return st.Folders, nil
	})
	ctl.HandleFunc(n.ctl, MethodFolderRm, func(ctx context.Context, p FolderParams) (any, error) {
		if err := ready(); err != nil {
			return nil, err
		}
		return n.folderRm(ctx, p.Name)
	})
	ctl.HandleFunc(n.ctl, MethodKeep, func(ctx context.Context, p KeepParams) (any, error) {
		if err := ready(); err != nil {
			return nil, err
		}
		lf, err := n.localFolder(p.Folder)
		if err != nil {
			return nil, err
		}
		pol := keeper.WithDefaults(api.KeepPolicy{Grace: p.Grace, MaxDefer: p.MaxDefer, Expire: p.Expire})
		if err := registry.ValidatePolicy(pol); err != nil {
			return nil, err
		}
		pn, err := keeper.Keep(ctx, n.reg, p.Folder, lf.Path, pol)
		if err != nil {
			return nil, err
		}
		pol.Permanode = pn
		return KeepResult{Permanode: pn, Policy: pol}, nil
	})
	ctl.HandleFunc(n.ctl, MethodConflicts, func(ctx context.Context, _ struct{}) (any, error) {
		if err := ready(); err != nil {
			return nil, err
		}
		return n.listConflicts(), nil
	})
	ctl.HandleFunc(n.ctl, MethodResolve, func(ctx context.Context, p FolderParams) (any, error) {
		if err := ready(); err != nil {
			return nil, err
		}
		return n.resolveConflict(ctx, p.Path)
	})
	ctl.HandleFunc(n.ctl, MethodUnkeep, func(ctx context.Context, p FolderParams) (any, error) {
		if err := ready(); err != nil {
			return nil, err
		}
		return n.unkeep(ctx, p.Name)
	})
	ctl.HandleFunc(n.ctl, MethodGateway, func(ctx context.Context, _ struct{}) (any, error) {
		if err := ready(); err != nil {
			return nil, err
		}
		if n.gw == nil {
			return GatewayInfo{}, nil
		}
		return GatewayInfo{Enabled: true, URL: n.gw.URL(), Token: n.gwTok}, nil
	})
	ctl.HandleFunc(n.ctl, MethodRestore, func(ctx context.Context, p RestoreParams) (any, error) {
		if err := ready(); err != nil {
			return nil, err
		}
		return n.restore(ctx, p)
	})
	ctl.HandleFunc(n.ctl, MethodKeepStatus, func(ctx context.Context, p FolderParams) (any, error) {
		if err := ready(); err != nil {
			return nil, err
		}
		return n.keepStatus(ctx, p.Name)
	})
	ctl.HandleFunc(n.ctl, MethodKeepNow, func(ctx context.Context, p KeepNowParams) (any, error) {
		if err := ready(); err != nil {
			return nil, err
		}
		return n.keepNow(ctx, p)
	})
}

// keepNow is MethodKeepNow.
func (n *Node) keepNow(ctx context.Context, p KeepNowParams) (KeepNowResult, error) {
	if _, err := n.localFolder(p.Folder); err != nil {
		return KeepNowResult{}, err
	}
	n.mu.Lock()
	k := n.keepers[p.Folder]
	n.mu.Unlock()
	if k == nil {
		return KeepNowResult{}, n.notKept(p.Folder)
	}
	rep, files, err := k.k.KeepAllNow(ctx, p.Path)
	if err != nil {
		return KeepNowResult{}, err
	}
	out := KeepNowResult{Files: files, Kept: rep.Kept, Lagging: rep.Lagging}
	for _, e := range rep.Errors {
		out.Errors = append(out.Errors, e.Error())
	}
	return out, nil
}

// keepStatus is MethodKeepStatus.
func (n *Node) keepStatus(ctx context.Context, name string) (KeepStatus, error) {
	if _, err := n.localFolder(name); err != nil {
		return KeepStatus{}, err
	}
	n.mu.Lock()
	k := n.keepers[name]
	n.mu.Unlock()
	if k == nil {
		return KeepStatus{}, n.notKept(name)
	}
	st, err := k.k.Status(ctx)
	if err != nil {
		return KeepStatus{}, err
	}
	out := KeepStatus{Folder: name, Keeper: k.k.IsKeeper(), Status: st, Counts: map[string]int{}}
	for s, c := range st.Counts() {
		out.Counts[s.String()] = c
	}
	n.mu.Lock()
	out.LastPass, out.LastError = k.lastAt, k.lastE
	for _, e := range k.last.Errors {
		out.Errors = append(out.Errors, e.Error())
	}
	n.mu.Unlock()
	return out, nil
}

// folderRm is MethodFolderRm: stop syncing a folder here and leave it on
// the server, or, if the server cannot be told, leave it once it answers.
func (n *Node) folderRm(ctx context.Context, name string) (RmResult, error) {
	if _, err := n.localFolder(name); err != nil {
		return RmResult{}, err
	}
	// Leave the folder in the registry so this node stops being a
	// member (and keeper). If the server cannot be told, still stop
	// syncing here and say so; the files stay either way.
	var res RmResult
	if err := n.reg.LeaveFolder(ctx, name); err != nil {
		res.Warning = err.Error() + " (the node will leave the folder on the server once it answers)"
		n.addPendingLeave(name)
	} else {
		res.Left = true
	}
	n.cfgMu.Lock()
	ok := n.cfg.RemoveFolder(name)
	var err error
	if ok {
		err = n.cfg.Save()
	}
	n.cfgMu.Unlock()
	if !ok {
		return RmResult{}, errors.New("folder " + name + " is not attached here")
	}
	if err != nil {
		return RmResult{}, err
	}
	n.reconcile(n.ctx)
	return res, nil
}

// UnkeepResult is the result of MethodUnkeep.
type UnkeepResult struct {
	Archive api.BlobRef `json:"archive,omitempty"`
}

// unkeep stops keeping a folder on every node. The archive stays: restore
// still reads it, and keeping the folder again continues the same tree.
func (n *Node) unkeep(ctx context.Context, name string) (UnkeepResult, error) {
	var res UnkeepResult
	if err := n.reg.Unkeep(ctx, name); err != nil {
		return res, err
	}
	res.Archive = n.archive(name)
	// Stop this node's keeper now rather than at the next membership
	// update, so no pass runs after the command returns.
	n.mu.Lock()
	for i := range n.member.Folders {
		if n.member.Folders[i].Name == name {
			n.member.Folders[i].Keep = nil
		}
	}
	n.mu.Unlock()
	n.reconcile(n.ctx)
	return res, nil
}

// archive returns the root permanode of a folder's kept tree: the
// registry's Folder.Archive, else the .keepsync file in the folder.
func (n *Node) archive(name string) api.BlobRef {
	n.mu.Lock()
	for _, f := range n.member.Folders {
		if f.Name == name {
			if f.Archive != "" {
				n.mu.Unlock()
				return f.Archive
			}
			if f.Keep != nil && f.Keep.Permanode != "" {
				n.mu.Unlock()
				return f.Keep.Permanode
			}
		}
	}
	n.mu.Unlock()
	if lf, err := n.localFolder(name); err == nil {
		if m, err := keeper.ReadMapping(lf.Path); err == nil {
			return m.Permanode
		}
	}
	return ""
}

// notKept explains why a folder has no keeper here.
func (n *Node) notKept(name string) error {
	n.mu.Lock()
	var f *api.Folder
	for i := range n.member.Folders {
		if n.member.Folders[i].Name == name {
			f = &n.member.Folders[i]
		}
	}
	keep := f != nil && f.Keep != nil
	n.mu.Unlock()
	if keep {
		return errors.New("folder " + name + " is kept, but its keeper has not started here yet")
	}
	if a := n.archive(name); a != "" {
		return fmt.Errorf("folder %s is not kept; its archive %s stays (restore reads it, and keepsync keep %s resumes it)", name, a, name)
	}
	return errors.New("folder " + name + " is not kept")
}

// attach creates or joins a folder in the registry and attaches it at path.
// checkJoinDir refuses to join a folder from a directory that already has
// files, unless p.Merge: those files would sync into every member's copy
// of the folder. Syncthing's own files and the ignore files don't count
// (.keepsync does: it would replace the folder's), and rejoining a folder
// already attached at the same path is allowed.
func (n *Node) checkJoinDir(p FolderParams) error {
	if p.Merge || p.Path == "" {
		return nil
	}
	dir, err := absDir(p.Path)
	if err != nil {
		return err
	}
	n.cfgMu.Lock()
	f, ok := n.cfg.Folder(p.Name)
	n.cfgMu.Unlock()
	if ok && f.Path == dir {
		return nil
	}
	ents, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, e := range ents {
		switch e.Name() {
		case ".stfolder", ".stversions", ".stignore", ".keepignore":
			continue
		}
		return fmt.Errorf("%s is not empty: joining would merge its files into folder %s on every node. Use --merge to do that, or join with an empty directory", dir, p.Name)
	}
	return nil
}

func (n *Node) attach(ctx context.Context, p FolderParams, call func(context.Context, string) (api.Folder, error)) (any, error) {
	if p.Name == "" {
		return nil, errors.New("a folder name is required")
	}
	dir, err := absDir(p.Path)
	if err != nil {
		return nil, err
	}
	n.cfgMu.Lock()
	for _, f := range n.cfg.Folders {
		if f.Path == dir && f.Name != p.Name {
			n.cfgMu.Unlock()
			return nil, errors.New(dir + " is already attached as folder " + f.Name)
		}
		// Moving an attached folder would keep Syncthing's index of the
		// old directory, which then reads the new one as everything
		// deleted (Syncthing stops it with "folder marker missing").
		// folder rm drops that index.
		if f.Name == p.Name && f.Path != dir {
			n.cfgMu.Unlock()
			return nil, fmt.Errorf("folder %s is already attached here at %s: run keepsync folder rm %s first to move it", p.Name, f.Path, p.Name)
		}
	}
	n.cfgMu.Unlock()
	f, err := call(ctx, p.Name)
	if errors.Is(err, registry.ErrExists) {
		return nil, errors.New("folder " + p.Name + " already exists: use folder join")
	}
	if errors.Is(err, registry.ErrNotFound) {
		return nil, errors.New("folder " + p.Name + " does not exist: use folder add")
	}
	if err != nil {
		return nil, err
	}
	n.cfgMu.Lock()
	n.cfg.SetFolder(config.Folder{Name: f.Name, Path: dir, ID: f.ID})
	err = n.cfg.Save()
	n.cfgMu.Unlock()
	if err != nil {
		return nil, err
	}
	n.dropPendingLeave(f.Name)
	// The registry publishes the change to the watch as well; reconciling
	// now just makes the CLI's next command see it sooner.
	n.mu.Lock()
	if !slices.ContainsFunc(n.member.Folders, func(x api.Folder) bool { return x.Name == f.Name }) {
		n.member.Folders = append(n.member.Folders, f)
	}
	n.mu.Unlock()
	n.reconcile(n.ctx)
	go n.scanConflicts(f.Name)
	return FolderInfo{Name: f.Name, ID: f.ID, Path: dir, Attached: true}, nil
}

func (n *Node) status() Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.cfgMu.Lock()
	local := slices.Clone(n.cfg.Folders)
	n.cfgMu.Unlock()
	self := n.tr.Key()
	st := Status{
		Name: n.cfg.Name, Key: self, Addr: n.tr.Addr(), Device: n.sy.DeviceID(), Server: api.Addr(n.cfg.Server),
		Registered: n.registered, Watching: n.watching && n.reachable, ServerErr: n.serverErr, ServerSeen: n.serverSeen,
		Version: n.member.Version,
	}
	names := map[api.NodeKey]string{}
	for _, nd := range n.member.Nodes {
		names[nd.Key] = nd.Name
	}
	peers := map[api.NodeKey]bool{}
	for _, f := range n.member.Folders {
		if !slices.Contains(f.Members, self) {
			continue
		}
		fi := FolderInfo{Name: f.Name, ID: f.ID, Keep: f.Keep}
		for _, lf := range local {
			if lf.Name == f.Name {
				fi.Path, fi.Attached = lf.Path, true
			}
		}
		for _, k := range f.Members {
			name := names[k]
			if name == "" {
				name = string(k)
			}
			fi.Members = append(fi.Members, name)
			if k != self && fi.Attached {
				peers[k] = true
			}
		}
		if f.Keep != nil {
			fi.Keeper = slices.Contains(f.Keep.Keepers, self)
		}
		st.Folders = append(st.Folders, fi)
	}
	for _, nd := range n.member.Nodes {
		if peers[nd.Key] {
			st.Peers = append(st.Peers, PeerInfo{Name: nd.Name, Device: nd.Device, Connected: n.connected[nd.Device]})
		}
	}
	return st
}
