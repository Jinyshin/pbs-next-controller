package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"pbs-next-controller/internal/controller"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"
)

const (
	hybridGuard = "pbs_next_hybrid_runjob"
	hybridSync  = "pbs_next_hybrid_exechost_periodic"
)

// Both hook configs must belong exclusively to the mapped hybrid pool.
// Existing sites must explicitly migrate their hooks before opting in.
type hybridPolicy struct {
	Hosts   []string `json:"hybrid_vnodes"`
	Enabled []string `json:"k8s_enabled_vnodes"`
}

func (p hybridPolicy) permits(host string) bool {
	return len(p.Enabled) == 1 && p.Enabled[0] == host
}

func parseHybridPolicy(raw []byte, host string) (hybridPolicy, error) {
	var p hybridPolicy
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if !json.Valid(raw) || d.Decode(&p) != nil || len(p.Hosts) != 1 ||
		p.Hosts[0] != host || p.Enabled == nil || (len(p.Enabled) > 0 && !p.permits(host)) {
		return hybridPolicy{}, errors.New("unexpected hybrid config, refusing to overwrite")
	}
	return p, nil
}

func hybridReady(n *corev1.Node) bool {
	if n == nil || n.UID == "" || n.DeletionTimestamp != nil || n.Spec.Unschedulable ||
		n.Labels[corev1.LabelHostname] != n.Name {
		return false
	}
	for _, c := range n.Status.Conditions {
		if c.Type == corev1.NodeReady {
			return c.Status == corev1.ConditionTrue
		}
	}
	return false
}

func hybridChanged(a, b *corev1.Node) bool {
	return a.UID != b.UID || hybridReady(a) != hybridReady(b) ||
		a.Annotations[hybridRecheck] != b.Annotations[hybridRecheck]
}

// An optional operator nudge after PBS-only failover. The annotation carries
// no permissions, host, command or desired state. Always reread the Node.
const hybridRecheck = "pbs-next.io/hybrid-recheck"

var errHybridUnstable = errors.New("PBS leadership uncertain during hybrid change")

// The Kubernetes Lease continues to own all Pod/Job work and resource sync.
// Only this handler runs on both hosts, with PBS deciding local authority.
type hybridRunnable struct{ manager.RunnableFunc }

func (hybridRunnable) NeedLeaderElection() bool { return false }

var _ manager.LeaderElectionRunnable = hybridRunnable{}

func hybridMode(mode string) (bool, error) {
	switch mode {
	case "", "observe":
		return false, nil
	case "apply":
		return true, nil
	default:
		return false, errors.New("PBS_HYBRID_MODE must be observe or apply")
	}
}

// Only fixed hook names, never arbitrary qmgr expressions from node metadata.
type hybridWatch struct {
	node, host, qmgr string
	local            string
	apply            bool
	probe            func(context.Context) (string, error)
	reader           client.Reader
	active           func(context.Context) (string, error)
	command          func(context.Context, string, []byte) ([]byte, error)
}

func (w *hybridWatch) runQMGR(ctx context.Context, op string, input []byte) ([]byte, error) {
	if w.local == "" || (!w.apply && (input != nil || !strings.HasPrefix(op, "export hook "))) {
		return nil, errors.New("hybrid command outside local mode")
	}
	cmd := exec.CommandContext(ctx, w.qmgr, "-c", op, w.local)
	if input != nil {
		cmd.Stdin = bytes.NewReader(input)
	}
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("qmgr %s: %w", op, err)
	}
	return out, nil
}

func (w *hybridWatch) read(ctx context.Context, hook string) (hybridPolicy, error) {
	raw, err := w.command(ctx, "export hook "+hook+" application/x-config default", nil)
	if err != nil {
		return hybridPolicy{}, err
	}
	return parseHybridPolicy(raw, w.host)
}

func (w *hybridWatch) nodeState(ctx context.Context) (bool, string, error) {
	var node corev1.Node
	err := w.reader.Get(ctx, client.ObjectKey{Name: w.node}, &node)
	if apierrors.IsNotFound(err) {
		return false, "", nil
	}
	return hybridReady(&node), string(node.UID), err
}

func (w *hybridWatch) reconcile(ctx context.Context) error {
	// Probe only on a wakeup. A remote owner is a normal skip, not an error.
	server, err := w.probe(ctx)
	if err != nil {
		return err
	}
	if server == "" || w.local == "" {
		return errors.New("missing local or active PBS host")
	}
	if server != w.local {
		log.Printf("Hybrid %s local=%s active=%s remote, skipping qmgr", w.host, w.local, server)
		return nil
	}
	want, uid, err := w.nodeState(ctx)
	if err != nil {
		return err
	}
	// Read both policies before any import, including for a partial update.
	order := []string{hybridGuard, hybridSync}
	if want {
		order[0], order[1] = order[1], order[0]
	}
	var policies [2]hybridPolicy
	for i, hook := range order {
		policies[i], err = w.read(ctx, hook)
		if err != nil {
			return err
		}
	}
	changed := 0
	for i, hook := range order {
		p := policies[i]
		if p.permits(w.host) == want {
			continue
		}
		changed++
		if !w.apply {
			continue
		}
		// Drain the server guard first. Open it only after sync is verified.
		// Re-read after the first import so a concurrent change cannot be
		// mistaken for a completed pair.
		if i == 1 {
			first, err := w.read(ctx, order[0])
			if err != nil || first.permits(w.host) != want {
				return errors.New("first hybrid policy changed during update")
			}
		}
		now, err := w.read(ctx, hook)
		if err != nil || now.permits(w.host) != p.permits(w.host) {
			return errors.New("hybrid policy changed before import")
		}
		if current, err := w.active(ctx); err != nil || current != w.local {
			return errHybridUnstable
		}
		if ready, id, err := w.nodeState(ctx); err != nil || ready != want || id != uid {
			return errors.New("hybrid node changed during update")
		}
		p.Enabled = []string{}
		if want {
			p.Enabled = []string{w.host}
		}
		raw, err := json.Marshal(p)
		if err != nil {
			return err
		}
		if _, err = w.command(ctx, "import hook "+hook+" application/x-config default -", append(raw, '\n')); err != nil {
			return err
		}
		got, err := w.read(ctx, hook)
		if err != nil || got.permits(w.host) != want {
			return fmt.Errorf("hybrid readback failed for %s", hook)
		}
		log.Printf("Hybrid %s %s K8s enabled=%t", w.host, hook, want)
	}
	if current, err := w.probe(ctx); err != nil || current != server {
		return errors.New("PBS host changed while checking hybrid policy")
	}
	log.Printf("Hybrid %s local=%s apply=%t requested=%t differences=%d", w.host, w.local, w.apply, want, changed)
	return nil
}

func setupHybridWatch(mgr manager.Manager, ha *controller.HAReadiness, probe func(context.Context) (string, error), dir string, typed bool) error {
	raw := os.Getenv("PBS_HYBRID_WATCH")
	if raw == "" {
		return nil
	}
	apply, err := hybridMode(os.Getenv("PBS_HYBRID_MODE"))
	if err != nil {
		return err
	}
	local, err := os.Hostname()
	local = strings.ToLower(strings.TrimSuffix(local, "."))
	if err != nil || len(validation.IsDNS1123Subdomain(local)) != 0 || probe == nil {
		return errors.New("invalid hybrid local hostname or PBS probe")
	}
	node, host, ok := strings.Cut(raw, "=")
	if !ok || len(validation.IsDNS1123Subdomain(node)) != 0 ||
		len(validation.IsDNS1123Subdomain(host)) != 0 || !filepath.IsAbs(dir) || !typed || ha == nil {
		return errors.New("PBS_HYBRID_WATCH requires node=vnode, absolute PBS bin, workload types and HA")
	}
	w := &hybridWatch{node: node, host: host, reader: mgr.GetAPIReader(), active: ha.Check,
		local: local, apply: apply, probe: probe,
		qmgr: filepath.Join(dir, "qmgr")}
	w.command = w.runQMGR
	run := manager.RunnableFunc(func(ctx context.Context) error {
		informer, err := mgr.GetCache().GetInformer(ctx, &corev1.Node{})
		if err != nil {
			return err
		}
		// A single coalescing wakeup; all I/O stays off the informer thread.
		dirty := make(chan struct{}, 1)
		wake := func() {
			select {
			case dirty <- struct{}{}:
			default:
			}
		}
		notify := func(obj interface{}) {
			if key, err := cache.DeletionHandlingMetaNamespaceKeyFunc(obj); err == nil && key == node {
				wake()
			}
		}
		h, err := informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
			AddFunc: notify, DeleteFunc: notify,
			UpdateFunc: func(old, cur interface{}) {
				a, b := old.(*corev1.Node), cur.(*corev1.Node)
				if b.Name == node && hybridChanged(a, b) {
					wake()
				}
			},
		})
		if err != nil {
			return err
		}
		defer informer.RemoveEventHandler(h)
		// Bootstrap even if the mapped node is missing. Observe election once.
		elected := mgr.Elected()
		wake()
		var retry <-chan time.Time
		delay := 5 * time.Second
		for {
			select {
			case <-ctx.Done():
				return nil
			case <-elected:
				elected = nil
			case <-dirty:
			case <-retry:
			}
			attempt, cancel := context.WithTimeout(ctx, 25*time.Second)
			err := w.reconcile(attempt)
			cancel()
			if err != nil && ctx.Err() == nil {
				// Keep stability retries within HA's 30s observation gap even
				// when the standby has no ResourceSync tick.
				if errors.Is(err, errHybridUnstable) {
					delay = min(delay, 10*time.Second)
				}
				log.Printf("Hybrid %s retry in %s: %v", host, delay, err)
				retry = time.After(delay)
				delay = min(delay*2, 2*time.Minute)
				continue
			}
			retry = nil
			delay = 5 * time.Second
		}
	})
	return mgr.Add(hybridRunnable{RunnableFunc: run})
}
