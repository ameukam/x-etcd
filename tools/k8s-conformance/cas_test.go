package k8sconformance

import (
	"context"
	"flag"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/kubernetes"
	"k8s.io/apimachinery/pkg/api/apitesting"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/apiserver/pkg/apis/example"
	examplev1 "k8s.io/apiserver/pkg/apis/example/v1"
	"k8s.io/apiserver/pkg/storage"
	"k8s.io/apiserver/pkg/storage/etcd3"
	storagetesting "k8s.io/apiserver/pkg/storage/testing"
	"k8s.io/apiserver/pkg/storage/value"
)

type mutableTransformer struct {
	tr value.Transformer
}

func (m *mutableTransformer) TransformFromStorage(ctx context.Context, data []byte, dataCtx value.Context) ([]byte, bool, error) {
	return m.tr.TransformFromStorage(ctx, data, dataCtx)
}

func (m *mutableTransformer) TransformToStorage(ctx context.Context, data []byte, dataCtx value.Context) ([]byte, error) {
	return m.tr.TransformToStorage(ctx, data, dataCtx)
}

type wrapStore struct {
	storage.Interface
	mt *mutableTransformer
}

func (w *wrapStore) UpdatePrefixTransformer(modifier storagetesting.PrefixTransformerModifier) func() {
	orig := w.mt.tr.(*storagetesting.PrefixTransformer)
	cp := *orig
	w.mt.tr = modifier(&cp)
	return func() {
		w.mt.tr = orig
	}
}

func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	_ = l.Close()
	return port
}

var etcdControl = flag.String("etcd-control", "", "use this upstream etcd binary instead of x-etcd")

func storeBinary(t *testing.T) string {
	t.Helper()
	if *etcdControl != "" {
		return *etcdControl
	}
	if bin := os.Getenv("XETCD_BIN"); bin != "" {
		return bin
	}
	bin := filepath.Join(t.TempDir(), "x-etcd")
	cmd := exec.Command("go", "build", "-o", bin, "./cmd/x-etcd")
	cmd.Dir = filepath.Join("..", "..")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build x-etcd: %v\n%s", err, out)
	}
	return bin
}

func checkStoredKey(cli *clientv3.Client, prefix string) storagetesting.KeyValidation {
	return func(ctx context.Context, t *testing.T, key string) {
		t.Helper()
		fullKey := prefix + "/" + strings.TrimPrefix(key, "/")
		resp, err := cli.Get(ctx, fullKey)
		if err != nil {
			t.Fatalf("checkStoredKey Get(%q): %v", fullKey, err)
		}
		if len(resp.Kvs) != 1 || len(resp.Kvs[0].Value) == 0 {
			t.Fatalf("checkStoredKey Get(%q): expected 1 non-empty kv, got %d", fullKey, len(resp.Kvs))
		}
	}
}

func startStore(t *testing.T, bin string) (context.Context, *wrapStore, *kubernetes.Client) {
	t.Helper()
	kcli := startClient(t, bin)
	return context.Background(), newPodStore(t, kcli, nil), kcli
}

func startClient(t *testing.T, bin string) *kubernetes.Client {
	t.Helper()
	port := freePort(t)
	addr := fmt.Sprintf("127.0.0.1:%d", port)
	dataDir := filepath.Join(t.TempDir(), "pebble")
	args := []string{"--backend=pebble", "--data-dir=" + dataDir, "--listen-client-urls=" + addr}
	if *etcdControl != "" {
		peer := fmt.Sprintf("http://127.0.0.1:%d", freePort(t))
		args = []string{"--data-dir=" + dataDir, "--listen-client-urls=http://" + addr,
			"--advertise-client-urls=http://" + addr, "--listen-peer-urls=" + peer,
			"--initial-advertise-peer-urls=" + peer, "--initial-cluster=default=" + peer}
	}
	cmd := exec.Command(bin, args...)
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("start %s: %v", bin, err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})

	var kcli *kubernetes.Client
	var err error
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); {
		kcli, err = kubernetes.New(clientv3.Config{Endpoints: []string{"http://" + addr}, DialTimeout: time.Second})
		if err == nil {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			_, gerr := kcli.Client.Get(ctx, "/ping")
			cancel()
			if gerr == nil {
				break
			}
			_ = kcli.Close()
			kcli = nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	if kcli == nil {
		t.Fatalf("failed to connect to %s at %s: %v", bin, addr, err)
	}
	t.Cleanup(func() { _ = kcli.Close() })
	return kcli
}

func newPodStore(t *testing.T, kcli *kubernetes.Client, compactor etcd3.Compactor) *wrapStore {
	t.Helper()
	scheme := runtime.NewScheme()
	_ = example.AddToScheme(scheme)
	_ = examplev1.AddToScheme(scheme)
	codecs := serializer.NewCodecFactory(scheme)
	codec := apitesting.TestStorageCodec(codecs, examplev1.SchemeGroupVersion)
	mt := &mutableTransformer{tr: storagetesting.NewPrefixTransformer([]byte("k8s:enc:"), false)}
	ver := storage.APIObjectVersioner{}

	s, err := etcd3.New(
		kcli,
		compactor,
		codec,
		func() runtime.Object { return &example.Pod{} },
		func() runtime.Object { return &example.PodList{} },
		"/registry",
		"/pods",
		schema.GroupResource{Resource: "pods"},
		mt,
		etcd3.NewDefaultLeaseManagerConfig(),
		etcd3.NewDefaultDecoder(codec, ver),
		ver,
	)
	if err != nil {
		t.Fatalf("etcd3.New: %v", err)
	}
	t.Cleanup(s.Close)
	return &wrapStore{Interface: s, mt: mt}
}

// Both backends run the same five upstream storage cases and a separate v3
// client probe. Nothing else writes the probe key in its fresh directory.
func TestUpstreamGuaranteedUpdateSuite(t *testing.T) {
	bin := storeBinary(t)
	t.Run("RunTestGuaranteedUpdate", func(t *testing.T) {
		ctx, ws, kcli := startStore(t, bin)
		storagetesting.RunTestGuaranteedUpdate(ctx, t, ws, checkStoredKey(kcli.Client, "/registry"))
	})
	t.Run("RunTestGuaranteedUpdateWithTTL", func(t *testing.T) {
		ctx, ws, _ := startStore(t, bin)
		storagetesting.RunTestGuaranteedUpdateWithTTL(ctx, t, ws)
	})
	t.Run("RunTestGuaranteedUpdateChecksStoredData", func(t *testing.T) {
		ctx, ws, _ := startStore(t, bin)
		storagetesting.RunTestGuaranteedUpdateChecksStoredData(ctx, t, ws)
	})
	t.Run("RunTestGuaranteedUpdateWithConflict", func(t *testing.T) {
		ctx, ws, _ := startStore(t, bin)
		storagetesting.RunTestGuaranteedUpdateWithConflict(ctx, t, ws)
	})
	t.Run("RunTestGuaranteedUpdateWithSuggestionAndConflict", func(t *testing.T) {
		ctx, ws, _ := startStore(t, bin)
		storagetesting.RunTestGuaranteedUpdateWithSuggestionAndConflict(ctx, t, ws)
	})
	t.Run("ClientRevisionConflict", func(t *testing.T) {
		_, _, kcli := startStore(t, bin)
		cli := kcli.Client
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		const key = "/registry/leases/kube-node-lease/probe"
		a, err := cli.Put(ctx, key, "first")
		if err != nil {
			t.Fatal(err)
		}
		b, err := cli.Put(ctx, key, "second")
		if err != nil {
			t.Fatal(err)
		}
		r, err := cli.Txn(ctx).If(clientv3.Compare(clientv3.ModRevision(key), "=", a.Header.Revision)).
			Then(clientv3.OpPut(key, "stale")).Else(clientv3.OpGet(key)).Commit()
		if err != nil {
			t.Fatal(err)
		}
		if r.Succeeded || len(r.Responses) != 1 || r.Header.Revision != b.Header.Revision {
			t.Fatalf("stale comparison did not take read-only failure branch: %v", r)
		}
		current := r.Responses[0].GetResponseRange()
		if current == nil || len(current.Kvs) != 1 || string(current.Kvs[0].Value) != "second" ||
			current.Kvs[0].ModRevision != b.Header.Revision {
			t.Fatalf("incorrect conflict value or revision: %v", current)
		}
		old, err := cli.Get(ctx, key, clientv3.WithRev(a.Header.Revision))
		if err != nil {
			t.Fatal(err)
		}
		if len(old.Kvs) != 1 || string(old.Kvs[0].Value) != "first" || old.Kvs[0].ModRevision != a.Header.Revision {
			t.Fatalf("incorrect historical value or revision: %v", old)
		}
	})
}
