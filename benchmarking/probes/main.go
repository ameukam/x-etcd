// Copyright The Kubernetes Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Command probes creates a go build -overlay for the local headroom study
// and watch registration schedules. Neither exists in an ordinary build.
package main

import (
	"encoding/json"
	"fmt"
	"go/format"
	"log"
	"os"
	"path/filepath"
	"strings"
)

// One process hosts one voter. Keep measurements out of the replicated state.
const counters = `
var headroom struct {
    calls, syncNS, delayNS atomic.Uint64
    proposals, requests, applies, operations, applyNS atomic.Uint64
}

func headroomSync(f walFile) error {
    start := time.Now()
    err := syncWALFile(f)
    headroom.syncNS.Add(uint64(time.Since(start)))
    headroom.calls.Add(1)
    if headroomDelay {
        start = time.Now()
        time.Sleep(4*time.Millisecond)
        headroom.delayNS.Add(uint64(time.Since(start)))
    }
    return err
}

func headroomMetrics(b *strings.Builder) {
    fmt.Fprintf(b, "headroom_sync_calls %d\nheadroom_sync_ns %d\nheadroom_delay_ns %d\n",
        headroom.calls.Load(), headroom.syncNS.Load(), headroom.delayNS.Load())
    fmt.Fprintf(b, "headroom_proposals %d\nheadroom_requests %d\nheadroom_applies %d\nheadroom_operations %d\nheadroom_apply_ns %d\n",
        headroom.proposals.Load(), headroom.requests.Load(), headroom.applies.Load(), headroom.operations.Load(), headroom.applyNS.Load())
    fmt.Fprintf(b, "headroom_writer_ns %d\nheadroom_stage_ns %d\nheadroom_publish_ns %d\n",
        mvcc.StudyWriter.Load(), mvcc.StudyStage.Load(), mvcc.StudyPublish.Load())
}
`

// Fail closed if a measurement site moves or becomes ambiguous.
func replace(src, old, next string) string {
	if strings.Count(src, old) != 1 {
		log.Fatalf("expected one probe site for %q", old)
	}
	return strings.Replace(src, old, next, 1)
}

func instrument(name, src string) string {
	switch name {
	case "server/watch.go":
		src = replace(src, "type watchHub struct {", "type watchHub struct {\n creationCut func(string, int64)")
		const scan = "events, curRev, compactRev, herr := s.store.ScanHistory(cr.StartRevision, cr.Key, cr.RangeEnd, cr.PrevKv)"
		const publish = "batch := []*pb.WatchResponse{{\n\t\t\t\t\tHeader:  s.header(curRev),"
		src = replace(src, scan, scan+`
			if s.watches.creationCut != nil { s.watches.creationCut("scanned", id) }`)
		return replace(src, publish, `if s.watches.creationCut != nil { s.watches.creationCut("publishing", id) }
			`+publish)
	case "server/raft_wal.go":
		return replace(src, "if syncWrite {\n\t\treturn syncWALFile(w.curFile)",
			"if syncWrite {\n\t\treturn headroomSync(w.curFile)") + `
var headroomDelay = os.Getenv("HEADROOM_DELAY") == "1"
`
	case "server/raft.go":
		src = replace(src, "err := rn.node.Propose(rn.stopCtx, payload)", `
            headroom.proposals.Add(1)
            headroom.requests.Add(uint64(n))
            err := rn.node.Propose(rn.stopCtx, payload)`)
		return replace(src, "results, batchErr := rn.server.store.ApplyBatch(kvOps, extraOps...)", `
            start := time.Now()
            results, batchErr := rn.server.store.ApplyBatch(kvOps, extraOps...)
            headroom.applyNS.Add(uint64(time.Since(start)))
            headroom.applies.Add(1)
            headroom.operations.Add(uint64(len(kvOps)))`) + counters
	case "server/http.go":
		const site = `fmt.Fprintf(&b, "# TYPE etcd_server_feature_gate gauge\n")`
		return replace(src, site, "headroomMetrics(&b)\n"+site)
	case "mvcc/store.go":
		const site = "func (s *Store) ApplyBatch("
		const end = "// DeleteKeysDistinctRevs "
		before, rest, ok := strings.Cut(src, site)
		body, after, found := strings.Cut(rest, end)
		if !ok || !found {
			log.Fatal("missing ApplyBatch boundaries")
		}
		body = replace(body, "s.writeMu.Lock()\n\ts.mu.Lock()", `
            wait := time.Now()
            s.writeMu.Lock()
            StudyWriter.Add(uint64(time.Since(wait)))
            wait = time.Now()
            s.mu.Lock()
            StudyStage.Add(uint64(time.Since(wait)))`)
		body = replace(body, "s.mu.Lock()\n\t\t\trunApply()", `
            wait = time.Now()
            s.mu.Lock()
            StudyPublish.Add(uint64(time.Since(wait)))
            runApply()`)
		return before + site + body + end + after + "\nvar StudyWriter, StudyStage, StudyPublish atomic.Uint64\n"
	default:
		panic(name)
	}
}

func main() {
	if len(os.Args) != 2 {
		log.Fatal("usage: go run ./benchmarking/probes NEW_DIRECTORY")
	}
	dir, err := filepath.Abs(os.Args[1])
	if err != nil {
		log.Fatal(err)
	}
	if err := os.Mkdir(dir, 0700); err != nil {
		log.Fatal(err)
	}
	files := make(map[string]string)
	for _, name := range []string{"server/raft_wal.go", "server/raft.go", "server/http.go", "mvcc/store.go", "server/watch.go"} {
		data, err := os.ReadFile(name)
		if err != nil {
			log.Fatal(err)
		}
		out, err := format.Source([]byte(instrument(name, string(data))))
		if err != nil {
			log.Fatalf("instrument %s: %v", name, err)
		}
		path := filepath.Join(dir, filepath.Base(name))
		if err := os.WriteFile(path, out, 0600); err != nil {
			log.Fatal(err)
		}
		if name == "server/watch.go" {
			writeOverlay(filepath.Join(dir, "watch.json"), map[string]string{
				name:                           path,
				"server/watch_handoff_test.go": "benchmarking/probes/testdata/watch_handoff_test.go",
			})
		} else {
			files[name] = path
		}
	}
	path := filepath.Join(dir, "overlay.json")
	writeOverlay(path, files)
	fmt.Println(path)
}

func writeOverlay(path string, files map[string]string) {
	data, err := json.Marshal(map[string]any{"Replace": files})
	if err != nil {
		log.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0600); err != nil {
		log.Fatal(err)
	}
}
