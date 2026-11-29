// Command checker verifies key-value histories recorded by the Java fault
// harness for linearizability, using Porcupine.
//
// Usage:
//
//	checker [-timeout 60s] [-viz dir] history.json [history.json ...]
//	checker [-timeout 60s] [-viz dir] histories/            (every *.json inside)
//
// Each history is partitioned by key (P-compositionality: a history is
// linearizable iff every per-key sub-history is), which keeps the search
// small. Exit status: 0 all linearizable, 1 a violation, 2 usage/IO error,
// 3 some check timed out (inconclusive) but none failed.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/anishathalye/porcupine"
)

// Op is one client operation as written by raftkv.harness.History.
type Op struct {
	Client       int    `json:"client"`
	Kind         string `json:"op"` // get | put | delete | cas
	Key          string `json:"key"`
	Value        string `json:"value"`
	Expected     string `json:"expected"`
	ExpectAbsent bool   `json:"expectAbsent"`
	Call         int64  `json:"call"`
	Return       int64  `json:"return"`
	Unknown      bool   `json:"unknown"` // timed out: may or may not have taken effect
	Ok           bool   `json:"ok"`
	Found        bool   `json:"found"`
	Result       string `json:"result"`
}

type History struct {
	Seed int64 `json:"seed"`
	Bugs string `json:"bugs"`
	Ops  []Op  `json:"ops"`
}

type input struct {
	kind, key, value, expected string
	expectAbsent               bool
}

type output struct {
	unknown, ok, found bool
	value              string
}

// state of one key
type state struct {
	exists bool
	value  string
}

var kvModel = porcupine.Model{
	Partition: func(history []porcupine.Operation) [][]porcupine.Operation {
		byKey := map[string][]porcupine.Operation{}
		for _, op := range history {
			k := op.Input.(input).key
			byKey[k] = append(byKey[k], op)
		}
		keys := make([]string, 0, len(byKey))
		for k := range byKey {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		out := make([][]porcupine.Operation, 0, len(keys))
		for _, k := range keys {
			out = append(out, byKey[k])
		}
		return out
	},
	Init: func() interface{} { return state{} },
	Step: func(s, in, out interface{}) (bool, interface{}) {
		st, i, o := s.(state), in.(input), out.(output)
		switch i.kind {
		case "get":
			if o.unknown {
				return true, st
			}
			return o.found == st.exists && (!st.exists || o.value == st.value), st
		case "put":
			return true, state{true, i.value}
		case "delete":
			if !o.unknown && o.ok != st.exists {
				return false, st
			}
			return true, state{}
		case "cas":
			match := (i.expectAbsent && !st.exists) || (!i.expectAbsent && st.exists && st.value == i.expected)
			if !o.unknown && o.ok != match {
				return false, st
			}
			if match {
				return true, state{true, i.value}
			}
			return true, st
		}
		return false, st
	},
	Equal: func(a, b interface{}) bool { return a.(state) == b.(state) },
	DescribeOperation: func(in, out interface{}) string {
		i, o := in.(input), out.(output)
		res := "?"
		if !o.unknown {
			switch i.kind {
			case "get":
				if o.found {
					res = fmt.Sprintf("%q", o.value)
				} else {
					res = "absent"
				}
			default:
				res = fmt.Sprintf("ok=%v", o.ok)
			}
		}
		switch i.kind {
		case "get":
			return fmt.Sprintf("get(%s) -> %s", i.key, res)
		case "put":
			return fmt.Sprintf("put(%s, %q) -> %s", i.key, i.value, res)
		case "delete":
			return fmt.Sprintf("delete(%s) -> %s", i.key, res)
		default:
			exp := fmt.Sprintf("%q", i.expected)
			if i.expectAbsent {
				exp = "absent"
			}
			return fmt.Sprintf("cas(%s, %s -> %q) -> %s", i.key, exp, i.value, res)
		}
	},
	DescribeState: func(s interface{}) string {
		st := s.(state)
		if !st.exists {
			return "absent"
		}
		return fmt.Sprintf("%q", st.value)
	},
}

func toOperations(h History) []porcupine.Operation {
	ops := make([]porcupine.Operation, 0, len(h.Ops))
	for _, op := range h.Ops {
		if op.Unknown && op.Kind == "get" {
			continue // a read with no answer constrains nothing
		}
		ret := op.Return
		if op.Unknown {
			ret = math.MaxInt64 // may take effect at any point after its call
		}
		ops = append(ops, porcupine.Operation{
			ClientId: op.Client,
			Input:    input{op.Kind, op.Key, op.Value, op.Expected, op.ExpectAbsent},
			Call:     op.Call,
			Output:   output{op.Unknown, op.Ok, op.Found, op.Result},
			Return:   ret,
		})
	}
	return ops
}

type result struct {
	file    string
	seed    int64
	ops     int
	outcome porcupine.CheckResult
	elapsed time.Duration
	err     error
}

func main() {
	timeout := flag.Duration("timeout", 60*time.Second, "per-history check timeout")
	vizDir := flag.String("viz", "", "write an HTML visualization of each failing history here")
	quiet := flag.Bool("q", false, "only print failures and the summary")
	flag.Parse()
	files, err := collect(flag.Args())
	if err != nil || len(files) == 0 {
		fmt.Fprintln(os.Stderr, "usage: checker [-timeout d] [-viz dir] history.json|dir ...", err)
		os.Exit(2)
	}

	results := make([]result, len(files))
	var wg sync.WaitGroup
	sem := make(chan struct{}, runtime.NumCPU())
	for i, f := range files {
		wg.Add(1)
		go func(i int, f string) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			results[i] = check(f, *timeout, *vizDir)
		}(i, f)
	}
	wg.Wait()

	var ok, bad, unknown, failedIO, totalOps int
	for _, r := range results {
		totalOps += r.ops
		switch {
		case r.err != nil:
			failedIO++
			fmt.Printf("ERROR   %s: %v\n", r.file, r.err)
		case r.outcome == porcupine.Ok:
			ok++
			if !*quiet {
				fmt.Printf("OK      seed=%d ops=%d %v\n", r.seed, r.ops, r.elapsed.Round(time.Millisecond))
			}
		case r.outcome == porcupine.Illegal:
			bad++
			fmt.Printf("ILLEGAL seed=%d ops=%d file=%s\n", r.seed, r.ops, r.file)
		default:
			unknown++
			fmt.Printf("TIMEOUT seed=%d ops=%d file=%s\n", r.seed, r.ops, r.file)
		}
	}
	fmt.Printf("checked %d histories (%d operations): %d linearizable, %d violations, %d inconclusive, %d errors\n",
		len(results), totalOps, ok, bad, unknown, failedIO)
	switch {
	case failedIO > 0:
		os.Exit(2)
	case bad > 0:
		os.Exit(1)
	case unknown > 0:
		os.Exit(3)
	}
}

func check(file string, timeout time.Duration, vizDir string) result {
	data, err := os.ReadFile(file)
	if err != nil {
		return result{file: file, err: err}
	}
	var h History
	if err := json.Unmarshal(data, &h); err != nil {
		return result{file: file, err: err}
	}
	ops := toOperations(h)
	start := time.Now()
	res, info := porcupine.CheckOperationsVerbose(kvModel, ops, timeout)
	r := result{file: file, seed: h.Seed, ops: len(ops), outcome: res, elapsed: time.Since(start)}
	if res == porcupine.Illegal && vizDir != "" {
		_ = os.MkdirAll(vizDir, 0o755)
		out := filepath.Join(vizDir, strings.TrimSuffix(filepath.Base(file), ".json")+".html")
		if err := porcupine.VisualizePath(kvModel, info, out); err == nil {
			fmt.Printf("        visualization: %s\n", out)
		}
	}
	return r
}

func collect(args []string) ([]string, error) {
	var files []string
	for _, a := range args {
		st, err := os.Stat(a)
		if err != nil {
			return nil, err
		}
		if !st.IsDir() {
			files = append(files, a)
			continue
		}
		matches, err := filepath.Glob(filepath.Join(a, "*.json"))
		if err != nil {
			return nil, err
		}
		files = append(files, matches...)
	}
	sort.Strings(files)
	return files, nil
}
