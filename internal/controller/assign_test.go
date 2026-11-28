package controller

import (
	"fmt"
	"testing"

	"github.com/MouryaReddy5/distributed-log/internal/protocol"
)

func TestAssignEveryPartitionExactlyOnce(t *testing.T) {
	counts := map[string]int{"a": 7, "b": 3, "c": 1}
	parts := func(t string) int { return counts[t] }
	for _, strategy := range []string{"range", "roundrobin"} {
		for members := 1; members <= 9; members++ {
			t.Run(fmt.Sprintf("%s/%d", strategy, members), func(t *testing.T) {
				subs := map[string][]string{}
				for i := 0; i < members; i++ {
					subs[fmt.Sprintf("m%d", i)] = []string{"a", "b", "c"}
				}
				got := Assign(strategy, subs, parts)
				owner := map[protocol.TopicPartition]string{}
				for m, tps := range got {
					for _, tp := range tps {
						if o, dup := owner[tp]; dup {
							t.Fatalf("%v given to %s and %s", tp, o, m)
						}
						owner[tp] = m
					}
				}
				if len(owner) != 11 {
					t.Fatalf("assigned %d of 11 partitions", len(owner))
				}
				if strategy == "roundrobin" {
					// Round-robin over all 11 partitions: sizes differ by at most one.
					lo, hi := 1<<30, 0
					for i := 0; i < members; i++ {
						n := len(got[fmt.Sprintf("m%d", i)])
						lo, hi = min(lo, n), max(hi, n)
					}
					if hi-lo > 1 {
						t.Fatalf("unbalanced: min %d max %d", lo, hi)
					}
				}
			})
		}
	}
}

func TestAssignRespectsSubscriptions(t *testing.T) {
	counts := map[string]int{"a": 4, "b": 4}
	subs := map[string][]string{"x": {"a"}, "y": {"a", "b"}, "z": {"b"}}
	for _, strategy := range []string{"range", "roundrobin"} {
		got := Assign(strategy, subs, func(t string) int { return counts[t] })
		total := 0
		for m, tps := range got {
			for _, tp := range tps {
				ok := false
				for _, s := range subs[m] {
					ok = ok || s == tp.Topic
				}
				if !ok {
					t.Fatalf("%s: %s got %v but is not subscribed", strategy, m, tp)
				}
				total++
			}
		}
		if total != 8 {
			t.Fatalf("%s: assigned %d of 8", strategy, total)
		}
	}
}

func TestRangeAssignmentIsContiguous(t *testing.T) {
	got := Assign("range", map[string][]string{"m1": {"t"}, "m2": {"t"}, "m3": {"t"}},
		func(string) int { return 8 })
	want := map[string][]int32{"m1": {0, 1, 2}, "m2": {3, 4, 5}, "m3": {6, 7}}
	for m, ps := range want {
		if len(got[m]) != len(ps) {
			t.Fatalf("%s got %v want %v", m, got[m], ps)
		}
		for i, p := range ps {
			if got[m][i].Partition != p {
				t.Fatalf("%s got %v want %v", m, got[m], ps)
			}
		}
	}
}
