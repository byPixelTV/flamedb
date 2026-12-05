package query

import (
	"strings"
	"testing"

	"github.com/byPixelTV/flamedb/internal/aggregates"
	"github.com/byPixelTV/flamedb/internal/storage"
)

func TestDeleteLinkedEvents(t *testing.T) {
	store, err := storage.Open(t.TempDir(), "none")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	board := aggregates.New(store.DB())
	exec := NewExecutor(store, board)
	run := func(line string) *Result {
		t.Helper()
		return runLinkedQuery(t, exec, line)
	}

	run(`WRITE smp:kills 4 player="other-tag" synced="yes" lb="alex" lb.season="team" ts=101`)
	run(`WRITE smp:kills 9 player="alex" synced="yes" ts=102`)
	first, err := Parse(`WRITE smp:kills 3 keep="yes" lb="alex" lb.season="team" ts=103`)
	if err != nil {
		t.Fatal(err)
	}
	second, err := Parse(`WRITE smp:kills -3 negative="yes" lb="alex" ts=104`)
	if err != nil {
		t.Fatal(err)
	}
	result, err := exec.ExecuteBatch([]*Query{first, second})
	if err != nil || result.Accepted != 2 {
		t.Fatalf("batch: %+v %v", result, err)
	}
	run(`SET_EVENT smp:kills 101 40`)
	cmd := `DELETE smp:kills WHERE synced="yes" SYNC_LEADERBOARD LEGACY_ENTITY_TAG "player"`
	preview := run(cmd + " DRY_RUN").Delete
	if !preview.DryRun || preview.Events != 2 || preview.ScoresAdjusted != 2 || preview.LeaderboardEntries != 0 || preview.UnmappedEvents != 0 {
		t.Fatal(preview)
	}
	if score := run("SCORE smp:kills alex").Ranking.Score; score == nil || *score != 4 {
		t.Fatalf("preview changed default score: %v", score)
	}
	operation := cmd + " __replica __op=" + strings.Repeat("a", 32)
	deleted := run(operation).Delete
	if deleted.Events != 2 || deleted.ScoresAdjusted != 2 {
		t.Fatal(deleted)
	}
	if duplicate := run(operation).Delete; duplicate.Events != 0 || duplicate.ScoresAdjusted != 0 {
		t.Fatal("replica replay applied twice", duplicate)
	}
	// The zero score still has a +3 and -3 contribution. It remains so
	// either contribution can be retracted independently.
	if score := run("SCORE smp:kills alex").Ranking.Score; score == nil || *score != 0 {
		t.Fatalf("default score after deleting original 4, not edited 40: %v", score)
	}
	if score := run("SCORE smp:kills team BOARD season").Ranking.Score; score == nil || *score != 3 {
		t.Fatalf("named score: %v", score)
	}
	run(`DELETE smp:kills WHERE negative="yes" SYNC_LEADERBOARD`)
	if score := run("SCORE smp:kills alex").Ranking.Score; score == nil || *score != 3 {
		t.Fatalf("retracting a negative contribution: %v", score)
	}
	last := run(`DELETE smp:kills WHERE keep="yes" SYNC_LEADERBOARD`).Delete
	if last.LeaderboardEntries != 2 || len(run("LEADERBOARD smp:kills").Leaderboard) != 0 {
		t.Fatal("last contributions should remove their entries", last)
	}
	if metrics := run("METRICS").MetricKeys; len(metrics) != 0 {
		t.Fatal("score history leaked into metric discovery", metrics)
	}
}

func TestDeleteLinkedEventsWithLegacyDataAndAbsoluteSet(t *testing.T) {
	store, err := storage.Open(t.TempDir(), "none")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	board := aggregates.New(store.DB())
	exec := NewExecutor(store, board)
	run := func(line string) *Result { return runLinkedQuery(t, exec, line) }
	legacy := []storage.Event{
		{Metric: "craftattack:kills", Timestamp: 101, Value: 7, Tags: map[string]string{"player": "alex", "drop": "yes"}},
		{Metric: "craftattack:kills", Timestamp: 102, Value: 2, Tags: map[string]string{"player": "alex"}},
		{Metric: "craftattack:kills", Timestamp: 103, Value: 100, Tags: map[string]string{"drop": "yes"}},
	}
	if err := store.WriteEvents(legacy, true); err != nil {
		t.Fatal(err)
	}
	if err := board.Increment("craftattack:kills", "alex", 9); err != nil {
		t.Fatal(err)
	}
	plain := `DELETE craftattack:kills WHERE drop="yes" SYNC_LEADERBOARD`
	if preview := run(plain + " DRY_RUN").Delete; preview.UnmappedEvents != 2 || preview.ScoresAdjusted != 0 {
		t.Fatal(preview)
	}
	if deleted := run(plain + ` LEGACY_ENTITY_TAG "player"`).Delete; deleted.Events != 2 || deleted.UnmappedEvents != 1 || deleted.ScoresAdjusted != 1 {
		t.Fatal(deleted)
	}
	if score := run("SCORE craftattack:kills alex").Ranking.Score; score == nil || *score != 2 {
		t.Fatalf("legacy score: %v", score)
	}
	if deleted := run(`DELETE craftattack:kills WHERE player="alex" SYNC_LEADERBOARD LEGACY_ENTITY_TAG "player"`).Delete; deleted.LeaderboardEntries != 1 {
		t.Fatal("last mapped legacy contribution should remove the entry", deleted)
	}

	run(`WRITE smp:score 6 age="old" lb="alex" lb.named="sam" ts=113`)
	run(`SET smp:score 20 lb="alex" lb.named="sam"`)
	run(`WRITE smp:score 2 age="new" lb="alex" lb.named="sam" ts=114`)
	data, err := store.ExportMetricData("smp:score")
	if err != nil {
		t.Fatal(err)
	}
	target, err := storage.Open(t.TempDir(), "none")
	if err != nil {
		t.Fatal(err)
	}
	defer target.Close()
	if err := target.ImportRebalanceData(data); err != nil {
		t.Fatal(err)
	}
	exec = NewExecutor(target, aggregates.New(target.DB()))
	if deleted := run(`DELETE smp:score WHERE age="old" SYNC_LEADERBOARD`).Delete; deleted.Events != 1 || deleted.ScoresAdjusted != 0 {
		t.Fatal("pre-SET contributions are retired", deleted)
	}
	if deleted := run(`DELETE smp:score WHERE age="new" SYNC_LEADERBOARD`).Delete; deleted.Events != 1 || deleted.ScoresAdjusted != 2 {
		t.Fatal("post-SET contributions are retracted", deleted)
	}
	for _, line := range []string{"SCORE smp:score alex", "SCORE smp:score sam BOARD named"} {
		if score := run(line).Ranking.Score; score == nil || *score != 20 {
			t.Fatalf("%s: absolute baseline was lost: %v", line, score)
		}
	}
}

func runLinkedQuery(t *testing.T, exec *Executor, line string) *Result {
	t.Helper()
	q, err := Parse(line)
	if err != nil {
		t.Fatalf("%s: %v", line, err)
	}
	result, err := exec.Execute(q)
	if err != nil {
		t.Fatalf("%s: %v", line, err)
	}
	return result
}
