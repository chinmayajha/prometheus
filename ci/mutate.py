import subprocess, sys
p = "cmd/promtool/backfill.go"
MUTATIONS = {
    "none": ("package main", "package main"),
    "skip a chunk that ends at the block start": ("if chunk.maxt < t {", "if chunk.maxt <= t {"),
    "type only for histograms": ('if c.metricType != "" {', 'if c.metricType == model.MetricTypeHistogram {'),
    "no type": ('if c.metricType != "" {', 'if false {'),
    "keep the last maximum": ("last.maxt = max(last.maxt, *ts)", "last.maxt = *ts"),
    "no minimum": ("\t\tlast.mint = min(last.mint, *ts)\n", ""),
    "wrong next block": ("nextSampleTs = min(nextSampleTs, chunk.mint)", "nextSampleTs = chunk.mint"),
    "last chunk too short": ("chunks[len(chunks)-1].end = len(input)", "chunks[len(chunks)-1].end = len(input) - 6"),
    "skip too many later chunks": ("if chunk.mint >= tsUpper {", "if chunk.mint >= tsUpper-1000 {"),
}
original = open(p).read()
for name, (a, b) in list(MUTATIONS.items())[int(sys.argv[1])::3]:
    assert original.count(a) == 1, (name, original.count(a))
    open(p, "w").write(original.replace(a, b))
    r = subprocess.run(["go", "test", "./cmd/promtool", "-run", "TestBackfill", "-count=1"], capture_output=True, text=True)
    built = "build failed" not in r.stdout + r.stderr
    print("RESULT", "pass" if r.returncode == 0 else "FAIL", "" if built else "(does not build)", "|", name, flush=True)
