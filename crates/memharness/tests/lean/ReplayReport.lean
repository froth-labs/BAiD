import Lean

open Lean

structure Totals where
  wait : Nat := 0
  recallWait : Nat := 0
  tokens : Nat := 0
  calls : Nat := 0
  errors : Nat := 0

structure Steps where
  tasks : HashMap Nat Totals := {}
  recalls : Array Nat := #[]
  remembers : Array Nat := #[]

def addStep (run : Nat) (result : Steps) (raw : Json) : Except String Steps := do
  let n ← raw.getObjValAs? Nat "run"
  unless n == run do throw s!"Expected run {run}, got {n}"
  let session ← raw.getObjValAs? Nat "session"
  let time ← raw.getObjValAs? Nat "latency_us"
  let tokens ← raw.getObjValAs? Nat "tokens"
  let calls ← raw.getObjValAs? Nat "calls"
  let error ← raw.getObjValAs? (Option String) "error"
  let kind ← raw.getObjValAs? String "kind"
  unless kind == "recall" || kind == "remember" do throw s!"Unexpected step kind {kind}"
  let old := (result.tasks.find? session).getD {}
  let next : Totals := {
    wait := old.wait + time
    tokens := old.tokens + tokens
    recallWait := old.recallWait + (if kind == "recall" then time else 0)
    calls := old.calls + calls
    errors := old.errors + (if error.isSome then 1 else 0)
  }
  pure {
    tasks := result.tasks.insert session next
    recalls := if kind == "recall" then result.recalls.push time else result.recalls
    remembers := if kind == "remember" then result.remembers.push time else result.remembers
  }

def percentile (sorted : Array Nat) (p : Nat) : Nat :=
  let rank := (p * sorted.size + 99) / 100
  sorted[rank - 1]?.getD 0

example : percentile #[10, 20, 30, 40] 50 = 20 := by decide
example : percentile #[10, 20, 30, 40] 95 = 40 := by decide

def checkValue (summary : Json) (key : String) (expected : Nat) : Except String Unit := do
  let got ← summary.getObjValAs? Nat key
  unless got == expected do throw s!"{key}: Rust report has {got}, Lean computed {expected}"

def checkDist (summary : Json) (key : String) (values : Array Nat) : Except String Unit := do
  let actual ← summary.getObjVal? key
  let sorted := values.qsort (· < ·)
  checkValue actual "p50" (percentile sorted 50)
  checkValue actual "p95" (percentile sorted 95)
  checkValue actual "mean" (values.foldl (· + ·) 0 / values.size)

def checkLatency (summary : Json) (key : String) (values : Array Nat) : Except String Unit := do
  let actual ← summary.getObjVal? key
  let sorted := values.qsort (· < ·)
  checkValue actual "p50" (percentile sorted 50)
  checkValue actual "p95" (percentile sorted 95)
  checkValue actual "p99" (percentile sorted 99)

def checkRun (summary : Json) (raw : List String) : Except String Unit := do
  let run ← summary.getObjValAs? Nat "run"
  let result ← raw.foldlM (fun totals line => do addStep run totals (← Json.parse line)) {}
  let tasks := (result.tasks.toList.map Prod.snd).toArray
  unless !tasks.isEmpty do throw s!"No raw steps for run {run}"
  checkValue summary "tasks" tasks.size
  checkValue summary "recalls" result.recalls.size
  checkValue summary "remembers" result.remembers.size
  checkValue summary "errors" (tasks.foldl (fun n task => n + task.errors) 0)
  checkDist summary "memory_wait_us" (tasks.map (·.wait))
  checkDist summary "recall_wait_us" (tasks.map (·.recallWait))
  checkDist summary "tokens" (tasks.map (·.tokens))
  checkDist summary "backend_calls" (tasks.map (·.calls))
  checkDist summary "errors_per_task" (tasks.map (·.errors))
  checkLatency summary "recall_latency_us" result.recalls
  checkLatency summary "remember_latency_us" result.remembers

def checked (result : Except String α) : IO α :=
  match result with
  | .ok value => pure value
  | .error e => throw (IO.userError e)

def main (args : List String) : IO Unit := do
  let [root, path] := args
    | throw (IO.userError "Usage: lean --run ReplayReport.lean ROOT REPORT.json")
  let report ← checked (Json.parse (← IO.FS.readFile path))
  let header ← checked (report.getObjVal? "header")
  let files ← checked (header.getObjValAs? (List String) "raw")
  let warmup ← checked (report.getObjVal? "warmup")
  let runs ← checked (report.getObjValAs? (List Json) "runs")
  let summaries := if warmup == Json.null then runs else warmup :: runs
  unless summaries.length == files.length do throw (IO.userError "Unexpected raw file count")
  for (summary, file) in summaries.zip files do
    let contents ← IO.FS.readFile (System.FilePath.join root file)
    checked (checkRun summary ((contents.splitOn "\n").filter (· != "")))
  IO.println s!"Lean checked {summaries.length} run(s) in {path}"
