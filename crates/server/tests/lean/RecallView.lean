import Lean

/- A proxy read can safely credit a write that is old enough and was no longer
   pending when the load started. Numbers start at one. Model one other writer,
   one reader and no later independent read by that session. -/
def seen (high latest : Nat) (active : List Nat) : Nat :=
  if latest ∈ active then min high (latest - 1) else high

theorem pending_is_unseen (high latest : Nat) (active : List Nat)
    (positive : 0 < latest) (pending : latest ∈ active) :
    seen high latest active < latest := by
  simp [seen, pending]
  omega

theorem later_is_unseen (high latest : Nat) (active : List Nat) (later : high < latest) :
    seen high latest active < latest := by
  unfold seen
  split <;> omega

theorem unrelated_does_not_block (high latest : Nat) (active : List Nat)
    (finished : latest ∉ active) (old : latest ≤ high) : latest ≤ seen high latest active := by
  simpa [seen, finished] using old

-- An unreported release leaves the write number unchanged. Forgetting the
-- load's active list at delivery leads to the eight false passes in protect.
example : seen 3 3 [1, 3] < 3 ∧ seen 3 3 [] = 3 := by decide

-- All ten merges of the writer's three ordered events and the reader's two.
-- For each merge the Rust test emits its observed payload and write verdict.
def expected : List String := Id.run do
  let mut rows := []
  for read in List.range 4 do
    for reply in List.range 4 do
      if read ≤ reply then
        for ending in ["Released", "Expired", "Confirmed"] do
          for mode in ["Protect", "Shadow"] do
            for bypass in [false, true] do
              for asked in [false, true] do
                let latest := if ending == "Confirmed" then 4 else 3
                let high := if read == 0 then 2 else if read == 3 then latest else 3
                let active := if read == 1 || read == 2 then [1, 3] else [1]
                let verdict := if seen high latest active ≥ latest then "pass"
                  else if mode == "Protect" then "refuse" else "warn"
                rows := s!"VIEW {read} {reply} {ending} {mode} {bypass} {asked} {decide (read ≥ 2)} {verdict}" :: rows
  return rows

def main (args : List String) : IO Unit := do
  let [path] := args | throw <| IO.userError "expected the Rust test log path"
  let log ← IO.FS.readFile path
  let actual := (log.splitOn "\n").filter (·.startsWith "VIEW ")
  let missing := expected.filter (!actual.contains ·)
  unless actual.length == expected.length && missing.isEmpty do
    throw <| IO.userError s!"expected {expected.length} rows, got {actual.length}, missing {missing.length}, e.g. {missing.head?}"
  IO.println s!"Lean verified {actual.length} observed Rust schedules."
