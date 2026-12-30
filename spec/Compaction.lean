/-!
Why a compaction does not change what a read returns, for any number of files and keys.
This is the argument of docs/phases/phase-2-plan.md §0, checked by Lean 4 (version in
lean-toolchain). It is a hand-written model, not the Python code.

    lean Compaction.lean      # no output means that every proof holds

To read it without knowing Lean, read only the statements (up to `:=`) of `tiered`, `leveled`,
`drop_tombstones` and `merged_reads_the_same`, and the examples at the end. In all of them
  ins   are the files that the merge takes,
  outs  are the files that it writes,
  rest  are the live files that stay,
  same  says that `ins` and `outs` alone read the same. It is proven for one output file; for
        split output it is assumed.
-/

/-- What a file holds for a key (record.py). -/
inductive Cell (α : Type) where
  | tombstone
  | value (a : α)

/-- An SSTable. `cell k = none`: the key is not in the file. -/
structure File (α : Type) where
  level : Nat
  seq : Nat -- created_seq
  cell : Nat → Option (Cell α)

variable {α : Type}

def Holds (f : File α) (k : Nat) : Prop := ∃ c, f.cell k = some c

/-- SSTableMeta.recency: the lower level is newer; inside a level, the higher seq. -/
def Newer (f g : File α) : Prop := f.level < g.level ∨ (f.level = g.level ∧ g.seq < f.seq)
def NotOlder (f g : File α) : Prop := f.level < g.level ∨ (f.level = g.level ∧ g.seq ≤ f.seq)

/-- Engine._get: the newest file that holds the key decides. Two answers are possible only if
two such files have the same level and seq. -/
def Reads (files : List (File α)) (k : Nat) (c : Cell α) : Prop :=
  ∃ f ∈ files, f.cell k = some c ∧ ∀ g ∈ files, Holds g k → NotOlder f g

theorem reads_something (files : List (File α)) (k : Nat) (h : ∃ f ∈ files, Holds f k) :
    ∃ c, Reads files k c := by
  induction files with
  | nil => simp at h
  | cons x xs ih =>
    by_cases hxs : ∃ f ∈ xs, Holds f k
    · obtain ⟨c, f, hf, hc, hnew⟩ := ih hxs
      by_cases hx : Holds x k ∧ ¬ NotOlder f x
      · obtain ⟨⟨d, hd⟩, hlt⟩ := hx
        refine ⟨d, x, by simp, hd, fun g hg hk => ?_⟩
        rcases List.mem_cons.mp hg with rfl | hg
        · simp [NotOlder]
        · have := hnew g hg hk
          simp only [NotOlder] at *; omega
      · refine ⟨c, f, by simp [hf], hc, fun g hg hk => ?_⟩
        rcases List.mem_cons.mp hg with rfl | hg
        · exact Classical.byContradiction fun hn => hx ⟨hk, hn⟩
        · exact hnew g hg hk
    · obtain ⟨f, hf, c, hc⟩ := h
      have hfx : f = x := by
        rcases List.mem_cons.mp hf with rfl | hf
        · rfl
        · exact absurd ⟨f, hf, c, hc⟩ hxs
      subst hfx
      refine ⟨c, f, by simp, hc, fun g hg hk => ?_⟩
      rcases List.mem_cons.mp hg with rfl | hg
      · simp [NotOlder]
      · exact absurd ⟨g, hg, hk⟩ hxs

/-- One direction of `swap`. -/
theorem swap_one_way {rest ins outs : List (File α)} {k : Nat}
    (same : ∀ c, Reads ins k c ↔ Reads outs k c)
    (side : ∀ g ∈ rest, Holds g k →
      (∀ f ∈ ins ++ outs, Holds f k → Newer g f) ∨ (∀ f ∈ ins ++ outs, Holds f k → Newer f g))
    {c : Cell α} (h : Reads (rest ++ ins) k c) : Reads (rest ++ outs) k c := by
  obtain ⟨f, hf, hc, hnew⟩ := h
  rcases List.mem_append.mp hf with hf | hf
  · refine ⟨f, by simp [hf], hc, fun g hg hk => ?_⟩
    rcases List.mem_append.mp hg with hg | hg
    · exact hnew g (by simp [hg]) hk
    · rcases side f hf ⟨c, hc⟩ with hs | hs
      · have := hs g (by simp [hg]) hk
        simp only [NotOlder, Newer] at *; omega
      · obtain ⟨d, hd⟩ := reads_something outs k ⟨g, hg, hk⟩
        obtain ⟨i, hi, hik, _⟩ := (same d).mpr hd
        have h1 := hs i (by simp [hi]) ⟨d, hik⟩
        have h2 := hnew i (by simp [hi]) ⟨d, hik⟩
        simp only [NotOlder, Newer] at *; omega
  · obtain ⟨o, ho, hoc, honew⟩ := (same c).mp ⟨f, hf, hc, fun g hg hk => hnew g (by simp [hg]) hk⟩
    refine ⟨o, by simp [ho], hoc, fun g hg hk => ?_⟩
    rcases List.mem_append.mp hg with hg | hg
    · rcases side g hg hk with hs | hs
      · have h1 := hs f (by simp [hf]) ⟨c, hc⟩
        have h2 := hnew g (by simp [hg]) hk
        simp only [NotOlder, Newer] at *; omega
      · have := hs o (by simp [ho]) ⟨c, hoc⟩
        simp only [NotOlder, Newer] at *; omega
    · exact honew g hg hk

/-- Files may be replaced by others that read the same, if every file that stays is newer
than all of them or older than all of them. Only files that hold the key count. -/
theorem swap {rest ins outs : List (File α)} {k : Nat}
    (same : ∀ c, Reads ins k c ↔ Reads outs k c)
    (side : ∀ g ∈ rest, Holds g k →
      (∀ f ∈ ins ++ outs, Holds f k → Newer g f) ∨ (∀ f ∈ ins ++ outs, Holds f k → Newer f g))
    (c : Cell α) : Reads (rest ++ ins) k c ↔ Reads (rest ++ outs) k c := by
  refine ⟨swap_one_way same side, swap_one_way (fun c => (same c).symm) fun g hg hk => ?_⟩
  have := side g hg hk
  simp only [List.mem_append] at *
  exact this.imp (fun h f hf => h f hf.symm) (fun h f hf => h f hf.symm)

/-- A merge from level L to L + 1. `left_on_L` and `left_below` are the two conditions of §0. -/
theorem merge_keeps_reads {rest ins outs : List (File α)} {k L : Nat}
    (same : ∀ c, Reads ins k c ↔ Reads outs k c)
    (ins_level : ∀ f ∈ ins, f.level = L ∨ f.level = L + 1)
    (outs_level : ∀ o ∈ outs, o.level = L + 1)
    (left_on_L : ∀ g ∈ rest, g.level = L → Holds g k →
      ∀ f ∈ ins, f.level = L → Holds f k → f.seq < g.seq)
    (left_below : ∀ g ∈ rest, g.level = L + 1 → Holds g k →
      (∀ f ∈ ins, Holds f k → f.level = L) ∧ (∀ o ∈ outs, Holds o k → g.seq < o.seq))
    (c : Cell α) : Reads (rest ++ ins) k c ↔ Reads (rest ++ outs) k c := by
  refine swap same (fun g hg hk => ?_) c
  by_cases hL : g.level ≤ L
  · refine .inl fun f hf hfk => ?_
    rcases List.mem_append.mp hf with hf | hf
    · have h1 := ins_level f hf
      have h2 := fun e e' => left_on_L g hg e hk f hf e' hfk
      simp only [Newer]; omega
    · have := outs_level f hf
      simp only [Newer]; omega
  · refine .inr fun f hf hfk => ?_
    rcases List.mem_append.mp hf with hf | hf
    · have h1 := ins_level f hf
      have h2 := fun e => (left_below g hg e hk).1 f hf hfk
      simp only [Newer]; omega
    · have h1 := outs_level f hf
      have h2 := fun e => (left_below g hg e hk).2 f hf hfk
      simp only [Newer]; omega

/-- TieredStrategy takes all of level L. The rest comes from Manifest.with_compaction: only
later flushes can be left on level L, and the output gets the seq of a new commit, which is
higher than that of every live file. -/
theorem tiered {rest ins outs : List (File α)} {k L : Nat}
    (same : ∀ c, Reads ins k c ↔ Reads outs k c)
    (ins_level : ∀ f ∈ ins, f.level = L)
    (outs_level : ∀ o ∈ outs, o.level = L + 1)
    (later_flush : ∀ g ∈ rest, g.level = L → ∀ f ∈ ins, f.seq < g.seq)
    (new_seq : ∀ g ∈ rest, ∀ o ∈ outs, g.seq < o.seq)
    (c : Cell α) : Reads (rest ++ ins) k c ↔ Reads (rest ++ outs) k c :=
  merge_keeps_reads same (fun f hf => .inl (ins_level f hf)) outs_level
    (fun g hg e _ f hf _ _ => later_flush g hg e f hf)
    (fun g hg _ _ => ⟨fun f hf _ => ins_level f hf, fun o ho _ => new_seq g hg o ho⟩) c

/-- LeveledStrategy leaves no file on level L that shares a key with a file it took from
there, except later flushes, and none on level L + 1 that shares a key with any input. -/
theorem leveled {rest ins outs : List (File α)} {k L : Nat}
    (same : ∀ c, Reads ins k c ↔ Reads outs k c)
    (ins_level : ∀ f ∈ ins, f.level = L ∨ f.level = L + 1)
    (outs_level : ∀ o ∈ outs, o.level = L + 1)
    (left_on_L : ∀ g ∈ rest, g.level = L → Holds g k →
      ∀ f ∈ ins, f.level = L → Holds f k → f.seq < g.seq)
    (none_below : ∀ g ∈ rest, g.level = L + 1 → Holds g k → ∀ f ∈ ins, ¬ Holds f k)
    (c : Cell α) : Reads (rest ++ ins) k c ↔ Reads (rest ++ outs) k c := by
  refine merge_keeps_reads same ins_level outs_level left_on_L (fun g hg e hk => ?_) c
  refine ⟨fun f hf hfk => absurd hfk (none_below g hg e hk f hf), fun o ho hok => ?_⟩
  obtain ⟨d, hd⟩ := reads_something outs k ⟨o, ho, hok⟩
  obtain ⟨i, hi, hik, _⟩ := (same d).mpr hd
  exact absurd ⟨d, hik⟩ (none_below g hg e hk i hi)

/-- merge_entries with `drop_tombstones=True`. -/
def dropTombstone (f : File α) : File α :=
  { f with cell := fun k => match f.cell k with
      | some .tombstone => none
      | c => c }

/-- Tombstones may go if every file that stays is newer (later flushes). The callers see
values only: for them "deleted" and "never written" are the same. -/
theorem drop_tombstones {rest ins outs : List (File α)} {k : Nat}
    (same : ∀ c, Reads ins k c ↔ Reads outs k c)
    (rest_newer : ∀ g ∈ rest, Holds g k → ∀ f ∈ ins ++ outs, Holds f k → Newer g f)
    (one_file_per_key : ∀ o ∈ outs, ∀ p ∈ outs, Holds o k → Holds p k → o = p)
    (a : α) :
    Reads (rest ++ ins) k (.value a) ↔ Reads (rest ++ outs.map dropTombstone) k (.value a) := by
  have still_holds : ∀ o : File α, Holds (dropTombstone o) k → Holds o k := by
    intro o ⟨c, hc⟩
    simp only [dropTombstone] at hc
    split at hc
    · simp at hc
    · exact ⟨c, hc⟩
  rw [swap same (fun g hg hk => .inl (rest_newer g hg hk))]
  constructor
  · rintro ⟨f, hf, hc, hnew⟩
    have rest_ok : ∀ g ∈ rest ++ outs.map dropTombstone, Holds g k → NotOlder f g := by
      intro g hg hk
      rcases List.mem_append.mp hg with hg | hg
      · exact hnew g (by simp [hg]) hk
      · obtain ⟨o, ho, rfl⟩ := List.mem_map.mp hg
        exact hnew o (by simp [ho]) (still_holds o hk)
    rcases List.mem_append.mp hf with hf | hf
    · exact ⟨f, by simp [hf], hc, rest_ok⟩
    · exact ⟨dropTombstone f, List.mem_append.mpr (.inr (List.mem_map_of_mem hf)),
        by simp [dropTombstone, hc], rest_ok⟩
  · rintro ⟨f, hf, hc, hnew⟩
    rcases List.mem_append.mp hf with hf | hf
    · refine ⟨f, by simp [hf], hc, fun g hg hk => ?_⟩
      rcases List.mem_append.mp hg with hg | hg
      · exact hnew g (by simp [hg]) hk
      · have := rest_newer f hf ⟨_, hc⟩ g (by simp [hg]) hk
        simp only [NotOlder, Newer] at *; omega
    · obtain ⟨o, ho, rfl⟩ := List.mem_map.mp hf
      have hoc : o.cell k = some (.value a) := by
        simp only [dropTombstone] at hc
        split at hc
        · simp at hc
        · exact hc
      refine ⟨o, by simp [ho], hoc, fun g hg hk => ?_⟩
      rcases List.mem_append.mp hg with hg | hg
      · exact hnew g (by simp [hg]) hk
      · rw [one_file_per_key g hg o ho hk ⟨_, hoc⟩]
        simp [NotOlder]

instance (f g : File α) : Decidable (NotOlder f g) :=
  inferInstanceAs (Decidable (_ ∨ _))

/-- The loop of merge_entries for one key: the file whose entry is kept so far. -/
def keep (k : Nat) : Option (File α) → List (File α) → Option (File α)
  | best, [] => best
  | none, f :: fs => keep k (if (f.cell k).isSome then some f else none) fs
  | some b, f :: fs => keep k (if (f.cell k).isSome ∧ NotOlder f b then some f else some b) fs

def merged (level seq : Nat) (ins : List (File α)) : File α :=
  { level, seq, cell := fun k => (keep k none ins).bind (·.cell k) }

theorem holds_iff (f : File α) (k : Nat) : (f.cell k).isSome ↔ Holds f k := by
  simp [Holds, Option.isSome_iff_exists]

theorem keep_some (k : Nat) (ins : List (File α)) (b : File α) (hb : Holds b k) :
    ∃ r, keep k (some b) ins = some r ∧ (r = b ∨ r ∈ ins) ∧ Holds r k ∧ NotOlder r b ∧
      ∀ g ∈ ins, Holds g k → NotOlder r g := by
  induction ins generalizing b with
  | nil => exact ⟨b, rfl, .inl rfl, hb, by simp [NotOlder], by simp⟩
  | cons f fs ih =>
    simp only [keep]
    split
    · next h =>
      obtain ⟨r, hr, hin, hk, hrf, hall⟩ := ih f ((holds_iff f k).mp h.1)
      refine ⟨r, hr, .inr ?_, hk, ?_, fun g hg hgk => ?_⟩
      · rcases hin with rfl | hin <;> simp [*]
      · have := h.2
        simp only [NotOlder] at *; omega
      · rcases List.mem_cons.mp hg with rfl | hg
        · exact hrf
        · exact hall g hg hgk
    · next h =>
      obtain ⟨r, hr, hin, hk, hrb, hall⟩ := ih b hb
      refine ⟨r, hr, ?_, hk, hrb, fun g hg hgk => ?_⟩
      · rcases hin with rfl | hin <;> simp [*]
      · rcases List.mem_cons.mp hg with rfl | hg
        · have : ¬ NotOlder g b := fun hn => h ⟨(holds_iff g k).mpr hgk, hn⟩
          simp only [NotOlder] at *; omega
        · exact hall g hg hgk

theorem keep_none (k : Nat) (ins : List (File α)) :
    (keep k none ins = none ∧ ∀ g ∈ ins, ¬ Holds g k) ∨
    ∃ r ∈ ins, keep k none ins = some r ∧ Holds r k ∧ ∀ g ∈ ins, Holds g k → NotOlder r g := by
  induction ins with
  | nil => exact .inl ⟨rfl, by simp⟩
  | cons f fs ih =>
    simp only [keep]
    split
    · next h =>
      obtain ⟨r, hr, hin, hk, hrf, hall⟩ := keep_some k fs f ((holds_iff f k).mp h)
      refine .inr ⟨r, by rcases hin with rfl | hin <;> simp [*], hr, hk, fun g hg hgk => ?_⟩
      rcases List.mem_cons.mp hg with rfl | hg
      · exact hrf
      · exact hall g hg hgk
    · next h =>
      rcases ih with ⟨h0, hall⟩ | ⟨r, hr, h1, hk, hall⟩
      · refine .inl ⟨h0, fun g hg => ?_⟩
        rcases List.mem_cons.mp hg with rfl | hg
        · exact fun hgk => h ((holds_iff g k).mpr hgk)
        · exact hall g hg
      · refine .inr ⟨r, by simp [hr], h1, hk, fun g hg hgk => ?_⟩
        rcases List.mem_cons.mp hg with rfl | hg
        · exact absurd ((holds_iff g k).mpr hgk) h
        · exact hall g hg hgk

/-- The loop gives `same` for one output file. `no_tie`: each commit has its own seq, and the
files that one merge writes share no key. Manifests from before phase 2 have no seq. -/
theorem merged_reads_the_same {ins : List (File α)} {k : Nat} (level seq : Nat)
    (no_tie : ∀ f ∈ ins, ∀ g ∈ ins, Holds f k → Holds g k → NotOlder f g → NotOlder g f → f = g)
    (c : Cell α) : Reads ins k c ↔ Reads [merged level seq ins] k c := by
  have one : Reads [merged level seq ins] k c ↔ (merged level seq ins).cell k = some c := by
    simp [Reads, NotOlder]
  rw [one]
  rcases keep_none k ins with ⟨h, none_holds⟩ | ⟨r, hr, h, hrk, hall⟩
  · simp only [merged, h, Option.bind_none, reduceCtorEq, iff_false]
    rintro ⟨f, hf, hc, _⟩
    exact none_holds f hf ⟨c, hc⟩
  · simp only [merged, h, Option.bind_some]
    constructor
    · rintro ⟨f, hf, hc, hnew⟩
      rw [no_tie r hr f hf hrk ⟨c, hc⟩ (hall f hf ⟨c, hc⟩) (hnew r hr hrk)]
      exact hc
    · exact fun hc => ⟨r, hr, hc, hall⟩

/-! Each condition on the files that stay is needed. Without it a read returns 10, a value
that was replaced or deleted. First line: before the merge. Second line: after it. -/

def file (level seq : Nat) (c : Cell Nat) : File Nat := ⟨level, seq, fun _ => some c⟩

/-- `left_on_L`: an older file stays on level 1, and the merge goes past it. -/
example : Reads [file 1 3 (.value 10), file 1 5 (.value 20)] 0 (.value 20)
    ∧ Reads [file 1 3 (.value 10), file 2 6 (.value 20)] 0 (.value 10) := by
  simp [Reads, file, Holds, NotOlder]

/-- `new_seq`: the output has a lower seq than an old file on level 2. -/
example : Reads [file 2 9 (.value 10), file 1 5 (.value 20)] 0 (.value 20)
    ∧ Reads [file 2 9 (.value 10), file 2 6 (.value 20)] 0 (.value 10) := by
  simp [Reads, file, Holds, NotOlder]

/-- `none_below`: the merge takes an old file from level 2 and leaves a newer one there. -/
example : Reads [file 2 4 (.value 20), file 2 3 (.value 10)] 0 (.value 20)
    ∧ Reads [file 2 4 (.value 20), file 2 6 (.value 10)] 0 (.value 10) := by
  simp [Reads, file, Holds, NotOlder]

/-- `rest_newer`: a tombstone is dropped although an older file stays. -/
example : Reads [file 3 1 (.value 10), file 1 5 .tombstone] 0 .tombstone
    ∧ Reads [file 3 1 (.value 10), dropTombstone (file 2 6 .tombstone)] 0 (.value 10) := by
  simp [Reads, file, Holds, NotOlder, dropTombstone]
