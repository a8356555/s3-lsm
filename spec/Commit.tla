------------------------------ MODULE Commit ------------------------------
(* Several engines change one branch at the same time. The steps are those of
   ManifestStore.commit, Engine._commit_flush, Engine.maybe_compact and
   Engine.restore; one key, no log, no garbage collection, no other branch.

   A swap travels: it is sent, it arrives at some later moment or never, and its
   answer can get lost. An engine that crashes is an engine that takes no more
   steps, so every crash is covered without a step of its own.

   The constants in capitals are the checks in the code. FALSE takes one out. *)
EXTENDS Integers, FiniteSets, TLC

CONSTANTS
  Writers, Compactors, MaxWrites, MaxMerges, MaxTimeouts, MaxLevel,
  CHECK_INPUTS,    \* with_compaction: the merged files are still live
  CHECK_PLAN,      \* with_compaction: no file came back that the plan did not know
  CHECK_LANDED,    \* commit: look for an earlier swap of the same batch first
  CHECK_VERSION,   \* transaction: the branch is still at the start seq
  LEVEL_FIRST,     \* recency: the level counts before created_seq
  ONE_SEND         \* store: the S3 client does not send a swap again on its own

VARIABLES
  seq, files,   \* the current manifest. seq also stands for the ETag of CURRENT
  truth,        \* the value of the last write that took effect; 0 = no value
  history,      \* all manifests so far; a restore picks one
  net,          \* swaps on their way to the store
  landed,       \* swaps that took effect
  engine,       \* what each engine is doing
  answers,      \* what the callers were told
  lost,         \* a transaction replaced a value it had not read
  writes, merges, timeouts

vars == <<seq, files, truth, history, net, landed, engine, answers, lost,
          writes, merges, timeouts>>

Idle == [pc |-> "idle"]
Ids(fs) == {f.id : f \in fs}

NewerOrSame(f, g) ==
  IF LEVEL_FIRST
  THEN f.level < g.level \/ (f.level = g.level /\ f.created >= g.created)
  ELSE f.created >= g.created
Newest(fs) == CHOOSE f \in fs : \A g \in fs : NewerOrSame(f, g)
Read(fs) == IF fs = {} THEN 0 ELSE Newest(fs).value   \* a tombstone has value 0

Init ==
  /\ seq = 0 /\ files = {} /\ truth = 0
  /\ history = {} /\ net = {} /\ landed = {} /\ answers = {} /\ lost = FALSE
  /\ engine = [e \in Writers \cup Compactors |-> Idle]
  /\ writes = 0 /\ merges = 0 /\ timeouts = 0

-----------------------------------------------------------------------------
(* Starting something. The new SSTable is uploaded here; nobody sees it yet. *)

StartWrite(e) ==
  /\ engine[e].pc = "idle" /\ writes < MaxWrites
  /\ writes' = writes + 1
  /\ \E op \in {"put", "delete", "transaction"} :
       LET checked == op = "transaction" IN
       engine' = [engine EXCEPT ![e] =
         [pc |-> "load", kind |-> op, batch |-> writes + 1, try |-> 1, tried |-> {},
          value |-> IF op = "delete" THEN 0 ELSE writes + 1,
          start |-> IF checked THEN seq ELSE -1, read |-> IF checked THEN Read(files) ELSE -1]]
  /\ UNCHANGED <<seq, files, truth, history, net, landed, answers, lost, merges, timeouts>>

StartRestore(e) ==
  /\ engine[e].pc = "idle" /\ writes < MaxWrites
  /\ writes' = writes + 1
  /\ \E old \in history :
       /\ old.seq < seq
       /\ engine' = [engine EXCEPT ![e] =
            [pc |-> "load", kind |-> "restore", batch |-> writes + 1, try |-> 1, tried |-> {},
             value |-> old.truth, files |-> old.files]]
  /\ UNCHANGED <<seq, files, truth, history, net, landed, answers, lost, merges, timeouts>>

(* Tiered takes one level, leveled also the level below. Both may be used on one bucket. *)
StartMerge(e) ==
  /\ engine[e].pc = "idle" /\ merges < MaxMerges
  /\ merges' = merges + 1
  /\ \E level \in {f.level : f \in files}, below \in BOOLEAN :
       LET inputs == {f \in files : f.level = level \/ (below /\ f.level = level + 1)}
           value  == Read(inputs)
           gone   == value = 0 /\ inputs = files   \* a tombstone with nothing under it
       IN /\ level < MaxLevel
          /\ engine' = [engine EXCEPT ![e] =
               [pc |-> "load", kind |-> "merge", batch |-> 100 + merges, try |-> 1, tried |-> {},
                value |-> value, inputs |-> Ids(inputs), level |-> level + 1, empty |-> gone,
                known |-> Ids(files), start |-> seq]]
  /\ UNCHANGED <<seq, files, truth, history, net, landed, answers, lost, writes, timeouts>>

-----------------------------------------------------------------------------
(* One round of the commit loop: read the current manifest, check, send the swap. *)

File(m, level) == [id |-> m.batch, level |-> level, created |-> seq + 1, value |-> m.value]

NewFiles(m) ==
  CASE m.kind = "restore" -> m.files
    [] m.kind = "merge"   -> {f \in files : f.id \notin m.inputs}
                             \cup (IF m.empty THEN {} ELSE {File(m, m.level)})
    [] OTHER              -> files \cup {File(m, 0)}

StaleMerge(m) ==
  \/ CHECK_INPUTS /\ ~(m.inputs \subseteq Ids(files))
  \/ CHECK_PLAN /\ \E f \in files : f.id \notin m.known
                                    /\ ~(f.level = 0 /\ f.created > m.start)

Finish(e, answer) ==
  /\ engine' = [engine EXCEPT ![e] = Idle]
  /\ answers' = IF engine[e].kind \in {"restore", "merge"} THEN answers
                ELSE answers \cup {[batch |-> engine[e].batch, committed |-> answer]}

LoadAndSend(e) ==
  LET m == engine[e] IN
  /\ m.pc = "load"
  /\ IF CHECK_LANDED /\ m.tried \cap landed # {}
     THEN Finish(e, TRUE) /\ UNCHANGED net
     ELSE IF CHECK_VERSION /\ m.kind = "transaction" /\ m.start # seq
     THEN Finish(e, FALSE) /\ UNCHANGED net
     ELSE IF m.kind = "merge" /\ StaleMerge(m)
     THEN Finish(e, FALSE) /\ UNCHANGED net
     ELSE LET swap == [id |-> [batch |-> m.batch, try |-> m.try], by |-> e, copy |-> 1,
                       base |-> seq, files |-> NewFiles(m), kind |-> m.kind,
                       value |-> m.value, read |-> IF m.kind = "transaction" THEN m.read ELSE -1]
          IN /\ net' = net \cup {swap}
             /\ engine' = [engine EXCEPT ![e] = [m EXCEPT !.pc = "wait", !.try = m.try + 1]
                                                @@ [swap |-> swap]]
             /\ UNCHANGED answers
  /\ UNCHANGED <<seq, files, truth, history, landed, lost, writes, merges, timeouts>>

(* The store handles a swap, maybe long after its engine stopped waiting for it. *)
Waiting(e, swap) == engine[e].pc = "wait" /\ engine[e].swap = swap

Back(m) == [k \in DOMAIN m \ {"swap"} |-> IF k = "pc" THEN "load" ELSE m[k]]

Arrive(swap) ==
  /\ net' = net \ {swap}
  /\ IF swap.base = seq
     THEN /\ seq' = seq + 1 /\ files' = swap.files
          /\ truth' = IF swap.kind = "merge" THEN truth ELSE swap.value
          /\ history' = history \cup {[seq |-> seq', files |-> files', truth |-> truth']}
          /\ landed' = landed \cup {swap.id}
          /\ lost' = (lost \/ (swap.kind = "transaction" /\ swap.read # truth))
     ELSE UNCHANGED <<seq, files, truth, history, landed, lost>>
  /\ \/ UNCHANGED <<engine, answers>>          \* the answer gets lost, or nobody waits
     \/ /\ Waiting(swap.by, swap)
        /\ IF swap.base = seq
           THEN Finish(swap.by, TRUE)
           ELSE /\ engine' = [engine EXCEPT ![swap.by] = Back(engine[swap.by])]
                /\ UNCHANGED answers
  /\ UNCHANGED <<writes, merges, timeouts>>

(* No answer. A flush keeps the batch and tries again; the others give up. *)
Timeout(e) ==
  LET m == engine[e] IN
  /\ m.pc = "wait" /\ timeouts < MaxTimeouts
  /\ timeouts' = timeouts + 1
  /\ engine' = [engine EXCEPT ![e] =
       IF m.kind \in {"restore", "merge"} THEN Idle
       ELSE [Back(m) EXCEPT !.tried = m.tried \cup {m.swap.id}]]
  /\ UNCHANGED <<seq, files, truth, history, net, landed, answers, lost, writes, merges>>

(* The S3 client times out, sends the same swap again and tells the engine nothing. *)
HiddenResend(e) ==
  LET m == engine[e] IN
  /\ ~ONE_SEND /\ m.pc = "wait" /\ m.swap.copy = 1 /\ timeouts < MaxTimeouts
  /\ timeouts' = timeouts + 1
  /\ LET again == [m.swap EXCEPT !.copy = 2] IN
       /\ net' = net \cup {again}
       /\ engine' = [engine EXCEPT ![e] = [m EXCEPT !.swap = again]]
  /\ UNCHANGED <<seq, files, truth, history, landed, answers, lost, writes, merges>>

Next ==
  \/ \E e \in Writers : StartWrite(e) \/ StartRestore(e)
  \/ \E e \in Compactors : StartMerge(e)
  \/ \E e \in Writers \cup Compactors : LoadAndSend(e) \/ Timeout(e) \/ HiddenResend(e)
  \/ \E swap \in net : Arrive(swap)

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
(* What must hold after every step, in every order. *)

ReadsTheLatestWrite == Read(files) = truth
EachBatchCommitsOnce == \A a, b \in landed : a.batch = b.batch => a = b
NoLostUpdate == ~lost
CallersAreToldTheTruth ==
  \A a \in answers : a.committed <=> (\E s \in landed : s.batch = a.batch)

Same == Permutations(Writers) \cup Permutations(Compactors)
=============================================================================
