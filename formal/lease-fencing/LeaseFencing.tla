--------------------------- MODULE LeaseFencing ---------------------------
EXTENDS Naturals, FiniteSets

\* One run, one partition and one active BFS depth. Each t uniquely names
\* (Frontier stream, entry ID, task ID). Sessions identify distinct Fetchers.
CONSTANTS Sessions, Tasks, MaxTime, MaxEpoch, LeaseTTL, MemberTTL, Mutation
VARIABLES now, awake, memberUntil, desired, epoch, leases,
          stage, pel, binding, response, finishes, outstanding, violation, transferred
vars == <<now, awake, memberUntil, desired, epoch, leases, stage, pel, binding,
          response, finishes, outstanding, violation, transferred>>

Empty == "none"
NoLease == [token |-> 0, until |-> 0]
Raw(s) == leases[s].until > now
Member(s) == memberUntil[s] > now
Valid(s, k) == Member(s) /\ Raw(s) /\ leases[s].token = k /\ k > 0

Init ==
    /\ now = 0 /\ awake = Sessions
    /\ memberUntil = [s \in Sessions |-> MemberTTL]
    /\ desired \in Sessions /\ epoch = 0 /\ leases = [s \in Sessions |-> NoLease]
    /\ stage = [t \in Tasks |-> "Frontier"]
    /\ pel = [t \in Tasks |-> Empty] /\ binding = [t \in Tasks |-> 0]
    /\ response = [s \in Sessions |-> [t \in Tasks |-> 0]]
    /\ finishes = [t \in Tasks |-> 0] /\ outstanding = Cardinality(Tasks)
    /\ violation = "none" /\ transferred = {}

Tick ==
    /\ now < MaxTime /\ now' = now + 1
    /\ UNCHANGED <<awake, memberUntil, desired, epoch, leases, stage, pel,
                   binding, response, finishes, outstanding, violation, transferred>>

PauseOrResume(s) ==
    /\ awake' = IF s \in awake THEN awake \ {s} ELSE awake \cup {s}
    /\ UNCHANGED <<now, memberUntil, desired, epoch, leases, stage, pel,
                   binding, response, finishes, outstanding, violation, transferred>>

Heartbeat(s) ==
    /\ s \in awake /\ Member(s)
    /\ memberUntil' = [memberUntil EXCEPT ![s] = now + MemberTTL]
    /\ UNCHANGED <<now, awake, desired, epoch, leases, stage, pel, binding,
                   response, finishes, outstanding, violation, transferred>>

Assign(s) ==
    /\ Member(s) /\ s # desired /\ desired' = s
    /\ UNCHANGED <<now, awake, memberUntil, epoch, leases, stage, pel, binding,
                   response, finishes, outstanding, violation, transferred>>

Acquire(s) ==
    /\ s \in awake /\ Member(s) /\ desired = s /\ epoch < MaxEpoch
    /\ \A q \in Sessions : ~Raw(q)
    /\ epoch' = epoch + 1
    /\ leases' = [leases EXCEPT ![s] = [token |-> epoch', until |-> now + LeaseTTL]]
    /\ UNCHANGED <<now, awake, memberUntil, desired, stage, pel, binding,
                   response, finishes, outstanding, violation, transferred>>

Renew(s, k) ==
    \* Abstract the drain deadline conservatively: the old holder may finish
    \* and renew while still valid. Reading still requires desired ownership.
    /\ s \in awake /\ Valid(s, k)
    /\ leases' = [leases EXCEPT ![s].until = now + LeaseTTL]
    /\ UNCHANGED <<now, awake, memberUntil, desired, epoch, stage, pel, binding,
                   response, finishes, outstanding, violation, transferred>>

Release(s, k) ==
    /\ s \in awake /\ Raw(s) /\ leases[s].token = k
    /\ leases' = [leases EXCEPT ![s] = NoLease]
    /\ UNCHANGED <<now, awake, memberUntil, desired, epoch, stage, pel, binding,
                   response, finishes, outstanding, violation, transferred>>

\* Read a fresh entry, or XCLAIM one whose original grant is obsolete.
\* Same-session reacquisition with a newer token must also go through here.
ReadOrClaim(s, t) ==
    /\ s \in awake /\ desired = s /\ Valid(s, leases[s].token)
    /\ stage[t] = "Frontier"
    /\ pel[t] = Empty \/ pel[t] # s \/ binding[t] # leases[s].token
    /\ pel' = [pel EXCEPT ![t] = s] /\ binding' = [binding EXCEPT ![t] = leases[s].token]
    /\ transferred' = IF pel[t] \in Sessions \ awake /\ pel[t] # s
                         THEN IF response[pel[t]][t] > 0 THEN transferred \cup {t}
                                 ELSE transferred
                         ELSE transferred
    /\ UNCHANGED <<now, awake, memberUntil, desired, epoch, leases, stage,
                   response, finishes, outstanding, violation>>

\* The HTTP response carries the token of its own delivery. Returning an
\* outstanding request can race expiry; preparing the response does not ACK.
Fetch(s, t) ==
    /\ s \in awake /\ stage[t] = "Frontier" /\ pel[t] = s
    /\ response' = [response EXCEPT ![s][t] = binding[t]]
    /\ UNCHANGED <<now, awake, memberUntil, desired, epoch, leases, stage,
                   pel, binding, finishes, outstanding, violation, transferred>>

Publish(s, t, k) ==
    /\ s \in awake /\ stage[t] = "Frontier" /\ pel[t] = s /\ response[s][t] > 0
    \* Ordinary worker uses its captured token. Also challenge the server:
    \* BEFORE redelivery, try the session's newer token on its old PEL/response.
    /\ k = response[s][t] \/
       (binding[t] = response[s][t] /\ k = leases[s].token /\ k > binding[t])
    /\ Mutation = "omitLease" \/ Valid(s, k)
    /\ Mutation = "omitBinding" \/ binding[t] = k
    /\ violation' = IF ~Valid(s, k) THEN "stale authority"
                    ELSE IF response[s][t] # k THEN "retagged response" ELSE violation
    /\ stage' = [stage EXCEPT ![t] = "Pages"]
    /\ pel' = [pel EXCEPT ![t] = Empty] /\ binding' = [binding EXCEPT ![t] = 0]
    /\ UNCHANGED <<now, awake, memberUntil, desired, epoch, leases, response,
                   finishes, outstanding, transferred>>

\* Abstract legal Parser commit, child publication and finish as a single action.
\* Tasks in this small instance have no children. Repeated terminal requests
\* are stuttering steps; a successful transition changes its stage.
Finish(t) ==
    /\ stage[t] = "Pages"
    /\ stage' = [stage EXCEPT ![t] = "Done"]
    /\ finishes' = [finishes EXCEPT ![t] = @ + 1] /\ outstanding' = outstanding - 1
    /\ UNCHANGED <<now, awake, memberUntil, desired, epoch, leases, pel, binding,
                   response, violation, transferred>>

Next ==
    \/ Tick
    \/ \E s \in Sessions : PauseOrResume(s) \/ Heartbeat(s) \/ Assign(s) \/
                            Acquire(s) \/ (\E k \in 1..MaxEpoch : Renew(s, k) \/ Release(s, k))
    \/ \E s \in Sessions, t \in Tasks :
         ReadOrClaim(s, t) \/ Fetch(s, t) \/ (\E k \in 1..MaxEpoch : Publish(s, t, k))
    \/ \E t \in Tasks : Finish(t)

Spec == Init /\ [][Next]_vars

UniqueLease == Cardinality({s \in Sessions : Raw(s)}) <= 1
TokenMonotone == [][epoch' >= epoch]_vars
FreshGrant == [][(\E s \in Sessions : ~Raw(s) /\ leases'[s].until > now') => epoch' > epoch]_vars
AuthorizedPublications == violation # "stale authority"
OriginalResponse == violation # "retagged response"
SingleFinish == \A t \in Tasks : finishes[t] = IF stage[t] = "Done" THEN 1 ELSE 0
ConservedWork == outstanding >= 0 /\
                 outstanding = Cardinality({t \in Tasks : stage[t] # "Done"})
BindingsMatchStage == \A t \in Tasks :
    /\ (pel[t] = Empty) = (binding[t] = 0)
    /\ pel[t] # Empty => stage[t] = "Frontier"

\* Only the witness configuration checks this intentionally false predicate.
NoRecoveredFinish == ~(\E t \in transferred : stage[t] = "Done")
=============================================================================
