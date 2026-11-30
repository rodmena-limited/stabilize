# 131: dynamic multi-instance (WCP-15)

Ticket: #131

EARS SPEC:
- E1. When store_stage is called for a stage that is already stored, the store shall write every column of the stage row except id, execution_id, version and stabilize_tenant, on SQLite and PostgreSQL, through the store and through a store transaction. Verified per field: 17 fields changed, stored and read back equal.
- E2. When a stored stage's requisite_stage_ref_ids are changed and stored, get_upstream_stages and get_downstream_stages shall answer from the new set.
- E3. MultiInstanceBuilder.create_dynamic shall return a join stage '<parent>_mi_join' (type noop, AND join) whose requisites are the parent and every initial instance, for initial_count >= 0.
- E4. When an instance is added to a dynamic multi-instance parent whose mi_config.sync_on_complete is true and whose workflow holds a NOT_STARTED '<parent>_mi_join' stage, the engine shall add the instance's ref_id to the join's requisites in the transaction that stores the instance.
- E5. While a dynamic multi-instance parent is RUNNING, an instance added to it at run time shall start without waiting for the parent. The rule applies to one edge only: the stage carries _mi_dynamic, the upstream is the stage named by its _mi_parent_ref_id, and that upstream's mi_config.allow_dynamic is true. Every other requisite of the instance still applies.
- E6. An instance created at build time (initial_count > 0, create_fixed) shall start only after the parent completes, as in 0.36.0.
- E7. If an add is refused, then the engine shall add no instance and no queue message. The four refusals are: not_multi_instance (no mi_config), not_dynamic (allow_dynamic false), parent_complete (parent status is complete), no_builder (no StageDefinitionBuilder for the instance type in the running process).
- E8. If an AddMultiInstance message is refused, then the handler shall record _mi_dynamic_refused {refusal, reason, instance_type} on the parent, mark the message processed and not dead-letter it.
- E9. Orchestrator.add_multi_instance(execution_id, stage_id, instance_context) shall apply the add in the caller's thread and return the stored instance; when it returns, the instance row, the join's requisite and the instance's StartStage message are committed. If the add is refused, then it shall raise MultiInstanceRefusedError carrying the refusal (attribute refusal) and store nothing.
- E10. When 12 adds run from 4 threads against one parent, the engine shall store 12 instances with 12 distinct ref_ids, the parent shall count 12, and the join shall require all 12.
- E11. An added instance shall run its tasks exactly once, including when the parent completes after the instance has started or finished.
- E12. A stage downstream of '<parent>_mi_join' shall start only after the parent and every instance, initial and added, are complete.
- E13. A workflow stored by 0.36.0 (added instances without _mi_dynamic, no join for initial_count=0) shall run as it did on 0.36.0.
- E14. The store_stage UPDATE shall stay one statement per stage write (query budget tests unchanged).
No latency threshold applies.

REPORT (pasted by the director 2026-11-30, sender not named): dynamic multi-instance (WCP-15) is incomplete. Six claims: (1) sync_on_complete is never read; (2) an added instance cannot start while its parent is RUNNING; (3) store_stage UPDATE drops requisites, mi_config and join fields; (4) a late AddMultiInstance is dropped with a log warning; (5) create_dynamic(initial_count=0) makes no join; (6) a missing builder is refused asynchronously only.

CLAIM INVENTORY (SUSPECTED from code reading until the red tests run in CI):
C1 sync_on_complete unread: grep finds no reader outside the builder and the config's own (de)serialisation; AddMultiInstanceHandler never touches a join.
C2 instance waits for parent: handler creates requisites={parent}; readiness AND-join returns NOT_READY for a RUNNING upstream; StartStage stops polling; the parent's completion fan-out starts it. The handler refuses adds once the parent is complete, so no instance can be added while others run. WCP-15 requires exactly that.
C3 store_stage UPDATE: postgres/store.py _store_stage_impl and sqlite store/stage_ops.py + sqlite/transaction.py write status, context, outputs, start_time, end_time, scheduled_time only. Sweep: no engine code changes a definition field of a stored stage today (grep of assignments), so nothing in the engine is lost at present; the public store API is.
C4 late add: handler logs a warning and returns; the message is not marked processed.
C5 no join at initial_count=0: create_dynamic returns [].
C6 asynchronous refusal: _mi_dynamic_refused only.
Found beside the report: the three early refusals (no config, not dynamic, complete) do not mark the message processed; the refusal record has no code; create_fixed's join for a dynamic parent with initial_count>0 does not require the parent.

TECHNICAL PROBLEMS:
1. Faithful persistence of a mutable row under optimistic locking (C3). Everything else depends on it.
2. Synchronising a set of parallel branches whose size is not known until the set closes (C1, C5).
3. Enabling a child of a running activity without opening the readiness check to other edges (C2).
4. Admission to a set that closes: who is told when an add arrives too late, and how a producer knows its adds are durable (C4, C6).

SOLUTION DOMAINS:
- Row persistence -> the codebase's own insert_stage parameter set and optimistic version check; one parameter builder per backend shared by INSERT and UPDATE.
- Dynamic synchronisation -> Workflow Control-Flow Patterns (Russell, ter Hofstede, van der Aalst, 2006), WCP-15: instances may be initiated while others run, and completion is synchronised before later tasks. The codebase pattern is a noop join stage whose requisites are the instances (create_fixed).
- Scoped enabling -> the existing dead-edge filter in dag/readiness.py (an edge is dropped for a recorded reason); engine keys registry in models/stage/engine_keys.py.
- Admission -> compare-and-set on the parent row's version (already what serialises AddMultiInstance against CompleteStage); synchronous command beside the asynchronous message, as Orchestrator.cancel/restart already are for other controls.

ALTERNATIVES:
- Store: UPDATE writes the whole row [CHOSEN] vs a separate update_stage_definition method used only by the handler [REJECTED: store_stage keeps reporting success for changes it drops, which is the defect] vs writing only requisites, mi_config and join fields [REJECTED: the same silent drop stays for split, milestone, mutex, cancel_region, name, type].
- Join: create_dynamic always builds the join and the handler extends it [CHOSEN] vs the handler creating the join on the first add [REJECTED: a downstream stage cannot name a stage that does not exist when the workflow is built, and with zero adds there would be no join to wait on] vs counting instances in the join's context instead of requisites [REJECTED: readiness, restart traversal and get_downstream_stages all read requisites].
- Readiness: marker on the instance plus a check of the parent's mi_config [CHOSEN] vs _jump_bypass [REJECTED: skips every prerequisite] vs creating the instance without the parent edge [REJECTED: restart traversal and get_downstream_stages would lose the instance] vs applying the rule to build-time instances too [REJECTED: changes fixed multi-instance, which nobody reported and whose documented contract is dispatch at parent completion].
- Start time of an added instance: at once while the parent runs [CHOSEN: WCP-15; before 0.34.0 added instances had no tasks at all, so the wait-for-parent behaviour is one month old] vs an opt-in flag [REJECTED: two behaviours to keep, and the default would stay non-conformant].
- Window: adds accepted while the parent is not complete [CHOSEN: one rule, serialised by the parent's version] vs until the join starts [REJECTED: a message pushed by a finishing instance would race the join exactly as a late planner message races the parent today].
- Late message: record on the parent and acknowledge [CHOSEN: same as the 0.34.0 no-builder refusal, SPECS/103] vs dead-letter [REJECTED: SPECS/103 decided a refused add is acknowledged; a dead letter invites a redrive that is refused again] vs hold parent completion until no AddMultiInstance is queued [REJECTED: the queue has no query by message type and target, and the check would race the push].
- Synchronous error: Orchestrator.add_multi_instance [CHOSEN] vs validating inside Queue.push [REJECTED: the queue has no store and no builder registry, and push is generic].

## Added after the first green design (2026-11-30)

- E15. If the workflow holds the join of a dynamic multi-instance parent and that join is no longer NOT_STARTED, then the engine shall refuse an add with refusal join_started. This is reachable after a restart of the parent: RestartStage resets the parent and its synthetic stages only, and the join has already run.
  ALTERNATIVES: refuse [CHOSEN: the engine cannot honour sync_on_complete, and says so] vs accept the instance without a join [REJECTED: the stages after the join have already run and nothing would wait for the instance, which is the silent loss of synchronisation the report was about].
- E16. When an instance is added while the parent is NOT_STARTED, the engine shall store it and start it when the parent completes. Nothing sends a StartStage when a stage enters RUNNING, and the completion fan-out is the existing trigger.
- E17. When a StartStage reaches a top-level stage that is already complete in a workflow that is not complete, the engine shall mark the message and push CompleteWorkflow. Found on pipeline 7400 (F1: a workflow without a join stayed RUNNING when an added instance finished before its parent) and confirmed as a defect of 0.36.0 for restart (F2: pipeline 7404, job 35675, both backends).
  ALTERNATIVES: evaluate from the ignored StartStage [CHOSEN: that message is committed with the upstream's completion, so it is handled after it] vs push CompleteWorkflow from the completion fan-out when every downstream stage is complete [REJECTED: the fan-out decides on a read taken before its own commit, and an instance completing in between would leave the workflow RUNNING] vs create the instance without an edge to the parent [REJECTED: the instance would lose the outputs of the parent's ancestors].
