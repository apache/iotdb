/-
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-/

import Std

set_option maxRecDepth 100000

inductive Mode where
  | tree
  | table
deriving DecidableEq, Repr, BEq

structure PartitionKey where
  database : Nat
  device : Nat
  timeSlots : List Nat
  needLeftAll : Bool
  needRightAll : Bool
deriving DecidableEq, Repr, BEq

structure InsertInput where
  mode : Mode
  hasAttributes : Bool
  fieldAcceptedBefore : Bool
  fieldAcceptedAfter : Bool
  keyBefore : PartitionKey
  keyAfter : PartitionKey
deriving DecidableEq, Repr, BEq

structure StatementState where
  fieldAvailable : Bool
  attributesAvailable : Bool
deriving DecidableEq, Repr, BEq

structure ValidationResult where
  fieldAvailable : Bool
  attributeWasValidated : Bool
  partitionParams : List PartitionKey
  attributeColumnsRemain : Bool
deriving DecidableEq, Repr, BEq

structure SchemaPass where
  state : StatementState
  result : ValidationResult
deriving DecidableEq, Repr

def initialState (input : InsertInput) : StatementState :=
  { fieldAvailable := true, attributesAvailable := input.hasAttributes }

def acceptedAt (input : InsertInput) (afterRpc : Bool) : Bool :=
  if afterRpc then input.fieldAcceptedAfter else input.fieldAcceptedBefore

def keyAt (input : InsertInput) (afterRpc : Bool) : PartitionKey :=
  if afterRpc then input.keyAfter else input.keyBefore

def schemaPass (input : InsertInput) (state : StatementState) (afterRpc : Bool) : SchemaPass :=
  let fieldAvailable := state.fieldAvailable && acceptedAt input afterRpc
  let isTable := decide (input.mode = .table)
  let attributesValidated := isTable && state.attributesAvailable
  let params := if fieldAvailable then [keyAt input afterRpc] else []
  { state :=
      { fieldAvailable := fieldAvailable
        attributesAvailable := if isTable then false else state.attributesAvailable }
    result :=
      { fieldAvailable := fieldAvailable
        attributeWasValidated := attributesValidated
        partitionParams := params
        attributeColumnsRemain := if isTable then false else state.attributesAvailable } }

def captureSchemaState (state : StatementState) : StatementState := state

def restoreSchemaState (snapshot : StatementState) : StatementState := snapshot

def freshValidation (input : InsertInput) (afterRpc : Bool) : ValidationResult :=
  (schemaPass input (initialState input) afterRpc).result

-- The first pass may remove rejected columns and table ATTRIBUTE columns. The RPC path
-- restores the captured pre-validation state before validating against the current schema.
def revalidateWithSnapshot
    (input : InsertInput) (oldVersion newVersion schemaInvalidated : Bool) : ValidationResult :=
  let snapshot := captureSchemaState (initialState input)
  let firstPass := schemaPass input (initialState input) oldVersion
  let _mutatedStatement := firstPass.state
  let versionAfterRpc := if schemaInvalidated then newVersion else oldVersion
  (schemaPass input (restoreSchemaState snapshot) versionAfterRpc).result

-- This models reusing the object after validation has mutated it, with no snapshot restore.
def revalidateWithoutSnapshot
    (input : InsertInput) (oldVersion afterRpc : Bool) : ValidationResult :=
  let firstPass := schemaPass input (initialState input) oldVersion
  (schemaPass input firstPass.state afterRpc).result

theorem snapshot_revalidation_matches_fresh_validation
    (input : InsertInput) (oldVersion newVersion schemaInvalidated : Bool) :
    revalidateWithSnapshot input oldVersion newVersion schemaInvalidated =
      freshValidation input (if schemaInvalidated then newVersion else oldVersion) := by
  rfl

-- When the RPC leaves the pre-existing schema cache entry valid, the revalidation pass
-- observes the same schema result as before the PR.
theorem existing_schema_cache_hit_preserves_prechange_semantics
    (input : InsertInput) (oldVersion newVersion : Bool) :
    revalidateWithSnapshot input oldVersion newVersion false =
      freshValidation input oldVersion := by
  rfl

-- When the RPC invalidates the schema cache, revalidation observes the refreshed schema.
theorem invalidated_schema_cache_uses_refreshed_schema
    (input : InsertInput) (oldVersion newVersion : Bool) :
    revalidateWithSnapshot input oldVersion newVersion true =
      freshValidation input newVersion := by
  rfl

theorem captured_statement_state_restores_exactly (state : StatementState) :
    restoreSchemaState (captureSchemaState state) = state := by
  rfl

theorem reusing_mutated_input_can_lose_a_field_and_table_attributes :
    revalidateWithoutSnapshot
      { mode := .table
        hasAttributes := true
        fieldAcceptedBefore := false
        fieldAcceptedAfter := true
        keyBefore := { database := 0, device := 0, timeSlots := [0], needLeftAll := false, needRightAll := false }
        keyAfter := { database := 0, device := 0, timeSlots := [0], needLeftAll := false, needRightAll := false } }
      false true !=
      freshValidation
        { mode := .table
          hasAttributes := true
          fieldAcceptedBefore := false
          fieldAcceptedAfter := true
          keyBefore := { database := 0, device := 0, timeSlots := [0], needLeftAll := false, needRightAll := false }
          keyAfter := { database := 0, device := 0, timeSlots := [0], needLeftAll := false, needRightAll := false } }
        true := by
  decide

structure PartitionCache where
  dataRegion : PartitionKey → Option Nat
  replicaSet : Nat → Option Nat

def cachedPartition (cache : PartitionCache) (key : PartitionKey) : Option (PartitionKey × Nat × Nat) := do
  let region ← cache.dataRegion key
  let replica ← cache.replicaSet region
  pure (key, region, replica)

def lookupCachedPartitionsLoop
    (cache : PartitionCache) : List PartitionKey → Option (List (PartitionKey × Nat × Nat))
  | [] => some []
  | key :: rest => do
      let current ← cachedPartition cache key
      let tail ← lookupCachedPartitionsLoop cache rest
      pure (current :: tail)

-- An empty request is not treated as a cache hit. Every requested key and its route must exist.
def lookupCachedPartitions
    (cache : PartitionCache) (keys : List PartitionKey) :
    Option (List (PartitionKey × Nat × Nat)) :=
  match keys with
  | [] => none
  | _ => lookupCachedPartitionsLoop cache keys

theorem cached_lookup_loop_preserves_all_requested_keys
    (cache : PartitionCache) (keys : List PartitionKey)
    (entries : List (PartitionKey × Nat × Nat))
    (hit : lookupCachedPartitionsLoop cache keys = some entries) :
    entries.map (fun entry => entry.1) = keys := by
  induction keys generalizing entries with
  | nil =>
      simp [lookupCachedPartitionsLoop] at hit
      subst entries
      rfl
  | cons key rest inductionHypothesis =>
      cases data : cache.dataRegion key with
      | none =>
          simp [lookupCachedPartitionsLoop, cachedPartition, data] at hit
      | some region =>
          cases replica : cache.replicaSet region with
          | none =>
              simp [lookupCachedPartitionsLoop, cachedPartition, data, replica] at hit
          | some replicaSet =>
              cases tail : lookupCachedPartitionsLoop cache rest with
              | none =>
                  simp [lookupCachedPartitionsLoop, cachedPartition, data, replica, tail] at hit
              | some tailEntries =>
                  simp [lookupCachedPartitionsLoop, cachedPartition, data, replica, tail] at hit
                  cases hit
                  simp [inductionHypothesis tailEntries tail]

theorem cached_lookup_preserves_all_requested_keys
    (cache : PartitionCache) (keys : List PartitionKey)
    (entries : List (PartitionKey × Nat × Nat))
    (hit : lookupCachedPartitions cache keys = some entries) :
    entries.map (fun entry => entry.1) = keys := by
  cases keys with
  | nil => simp [lookupCachedPartitions] at hit
  | cons key rest =>
      have loopHit : lookupCachedPartitionsLoop cache (key :: rest) = some entries := by
        simpa [lookupCachedPartitions] using hit
      exact cached_lookup_loop_preserves_all_requested_keys cache (key :: rest) entries loopHit

def invalidateDataPartitions (cache : PartitionCache) : PartitionCache :=
  { cache with dataRegion := fun _ => none }

theorem invalidated_data_partition_cache_misses
    (cache : PartitionCache) (keys : List PartitionKey) :
    lookupCachedPartitions (invalidateDataPartitions cache) keys = none := by
  cases keys with
  | nil => rfl
  | cons key rest =>
      simp [lookupCachedPartitions, lookupCachedPartitionsLoop, invalidateDataPartitions,
        cachedPartition]

def coherentCache : PartitionCache :=
  { dataRegion := fun key => some (if key.needLeftAll then 1 else 0)
    replicaSet := fun region => some (region + 100) }

def coherentRegion (key : PartitionKey) : Nat := if key.needLeftAll then 1 else 0

theorem cache_hit_returns_the_exact_preexisting_partition (key : PartitionKey) :
    lookupCachedPartitions coherentCache [key] =
      some [(key, coherentRegion key, coherentRegion key + 100)] := by
  simp [lookupCachedPartitions, lookupCachedPartitionsLoop, cachedPartition, coherentCache,
    coherentRegion]

inductive RevalidationResolution where
  | useOriginalRpc (params : List PartitionKey)
  | useCachedPartitions (params : List PartitionKey) (entries : List (PartitionKey × Nat × Nat))
  | retryRpc (params : List PartitionKey)
deriving DecidableEq, Repr

def resolutionParams : RevalidationResolution → List PartitionKey
  | .useOriginalRpc params => params
  | .useCachedPartitions params _ => params
  | .retryRpc params => params

def isOriginalRpcUsed : RevalidationResolution → Bool
  | .useOriginalRpc _ => true
  | _ => false

def resolveAfterRpc
    (cache : PartitionCache)
    (oldParams newParams : List PartitionKey) : RevalidationResolution :=
  if oldParams = newParams then
    .useOriginalRpc newParams
  else
    match lookupCachedPartitions cache newParams with
    | some entries => .useCachedPartitions newParams entries
    | none => .retryRpc newParams

-- A complete local cache hit keeps the existing result and never releases the schema lock for
-- ConfigNode. A cache miss uses the RPC result when parameters are unchanged, probes new keys
-- when they changed, and retries the RPC if those keys are not cached.
def resolvePartitionLookup
    (cache : PartitionCache)
    (oldParams newParams : List PartitionKey) : RevalidationResolution :=
  match lookupCachedPartitions cache oldParams with
  | some entries => .useCachedPartitions oldParams entries
  | none => resolveAfterRpc cache oldParams newParams

theorem initial_partition_cache_hit_keeps_cached_params
    (cache : PartitionCache) (oldParams newParams : List PartitionKey)
    (entries : List (PartitionKey × Nat × Nat))
    (hit : lookupCachedPartitions cache oldParams = some entries) :
    resolutionParams (resolvePartitionLookup cache oldParams newParams) = oldParams := by
  simp [resolvePartitionLookup, hit, resolutionParams]

theorem initial_partition_cache_hit_does_not_use_rpc
    (cache : PartitionCache) (oldParams newParams : List PartitionKey)
    (entries : List (PartitionKey × Nat × Nat))
    (hit : lookupCachedPartitions cache oldParams = some entries) :
    isOriginalRpcUsed (resolvePartitionLookup cache oldParams newParams) = false := by
  simp [resolvePartitionLookup, hit, isOriginalRpcUsed]

theorem resolution_always_targets_revalidated_params
    (cache : PartitionCache) (oldParams newParams : List PartitionKey) :
    resolutionParams (resolveAfterRpc cache oldParams newParams) = newParams := by
  by_cases same : oldParams = newParams
  · simp [resolveAfterRpc, same, resolutionParams]
  · rw [resolveAfterRpc, ite_eq_right same]
    cases lookupCachedPartitions cache newParams <;> rfl

theorem original_rpc_is_reused_only_when_params_are_unchanged
    (cache : PartitionCache) (oldParams newParams : List PartitionKey)
    (usesRpc : isOriginalRpcUsed (resolveAfterRpc cache oldParams newParams) = true) :
    oldParams = newParams := by
  by_cases same : oldParams = newParams
  · exact same
  · have impossible : False := by
      unfold resolveAfterRpc at usesRpc
      simp only [ite_eq_right same] at usesRpc
      cases h : lookupCachedPartitions cache newParams <;>
        simp [h, isOriginalRpcUsed] at usesRpc
    exact impossible.elim

def measurementCacheLookup
    (cache : String → Option Nat) (measurement : Option String) : Option Nat :=
  match measurement with
  | none => none
  | some name => cache name

theorem null_measurement_is_a_schema_cache_miss
    (cache : String → Option Nat) : measurementCacheLookup cache none = none := by
  rfl

def baseKey : PartitionKey :=
  { database := 1, device := 2, timeSlots := [3], needLeftAll := false, needRightAll := false }

def changedKey : PartitionKey :=
  { database := 1, device := 2, timeSlots := [4], needLeftAll := false, needRightAll := false }

structure SemanticCase where
  mode : Mode
  hasAttributes : Bool
  acceptedBefore : Bool
  acceptedAfter : Bool
  keyChanges : Bool
  cacheEnabled : Bool
  schemaInvalidated : Bool
deriving DecidableEq, Repr

def boolCases : List Bool := [false, true]

def modeCases : List Mode := [.tree, .table]

def semanticCases : List SemanticCase :=
  modeCases.flatMap fun mode =>
    boolCases.flatMap fun hasAttributes =>
      boolCases.flatMap fun acceptedBefore =>
        boolCases.flatMap fun acceptedAfter =>
          boolCases.flatMap fun keyChanges =>
            boolCases.flatMap fun cacheEnabled =>
              boolCases.map fun schemaInvalidated =>
                { mode := mode
                  hasAttributes := hasAttributes
                  acceptedBefore := acceptedBefore
                  acceptedAfter := acceptedAfter
                  keyChanges := keyChanges
                  cacheEnabled := cacheEnabled
                  schemaInvalidated := schemaInvalidated }

def inputOfCase (scenario : SemanticCase) : InsertInput :=
  { mode := scenario.mode
    hasAttributes := scenario.hasAttributes
    fieldAcceptedBefore := scenario.acceptedBefore
    fieldAcceptedAfter := scenario.acceptedAfter
    keyBefore := baseKey
    keyAfter := if scenario.keyChanges then changedKey else baseKey }

def cacheOfCase (scenario : SemanticCase) : PartitionCache :=
  if scenario.cacheEnabled then coherentCache
  else { dataRegion := fun _ => none, replicaSet := fun _ => none }

def casePreservesSemantics (scenario : SemanticCase) : Bool := Id.run do
  let input := inputOfCase scenario
  let oldResult := freshValidation input false
  let newResult := revalidateWithSnapshot input false true scenario.schemaInvalidated
  let oldCacheResult := lookupCachedPartitions (cacheOfCase scenario) oldResult.partitionParams
  let finalResult :=
    match oldCacheResult with
    | some _ => oldResult
    | none => newResult
  let expectedResult :=
    match oldCacheResult with
    | some _ => freshValidation input false
    | none => freshValidation input scenario.schemaInvalidated
  let finalResolution :=
    resolvePartitionLookup
      (cacheOfCase scenario)
      oldResult.partitionParams
      newResult.partitionParams
  let snapshotPreserved := decide (finalResult = expectedResult)
  let cachedKeysPreserved :=
    match oldCacheResult with
    | none => true
    | some entries =>
        decide (entries.map (fun entry => entry.1) = oldResult.partitionParams)
  let resolutionTargetsNewParams :=
    decide (resolutionParams finalResolution = finalResult.partitionParams)
  let rpcUsedSafely :=
    decide (isOriginalRpcUsed finalResolution = true →
      oldResult.partitionParams = finalResult.partitionParams)
  return snapshotPreserved && cachedKeysPreserved && resolutionTargetsNewParams && rpcUsedSafely

theorem semantic_case_count : semanticCases.length = 128 := by
  decide

theorem every_finite_schema_and_cache_case_preserves_semantics :
    semanticCases.all casePreservesSemantics = true := by
  decide
