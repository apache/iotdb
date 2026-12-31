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

/-
  A small, dependency-free model of historical extraction.

  The Java implementation captures a manifest with a lifecycle version, pins each resource as an
  immutable copy, and accepts the manifest only when the invalidation version is unchanged. A
  changed version causes one refresh. Appending a new resource leaves the version unchanged because
  the realtime source observes that resource separately. This file proves that every committed
  manifest comes from one stable snapshot, and that a second invalidating change is rejected.
-/
namespace PipeHistory

abbrev FileId := Nat

structure Store where
  epoch : Nat
  files : List FileId
  deriving DecidableEq, Repr

structure Snapshot where
  epoch : Nat
  files : List FileId
  deriving DecidableEq, Repr

structure Pinned where
  sourceEpoch : Nat
  files : List FileId
  deriving DecidableEq, Repr

def capture (store : Store) : Snapshot :=
  { epoch := store.epoch, files := store.files }

def pin (store : Store) (snapshot : Snapshot) : Option Pinned :=
  if snapshot.epoch = store.epoch then
    some { sourceEpoch := snapshot.epoch, files := snapshot.files }
  else
    none

def commit (startEpoch endEpoch : Nat) (snapshot : Snapshot) (pinned : Pinned) : Option (List FileId) :=
  if And (snapshot.epoch = startEpoch)
      (And (pinned.sourceEpoch = snapshot.epoch) (startEpoch = endEpoch)) then
    some pinned.files
  else
    none

def extractOnce (before after : Store) : Option (List FileId) :=
  let snapshot := capture before
  match pin before snapshot with
  | none => none
  | some pinned => commit before.epoch after.epoch snapshot pinned

def extractWithOneRefresh (before afterFirst afterRefresh : Store) : Option (List FileId) :=
  match extractOnce before afterFirst with
  | some manifest => some manifest
  | none => extractOnce afterFirst afterRefresh

def mutate (store : Store) (files : List FileId) : Store :=
  { epoch := store.epoch + 1, files := files }

theorem pin_preserves_snapshot
    (store : Store) (snapshot : Snapshot) (pinned : Pinned)
    (h : pin store snapshot = some pinned) :
    And (pinned.sourceEpoch = snapshot.epoch) (pinned.files = snapshot.files) := by
  simp [pin] at h
  rcases h with ⟨_, hp⟩
  cases hp
  exact And.intro rfl rfl

theorem commit_requires_stable_epoch
    (startEpoch endEpoch : Nat) (snapshot : Snapshot) (pinned : Pinned)
    (manifest : List FileId) (h : commit startEpoch endEpoch snapshot pinned = some manifest) :
    And (snapshot.epoch = startEpoch)
      (And (pinned.sourceEpoch = snapshot.epoch)
        (And (startEpoch = endEpoch) (manifest = pinned.files))) := by
  simp [commit] at h
  rcases h with ⟨hconditions, hmanifest⟩
  rcases hconditions with ⟨hstart, hsource, hend⟩
  exact And.intro hstart (And.intro hsource (And.intro hend hmanifest.symm))

theorem extract_once_sound
    (before after : Store) (manifest : List FileId)
    (h : extractOnce before after = some manifest) :
    Exists fun snapshot => Exists fun pinned =>
      And (snapshot = capture before)
        (And (pin before snapshot = some pinned)
          (And (snapshot.epoch = before.epoch)
            (And (before.epoch = after.epoch) (manifest = pinned.files)))) := by
  simp [extractOnce, pin, commit, capture] at h
  rcases h with ⟨hepoch, hmanifest⟩
  let snapshot : Snapshot := capture before
  let pinned : Pinned := { sourceEpoch := before.epoch, files := before.files }
  refine Exists.intro snapshot (Exists.intro pinned ?_)
  have hpin : pin before snapshot = some pinned := by
    simp [snapshot, pinned, pin, capture]
  exact And.intro rfl
    (And.intro hpin (And.intro rfl (And.intro hepoch hmanifest.symm)))

theorem mutate_invalidates_snapshot (store : Store) (files : List FileId) :
    Not ((mutate store files).epoch = (capture store).epoch) := by
  simp [mutate, capture]

theorem append_preserves_snapshot_epoch (store : Store) (file : FileId) :
    (capture { epoch := store.epoch, files := store.files ++ [file] }).epoch = (capture store).epoch := by
  rfl

theorem extract_once_survives_append (store : Store) (file : FileId) :
    extractOnce store { epoch := store.epoch, files := store.files ++ [file] } = some store.files := by
  simp [extractOnce, capture, pin, commit]

theorem pinned_manifest_survives_append
    (store : Store) (snapshot : Snapshot) (pinned : Pinned)
    (h : pin store snapshot = some pinned) (file : FileId) :
    pinned.files = snapshot.files := by
  exact (pin_preserves_snapshot store snapshot pinned h).2

theorem pinned_copy_is_immutable
    (store : Store) (snapshot : Snapshot) (pinned : Pinned)
    (h : pin store snapshot = some pinned) (files : List FileId) :
    And (pinned.files = snapshot.files) ((mutate store files).files = files) := by
  exact And.intro (pin_preserves_snapshot store snapshot pinned h).2 rfl

theorem one_refresh_sound
    (before afterFirst afterRefresh : Store) (manifest : List FileId)
    (h : extractWithOneRefresh before afterFirst afterRefresh = some manifest) :
    Or (before.epoch = afterFirst.epoch) (afterFirst.epoch = afterRefresh.epoch) := by
  cases hvalue : extractOnce before afterFirst with
  | none =>
      right
      have hsecond : extractOnce afterFirst afterRefresh = some manifest := by
        simpa [extractWithOneRefresh, hvalue] using h
      have hs := extract_once_sound afterFirst afterRefresh manifest hsecond
      exact hs.choose_spec.choose_spec.right.right.right.left
  | some firstManifest =>
      left
      have hs := extract_once_sound before afterFirst firstManifest hvalue
      exact hs.choose_spec.choose_spec.right.right.right.left

theorem second_change_is_rejected
    (before afterFirst afterRefresh : Store)
    (hfirst : Not (before.epoch = afterFirst.epoch))
    (hsecond : Not (afterFirst.epoch = afterRefresh.epoch)) :
    extractWithOneRefresh before afterFirst afterRefresh = none := by
  simp [extractWithOneRefresh, extractOnce, capture, pin, commit, hfirst, hsecond]

end PipeHistory
