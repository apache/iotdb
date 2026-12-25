# Historical extraction model

`HistoryCompaction.lean` is a dependency-free Lean 4 model of the historical source snapshot and
compaction epoch protocol. It can be checked with Lean 4.37.1 or a compatible Lean 4 release.

```text
lean formal/HistoryCompaction.lean
```

The file proves that a committed manifest comes from one stable epoch, that pinning preserves the
captured file set, and that one refresh cannot commit while the refreshed epoch changes again.
