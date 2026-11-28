# Migrate Ledger integration from 0.3 to 0.4

This guide covers integration with Spectre `~> 0.4.0`. Install the compatible
package versions shown in the [README](../README.md), then follow the ownership
and callback changes below. Satellite versions remain independent of core.

## Move ownership, preserve capabilities

| Earlier integration | AgentServer 0.4 |
| --- | --- |
| `checkpoint_store: Ledger.checkpoint_store(opts)` for an Instance | `checkpoint: {Ledger.ServerStore, store, key}` for an AgentServer |
| Archive revision starts at a familiar sequential value | Treat Server Store revisions as opaque CAS tokens; fresh keys may start above 1 |
| Read arbitrary raw checkpoint by helper key | Helper is fenced to current key and returns only metadata |
| Append history or tombstones kept forever | Coordination logs compact independently of canonical GAM history |
| Earlier SPLS1/SPLS2 checkpoint-v1 file | Read compatibly; compaction upgrades marker and retains global revision fences |

Keep routes in the Agent and move execution callbacks to
`use Spectre.Server, tools: MyApp.AI`. Return the context produced by `ledger`
and handle its tagged result in `handle_result/3`. The
[core migration guide](https://github.com/elchemista/spectre/blob/0.4.0/docs/MIGRATING_TO_0_4.md) covers shared Server, GAM and
checkpoint changes; old Instance snapshots are not AgentServer snapshots.

## What remains available

Current coordination checkpoints are stored through ServerStore. Spectre.GAM.History reads the canonical GAM journal. Existing Instance archives require their original package version.

## Skill Servers

Mounted Skills share their root's GAM Domain and retain separate checkpoints.
Follow the [core Skill guide](https://github.com/elchemista/spectre/blob/0.4.0/docs/SKILLS.md); this package requires no separate
Skill host or second GAM configuration.
