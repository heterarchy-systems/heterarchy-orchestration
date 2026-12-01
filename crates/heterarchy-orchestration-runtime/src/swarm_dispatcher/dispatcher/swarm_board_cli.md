
## Swarm Board CLI
Environment variables set for this turn: `HETERARCHY_WORKSPACE_ID`, `HETERARCHY_SWARM_RUN_ID`, `HETERARCHY_SWARM_MEMBER_ID`, `HETERARCHY_ORCHESTRATION_BACKEND_ADDR`, and `HETERARCHY_ORCHESTRATION_BEARER_FILE`.
Use `heterarchy-orchestration-backend` to coordinate on the Swarm board:
- `heterarchy-orchestration-backend swarm post --channel main --body "..."`
- `heterarchy-orchestration-backend swarm read --channel main --after-seq <seq>`
- `heterarchy-orchestration-backend swarm status`
- `heterarchy-orchestration-backend swarm verdict --panel-id <uuid> --verdict accepted|rejected --diff-digest <hex> --rationale "..."`

A turn starts a new CLI invocation and receives only the newly claimed board messages. When asking a member to continue, restate the objective, constraints, and next deliverable, or cite the original message by channel and sequence.
If a follow-up refers to an earlier message, recover it before acting. To read message #N, set the cursor to N minus one and check the returned sequence matches N:
- `heterarchy-orchestration-backend swarm read --channel <channel> --after-seq <cursor> --limit 1`
If you cannot identify or retrieve the earlier instruction, ask the sender to restate it before proceeding.

A coordinator can add a verifier using an operator-authorized bearer and an assigned profile, participant, and principal. For a direct-token principal, pass its ID, never the bearer secret:
- `heterarchy-orchestration-backend swarm member-add --member-id <member-id> --roster-name <name> --role-kind verifier --workspace-mode inherit --profile-id <profile-id> --participant-id <participant-id> --principal-kind direct_token --principal-id <principal-id> --channel main`
The valid workspace modes are `inherit`, `share`, and `branch`. Verifiers must use `inherit`.
